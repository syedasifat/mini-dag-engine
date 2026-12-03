import asyncio
import time
from dataclasses import dataclass
from datetime import datetime

import asyncpg

from minidag.hooks import Hooks, SimulatedCrash
from minidag.scheduler import NOTIFY, complete_and_promote, sweep_expired
from minidag.settings import Settings

CLAIM_SELECT = (
    "SELECT run_id, task_id FROM tasks WHERE state = 'ready' ORDER BY ready_at, task_id LIMIT 1"
)

VALUE_SQL = """
SELECT t.weight + coalesce((
    SELECT sum(p.value)::bigint FROM edges e
    JOIN tasks p ON p.run_id = e.run_id AND p.task_id = e.parent
    WHERE e.run_id = t.run_id AND e.child = t.task_id), 0)
FROM tasks t WHERE t.run_id = $1 AND t.task_id = $2
"""


def _lease_set(n: int) -> str:
    return f", lease_until = clock_timestamp() + ${n} * interval '1 millisecond'"


ATOMIC_CLAIM = f"""
UPDATE tasks SET state = 'running', owner = $1, fence = fence + 1,
       attempts = attempts + 1, started_at = clock_timestamp(){{lease}}
WHERE (run_id, task_id) = ({CLAIM_SELECT} FOR UPDATE SKIP LOCKED)
RETURNING run_id, task_id, fence
"""

PLAIN_CLAIM = """
UPDATE tasks SET state = 'running', owner = $1, fence = fence + 1,
       attempts = attempts + 1, started_at = clock_timestamp(){lease}
WHERE run_id = $2 AND task_id = $3 RETURNING fence
"""

HEARTBEAT = """
UPDATE tasks SET lease_until = clock_timestamp() + $3 * interval '1 millisecond'
WHERE run_id = $1 AND task_id = $2{fence}
"""


@dataclass(frozen=True)
class Claim:
    run_id: int
    task_id: str
    fence: int


class Worker:
    def __init__(self, settings: Settings, hooks: Hooks | None = None):
        self.s = settings
        self.hooks = hooks or Hooks()
        self.queries = 0
        self.work: asyncpg.Connection
        self.hb: asyncpg.Connection
        self.audit: asyncpg.Connection
        self.listen: asyncpg.Connection | None = None
        self.last_finished_at: datetime | None = None
        self._wake = asyncio.Event()
        self._last_sweep = float("-inf")
        self._atomic_sql = ATOMIC_CLAIM.format(lease=_lease_set(2) if settings.fix_lease else "")
        self._plain_sql = PLAIN_CLAIM.format(lease=_lease_set(4) if settings.fix_lease else "")
        self._hb_sql = HEARTBEAT.format(fence=" AND state = 'running' AND fence = $4")
        if not settings.fix_fencing:
            self._hb_sql = HEARTBEAT.format(fence="")

    def _count(self, _record) -> None:
        self.queries += 1

    def _on_notify(self, *_args) -> None:
        self._wake.set()

    async def start(self) -> None:
        self.work = await asyncpg.connect(self.s.dsn)
        self.hb = await asyncpg.connect(self.s.dsn)
        self.audit = await asyncpg.connect(self.s.dsn)
        self.work.add_query_logger(self._count)
        self.hb.add_query_logger(self._count)
        if self.s.fix_ready_index:
            self.listen = await asyncpg.connect(self.s.dsn)
            await self.listen.add_listener("task_ready", self._on_notify)

    async def close(self) -> None:
        await self.audit.execute(
            "INSERT INTO worker_stats (worker, queries) VALUES ($1, $2)",
            self.s.worker_name,
            self.queries,
        )
        await self.abandon()

    async def abandon(self) -> None:
        """Close the connections without writing stats, as a dead process would."""
        for c in (self.work, self.hb, self.audit, self.listen):
            if c is not None:
                await c.close()

    async def claim(self) -> Claim | None:
        w = self.s.worker_name
        lease = (self.s.lease_ms,) if self.s.fix_lease else ()
        if self.s.fix_atomic_claim:
            if self.hooks.before_atomic_claim:
                await self.hooks.before_atomic_claim()
            won = await self.work.fetchrow(self._atomic_sql, w, *lease)
            return Claim(won["run_id"], won["task_id"], won["fence"]) if won else None
        row = await self.work.fetchrow(CLAIM_SELECT)
        if row is None:
            return None
        if self.hooks.after_claim_select:
            await self.hooks.after_claim_select()
        fence = await self.work.fetchval(
            self._plain_sql,
            w,
            row["run_id"],
            row["task_id"],
            *lease,
        )
        return Claim(row["run_id"], row["task_id"], fence)

    async def complete(self, claim: Claim, value: int) -> bool:
        fenced = self.s.fix_fencing
        if self.s.fix_fanin_counter:
            self.last_finished_at = await complete_and_promote(
                self.work,
                claim,
                value,
                fencing=fenced,
                notify=self.s.fix_ready_index,
                between=self.hooks.between_done_and_decrement,
            )
            return self.last_finished_at is not None
        self.last_finished_at = await self.work.fetchval(
            "UPDATE tasks SET state = 'done', value = $3, finished_at = clock_timestamp() "
            "WHERE run_id = $1 AND task_id = $2"
            + (" AND state = 'running' AND fence = $4" if fenced else "")
            + " RETURNING finished_at",
            claim.run_id,
            claim.task_id,
            value,
            *((claim.fence,) if fenced else ()),
        )
        if self.last_finished_at is None:
            return False
        children = await self.work.fetch(
            "SELECT child FROM edges WHERE run_id = $1 AND parent = $2",
            claim.run_id,
            claim.task_id,
        )
        for child in children:
            n = await self.work.fetchval(
                "SELECT remaining_parents FROM tasks WHERE run_id = $1 AND task_id = $2",
                claim.run_id,
                child["child"],
            )
            if self.hooks.between_counter_read_write:
                await self.hooks.between_counter_read_write()
            await self.work.execute(
                """
                UPDATE tasks SET remaining_parents = $3,
                       state = CASE WHEN $3 = 0 THEN 'ready' ELSE state END,
                       ready_at = CASE WHEN $3 = 0 THEN clock_timestamp() ELSE ready_at END
                WHERE run_id = $1 AND task_id = $2
                """,
                claim.run_id,
                child["child"],
                n - 1,
            )
            if n - 1 == 0 and self.s.fix_ready_index:
                await self.work.execute(NOTIFY)
        return True

    async def _sweep_if_due(self) -> None:
        now = time.monotonic()
        if now - self._last_sweep >= self.s.lease_ms / 2000:
            self._last_sweep = now
            await sweep_expired(self.work, notify=self.s.fix_ready_index)

    async def _heartbeat(self, claim: Claim, work: asyncio.Task, lost: asyncio.Event) -> None:
        args = [claim.run_id, claim.task_id, self.s.lease_ms]
        if self.s.fix_fencing:
            args.append(claim.fence)
        while True:
            await asyncio.sleep(self.s.heartbeat_ms / 1000)
            if await self.hb.execute(self._hb_sql, *args) != "UPDATE 1":
                lost.set()
                work.cancel()
                return

    async def run_one(self) -> bool:
        if self.s.fix_lease:
            await self._sweep_if_due()
        claim = await self.claim()
        if claim is None:
            return False
        exec_id = await self.audit.fetchval(
            "INSERT INTO executions (run_id, task_id, worker, fence) "
            "VALUES ($1, $2, $3, $4) RETURNING id",
            claim.run_id,
            claim.task_id,
            self.s.worker_name,
            claim.fence,
        )
        if self.hooks.crash_at == "after_claim":
            raise SimulatedCrash
        value = await self.work.fetchval(VALUE_SQL, claim.run_id, claim.task_id)
        outcome = "lost_lease"
        work = asyncio.create_task(asyncio.sleep(self.s.task_ms / 1000))
        lost = asyncio.Event()
        beat = None
        if self.s.fix_lease:
            beat = asyncio.create_task(self._heartbeat(claim, work, lost))
        try:
            try:
                await work
            except asyncio.CancelledError:
                if not lost.is_set():
                    raise
            if not lost.is_set():
                accepted = await self.complete(claim, value)
                outcome = "accepted" if accepted else "rejected"
        finally:
            if beat:
                beat.cancel()
                await asyncio.gather(beat, return_exceptions=True)
        ended = self.last_finished_at if outcome == "accepted" else None
        await self.audit.execute(
            "UPDATE executions SET ended_at = coalesce($3, clock_timestamp()), outcome = $2 "
            "WHERE id = $1",
            exec_id,
            outcome,
            ended,
        )
        return True

    async def _idle(self, stop: asyncio.Event) -> None:
        """Wait for a wake-up hint, the stop signal, or the poll timeout."""
        if self.s.fix_ready_index:
            timeout, wake = self.s.fallback_poll_ms / 1000, self._wake
        else:
            timeout, wake = self.s.poll_ms / 1000, None
        if self.s.fix_lease:
            timeout = min(timeout, self.s.lease_ms / 2000)
        waits = [asyncio.create_task(stop.wait())]
        if wake is not None:
            waits.append(asyncio.create_task(wake.wait()))
        try:
            await asyncio.wait(waits, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in waits:
                t.cancel()
            await asyncio.gather(*waits, return_exceptions=True)

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            self._wake.clear()
            if not await self.run_one():
                await self._idle(stop)
