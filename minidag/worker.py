import asyncio
from dataclasses import dataclass

import asyncpg

from minidag.hooks import Hooks, SimulatedCrash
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


ATOMIC_CLAIM = f"""
UPDATE tasks SET state = 'running', owner = $1, fence = fence + 1,
       attempts = attempts + 1, started_at = clock_timestamp()
WHERE (run_id, task_id) = ({CLAIM_SELECT} FOR UPDATE SKIP LOCKED)
RETURNING run_id, task_id, fence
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
        self.audit: asyncpg.Connection

    def _count(self, _record) -> None:
        self.queries += 1

    async def start(self) -> None:
        self.work = await asyncpg.connect(self.s.dsn)
        self.audit = await asyncpg.connect(self.s.dsn)
        self.work.add_query_logger(self._count)

    async def close(self) -> None:
        await self.audit.execute(
            "INSERT INTO worker_stats (worker, queries) VALUES ($1, $2)",
            self.s.worker_name,
            self.queries,
        )
        await self.abandon()

    async def abandon(self) -> None:
        """Close the connections without writing stats, as a dead process would."""
        for c in (self.work, self.audit):
            await c.close()

    async def claim(self) -> Claim | None:
        w = self.s.worker_name
        if self.s.fix_atomic_claim:
            won = await self.work.fetchrow(ATOMIC_CLAIM, w)
            return Claim(won["run_id"], won["task_id"], won["fence"]) if won else None
        row = await self.work.fetchrow(CLAIM_SELECT)
        if row is None:
            return None
        if self.hooks.after_claim_select:
            await self.hooks.after_claim_select()
        fence = await self.work.fetchval(
            """
            UPDATE tasks SET state = 'running', owner = $3, fence = fence + 1,
                   attempts = attempts + 1, started_at = clock_timestamp()
            WHERE run_id = $1 AND task_id = $2 RETURNING fence
            """,
            row["run_id"],
            row["task_id"],
            w,
        )
        return Claim(row["run_id"], row["task_id"], fence)

    async def complete(self, claim: Claim, value: int) -> bool:
        status = await self.work.execute(
            """
            UPDATE tasks SET state = 'done', value = $3, finished_at = clock_timestamp()
            WHERE run_id = $1 AND task_id = $2
            """,
            claim.run_id,
            claim.task_id,
            value,
        )
        if status != "UPDATE 1":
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
        return True

    async def run_one(self) -> bool:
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
        await asyncio.sleep(self.s.task_ms / 1000)
        accepted = await self.complete(claim, value)
        await self.audit.execute(
            "UPDATE executions SET ended_at = clock_timestamp(), outcome = $2 WHERE id = $1",
            exec_id,
            "accepted" if accepted else "rejected",
        )
        return True

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            if not await self.run_one():
                try:
                    await asyncio.wait_for(stop.wait(), self.s.poll_ms / 1000)
                except TimeoutError:
                    pass
