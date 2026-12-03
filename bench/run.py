"""Run every scenario with its fix off and on, then write RESULTS.md and the README table."""

import asyncio
import os
import platform
import random
import signal
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

from bench.report import RunResult, replace_readme_table, results_md
from bench.scenarios import SCENARIOS, Scenario
from minidag.audit import audit, rows_read
from minidag.db import apply_schema, reset, set_ready_index, wait_for_db
from minidag.scheduler import load_old_rows, submit
from minidag.settings import DEFAULT_DSN

ROOT = Path(__file__).resolve().parent.parent
STALL_S = 5.0
TIMEOUT_S = 60.0
TICK_S = 0.2


def decide_end(
    done: int,
    total: int,
    now: float,
    last_event: float,
    faults_left: int,
    paused: int,
    stall_s: float = STALL_S,
    timeout_s: float = TIMEOUT_S,
) -> str | None:
    """Return how the run ends, or None while it goes on."""
    if done == total:
        return "done"
    if not faults_left and not paused and now - last_event >= stall_s:
        return "stalled"
    if now >= timeout_s:
        return "timed out"
    return None


class Fleet:
    """Worker processes of one run."""

    def __init__(self, env: dict[str, str]):
        self.env = env
        self.procs: dict[str, asyncio.subprocess.Process] = {}
        self.everyone: list[asyncio.subprocess.Process] = []
        self.paused: dict[str, float] = {}
        self.caused: set[int] = set()
        self.counter = 0

    async def spawn(self, wait_ready: bool) -> None:
        name = f"w-{self.counter}"
        self.counter += 1
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "minidag",
            env={**self.env, "WORKER_NAME": name},
            stdout=asyncio.subprocess.PIPE,
            cwd=ROOT,
        )
        self.procs[name] = proc
        self.everyone.append(proc)
        if wait_ready:
            line = await asyncio.wait_for(proc.stdout.readline(), 30)
            if line.strip() != b"ready":
                raise RuntimeError(f"worker {name} did not start")

    def live(self) -> list[str]:
        return sorted(
            n for n, p in self.procs.items() if p.returncode is None and n not in self.paused
        )

    def kill(self, name: str) -> None:
        proc = self.procs.pop(name)
        self.caused.add(proc.pid)
        proc.kill()

    def unexpected_exits(self) -> list[tuple[int, int]]:
        return [
            (p.pid, p.returncode)
            for p in self.everyone
            if p.returncode not in (0, None) and p.pid not in self.caused
        ]

    async def stop_all(self) -> None:
        for name in list(self.paused):
            self.procs[name].send_signal(signal.SIGCONT)
        self.paused.clear()
        for p in self.everyone:
            if p.returncode is None:
                p.send_signal(signal.SIGTERM)
        try:
            await asyncio.wait_for(asyncio.gather(*(p.wait() for p in self.everyone)), 20)
        except TimeoutError:
            for p in self.everyone:
                if p.returncode is None:
                    self.caused.add(p.pid)
                    p.kill()
            await asyncio.gather(*(p.wait() for p in self.everyone))


async def pick_worker(conn, run_id: int, fleet: Fleet, rng: random.Random) -> str | None:
    owners = {
        r["owner"]
        for r in await conn.fetch(
            "SELECT DISTINCT owner FROM tasks WHERE run_id = $1 AND state = 'running'", run_id
        )
    }
    live = fleet.live()
    candidates = [n for n in live if n in owners] or live
    return rng.choice(candidates) if candidates else None


async def run_once(conn, dsn: str, sc: Scenario, fix_on: bool) -> RunResult:
    switches = {**sc.base, sc.switch: "1" if fix_on else "0"}
    await reset(conn)
    await set_ready_index(conn, switches.get("FIX_READY_INDEX") == "1")
    dag = sc.dag()
    if sc.old_rows:
        await load_old_rows(conn, sc.old_rows)
    await conn.execute("ANALYZE tasks")
    env = {**os.environ, **switches, "TASK_MS": str(sc.task_ms), "DATABASE_URL": dsn}
    fleet = Fleet(env)
    await asyncio.gather(*(fleet.spawn(wait_ready=True) for _ in range(sc.workers)))
    before = await rows_read(conn)
    run_id = await submit(conn, dag, notify=switches.get("FIX_READY_INDEX") == "1")
    rng = random.Random(7)
    faults = sorted(sc.faults, key=lambda f: f.at_s)
    total = len(dag.weights)
    t0 = time.monotonic()
    last_event = 0.0
    last_done = 0
    fired = 0
    end = "timed out"
    while True:
        await asyncio.sleep(TICK_S)
        now = time.monotonic() - t0
        for name, resume_at in list(fleet.paused.items()):
            if now >= resume_at:
                fleet.procs[name].send_signal(signal.SIGCONT)
                del fleet.paused[name]
        while faults and now >= faults[0].at_s:
            fault = faults.pop(0)
            victim = await pick_worker(conn, run_id, fleet, rng)
            if victim is not None:
                if fault.kind == "kill":
                    fleet.kill(victim)
                    await fleet.spawn(wait_ready=False)
                else:
                    fleet.procs[victim].send_signal(signal.SIGSTOP)
                    fleet.paused[victim] = now + fault.pause_s
                fired += 1
            last_event = now
        done = await conn.fetchval(
            "SELECT count(*) FROM tasks WHERE run_id = $1 AND state = 'done'", run_id
        )
        if done > last_done:
            last_done, last_event = done, now
        decided = decide_end(done, total, now, last_event, len(faults), len(fleet.paused))
        if decided:
            end = decided
            break
    seconds = time.monotonic() - t0
    await fleet.stop_all()
    for pid, code in fleet.unexpected_exits():
        print(f"  WARNING: worker process {pid} exited with code {code}", flush=True)
    after = await rows_read(conn)
    a = await audit(conn, run_id, dag)
    queries = await conn.fetchval("SELECT coalesce(sum(queries), 0) FROM worker_stats")
    print(
        f"  scenario {sc.key} fix {'on ' if fix_on else 'off'}: {end} in {seconds:.1f} s, "
        f"{fired}/{len(sc.faults)} faults, {done}/{total} done; stuck {a.stuck}, "
        f"overlap {a.overlapping}, stale {a.stale_completions}, "
        f"latency {a.dag_latency_s:.2f} s, hop p50 {a.hop_p50_ms:.1f} ms, "
        f"rows/task {(after - before) / total:,.0f}",
        flush=True,
    )
    return RunResult(
        overlapping=a.overlapping,
        stuck=a.stuck,
        stale_completions=a.stale_completions,
        wrong_order_starts=a.wrong_order_starts,
        wrong_values=a.wrong_values,
        executions_per_task=a.executions_per_task,
        dag_latency_s=a.dag_latency_s,
        hop_p50_ms=a.hop_p50_ms,
        queries_per_task=queries / total,
        rows_read_per_task=(after - before) / total,
        seconds=seconds,
        end=end,
    )


async def machine(conn) -> str:
    mem = ""
    try:
        kb = int(Path("/proc/meminfo").read_text().split()[1])
        mem = f", {kb / 1024 / 1024:.0f} GiB memory"
    except (OSError, ValueError):
        pass
    version = (await conn.fetchval("SHOW server_version")).split()[0]
    return (
        f"{os.cpu_count()} CPUs{mem}, {platform.system()} {platform.machine()} "
        f"(Docker Compose), Python {platform.python_version()}, PostgreSQL {version}"
    )


async def amain() -> None:
    dsn = os.environ.get("DATABASE_URL", DEFAULT_DSN)
    await wait_for_db(dsn, 10)
    conn = await asyncpg.connect(dsn)
    await apply_schema(conn)
    started = time.monotonic()
    only = {int(k) for k in os.environ.get("BENCH_ONLY", "").split(",") if k}
    rows = []
    for sc in SCENARIOS:
        if only and sc.key not in only:
            continue
        print(f"Scenario {sc.key}: {sc.problem}", flush=True)
        off = await run_once(conn, dsn, sc, fix_on=False)
        on = await run_once(conn, dsn, sc, fix_on=True)
        rows.append((sc, off, on))
    if only:
        print("BENCH_ONLY is set: RESULTS.md and the README are not written.")
        await conn.close()
        return
    await reset(conn)
    await set_ready_index(conn, False)
    text = results_md(rows, await machine(conn), datetime.now(UTC))
    (ROOT / "RESULTS.md").write_text(text)
    readme = ROOT / "README.md"
    if readme.exists():
        readme.write_text(replace_readme_table(readme.read_text(), rows))
    await conn.close()
    print(f"Total time: {time.monotonic() - started:.0f} s", flush=True)


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
