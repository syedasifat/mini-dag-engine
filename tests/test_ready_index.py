import asyncio
import time

import pytest

from minidag.dag import chain
from minidag.db import set_ready_index
from minidag.scheduler import load_old_rows, submit
from minidag.worker import CLAIM_SELECT, Worker


async def test_claim_uses_the_partial_index(conn):
    await set_ready_index(conn, True)
    await load_old_rows(conn, 20_000)
    await conn.execute("ANALYZE tasks")
    plan = "\n".join(r[0] for r in await conn.fetch("EXPLAIN (FORMAT TEXT) " + CLAIM_SELECT))
    assert "tasks_ready_idx" in plan


@pytest.mark.parametrize("fix, min_wait, max_wait", [(False, 1.5, 3.0), (True, 0.0, 0.2)])
async def test_idle_worker_wakes_on_new_task(conn, settings, fix, min_wait, max_wait):
    s = settings(fix_atomic_claim=True, fix_ready_index=fix, poll_ms=2000, task_ms=1)
    w = Worker(s)
    await w.start()
    stop = asyncio.Event()
    runner = asyncio.create_task(w.run(stop))
    await asyncio.sleep(0.1)
    run_id = await submit(conn, chain(1, seed=1), notify=fix)
    t0 = time.monotonic()
    while await conn.fetchval("SELECT state FROM tasks WHERE run_id = $1", run_id) != "done":
        await asyncio.sleep(0.01)
    waited = time.monotonic() - t0
    assert min_wait <= waited < max_wait
    stop.set()
    await runner
    await w.close()


async def test_missed_notification_falls_back_to_poll(conn, settings):
    s = settings(fix_atomic_claim=True, fix_ready_index=True, fallback_poll_ms=300, task_ms=1)
    w = Worker(s)
    await w.start()
    stop = asyncio.Event()
    runner = asyncio.create_task(w.run(stop))
    await asyncio.sleep(0.1)
    await submit(conn, chain(1, seed=1), notify=False)
    await asyncio.sleep(0.1)
    assert await conn.fetchval("SELECT state FROM tasks") == "ready"
    await asyncio.sleep(0.4)
    assert await conn.fetchval("SELECT state FROM tasks") == "done"
    stop.set()
    await runner
    await w.close()
