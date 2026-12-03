import asyncio
from dataclasses import replace

import pytest
from helpers import crash_one

from minidag.dag import chain
from minidag.scheduler import submit
from minidag.worker import Worker


@pytest.mark.parametrize("fix, state", [(False, "running"), (True, "done")])
async def test_task_of_crashed_worker(conn, settings, fix, state):
    s = settings(fix_atomic_claim=True, fix_lease=fix, lease_ms=200, heartbeat_ms=50, task_ms=1)
    await submit(conn, chain(1, seed=1), notify=False)
    await crash_one(s, "after_claim")
    await asyncio.sleep(0.25)
    live = Worker(replace(s, worker_name="live"))
    await live.start()
    await live.run_one()
    await live.close()
    assert await conn.fetchval("SELECT state FROM tasks WHERE task_id = 'c0000'") == state


async def test_heartbeat_keeps_the_lease_of_a_slow_task(conn, settings):
    s = settings(fix_atomic_claim=True, fix_lease=True, lease_ms=200, heartbeat_ms=50, task_ms=500)
    await submit(conn, chain(1, seed=1), notify=False)
    w = Worker(s)
    await w.start()
    runner = asyncio.create_task(w.run_one())
    await asyncio.sleep(0.4)
    state = await conn.fetchval("SELECT state FROM tasks WHERE task_id = 'c0000'")
    expired = await conn.fetchval(
        "SELECT lease_until < clock_timestamp() FROM tasks WHERE task_id = 'c0000'"
    )
    assert await runner is True
    await w.close()
    assert state == "running" and expired is False


async def test_idle_worker_sweeps_an_expired_lease_without_a_notification(conn, settings):
    s = settings(
        fix_atomic_claim=True,
        fix_lease=True,
        fix_ready_index=True,
        lease_ms=200,
        heartbeat_ms=50,
        fallback_poll_ms=5000,
        task_ms=1,
    )
    await submit(conn, chain(1, seed=1), notify=False)
    await crash_one(replace(s, fix_ready_index=False), "after_claim")
    live = Worker(replace(s, worker_name="live"))
    await live.start()
    stop = asyncio.Event()
    runner = asyncio.create_task(live.run(stop))
    await asyncio.sleep(0.8)
    state = await conn.fetchval("SELECT state FROM tasks WHERE task_id = 'c0000'")
    stop.set()
    await runner
    await live.close()
    assert state == "done"
