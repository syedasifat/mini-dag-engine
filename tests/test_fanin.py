import asyncio
from dataclasses import replace

import pytest

from minidag.dag import chain, fan_in
from minidag.hooks import Hooks, SimulatedCrash
from minidag.scheduler import submit
from minidag.worker import Worker


@pytest.mark.parametrize("fix, join_state", [(False, "pending"), (True, "ready")])
async def test_two_parents_finish_together(conn, settings, fix, join_state):
    await submit(conn, fan_in(groups=1, width=2, seed=1), notify=False)
    barrier = asyncio.Barrier(2)
    s = settings(fix_atomic_claim=True, fix_fencing=True, fix_fanin_counter=fix, task_ms=1)
    hooks = Hooks(between_counter_read_write=barrier.wait, between_done_and_decrement=barrier.wait)
    a = Worker(replace(s, worker_name="a"), hooks)
    b = Worker(replace(s, worker_name="b"), hooks)
    for w in (a, b):
        await w.start()
    await asyncio.wait_for(asyncio.gather(a.run_one(), b.run_one()), 10)
    join = await conn.fetchrow(
        "SELECT state, remaining_parents FROM tasks WHERE task_id = 'g00-join'"
    )
    assert join["state"] == join_state
    assert join["remaining_parents"] == (1 if not fix else 0)
    for w in (a, b):
        await w.close()


async def test_crash_between_done_and_decrement_rolls_back(conn, settings):
    await submit(conn, chain(2, seed=1), notify=False)
    s = settings(fix_atomic_claim=True, fix_fencing=True, fix_fanin_counter=True, task_ms=1)

    async def boom():
        raise SimulatedCrash

    w = Worker(s, Hooks(between_done_and_decrement=boom))
    await w.start()
    with pytest.raises(SimulatedCrash):
        await w.run_one()
    rows = {r["task_id"]: r for r in await conn.fetch("SELECT * FROM tasks")}
    assert rows["c0000"]["state"] == "running"
    assert rows["c0001"]["remaining_parents"] == 1
    await w.abandon()
