import asyncio
from dataclasses import replace

import pytest

from minidag.dag import chain
from minidag.scheduler import submit
from minidag.worker import Worker


@pytest.mark.parametrize("fanin", [False, True])
@pytest.mark.parametrize("fix", [False, True])
async def test_stale_completion_after_lease_loss(conn, settings, fix, fanin):
    s = settings(
        fix_atomic_claim=True,
        fix_fanin_counter=fanin,
        fix_lease=True,
        fix_fencing=fix,
        lease_ms=200,
        heartbeat_ms=50,
        task_ms=1,
    )
    await submit(conn, chain(2, seed=1), notify=False)
    zombie = Worker(replace(s, worker_name="zombie"))
    await zombie.start()
    old = await zombie.claim()
    await conn.execute("UPDATE tasks SET lease_until = clock_timestamp() - interval '1 s'")
    live = Worker(replace(s, worker_name="live"))
    await live.start()
    assert await live.run_one() is True
    row_before = await conn.fetchrow("SELECT * FROM tasks WHERE task_id = 'c0000'")
    accepted = await zombie.complete(old, value=999)
    assert accepted is (not fix)
    row_after = await conn.fetchrow("SELECT * FROM tasks WHERE task_id = 'c0000'")
    if fix:
        assert row_after == row_before
        assert row_after["value"] != 999
    else:
        assert row_after["value"] == 999
    child = await conn.fetchval("SELECT remaining_parents FROM tasks WHERE task_id = 'c0001'")
    assert child == (-1 if not fix else 0)
    await zombie.close()
    await live.close()


async def test_heartbeat_with_an_old_fence_changes_no_row(conn, settings):
    s = settings(
        fix_atomic_claim=True,
        fix_lease=True,
        fix_fencing=True,
        lease_ms=200,
        heartbeat_ms=50,
        task_ms=500,
    )
    await submit(conn, chain(2, seed=1), notify=False)
    w = Worker(s)
    await w.start()
    runner = asyncio.create_task(w.run_one())
    while await conn.fetchval("SELECT state FROM tasks WHERE task_id = 'c0000'") != "running":
        await asyncio.sleep(0.005)
    await conn.execute(
        "UPDATE tasks SET fence = fence + 1, owner = 'other' WHERE task_id = 'c0000'"
    )
    assert await runner is True
    await w.close()
    row = await conn.fetchrow("SELECT state, owner FROM tasks WHERE task_id = 'c0000'")
    assert (row["state"], row["owner"]) == ("running", "other")
    assert await conn.fetchval("SELECT outcome FROM executions") == "lost_lease"
    assert await conn.fetchval("SELECT remaining_parents FROM tasks WHERE task_id = 'c0001'") == 1
