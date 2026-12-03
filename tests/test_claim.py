import asyncio

import pytest

from minidag.dag import chain
from minidag.hooks import Hooks
from minidag.scheduler import submit
from minidag.worker import Worker


@pytest.mark.parametrize("fix, winners", [(False, 16), (True, 1)])
async def test_sixteen_workers_race_for_one_task(conn, settings, fix, winners):
    await submit(conn, chain(1, seed=1), notify=False)
    barrier = asyncio.Barrier(16)
    workers = [
        Worker(
            settings(worker_name=f"w{i}", fix_atomic_claim=fix),
            Hooks(after_claim_select=barrier.wait, before_atomic_claim=barrier.wait),
        )
        for i in range(16)
    ]
    for w in workers:
        await w.start()
    claims = await asyncio.wait_for(asyncio.gather(*(w.claim() for w in workers)), 10)
    assert sum(c is not None for c in claims) == winners
    for w in workers:
        await w.close()
