import pytest

from minidag.hooks import Hooks, SimulatedCrash
from minidag.settings import Settings
from minidag.worker import Worker


async def crash_one(settings: Settings, crash_at: str) -> None:
    """Run one task on a worker that crashes at a named point and leaves its rows as they are."""
    w = Worker(settings, Hooks(crash_at=crash_at))
    await w.start()
    with pytest.raises(SimulatedCrash):
        await w.run_one()
    await w.abandon()
