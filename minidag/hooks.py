from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

Hook = Callable[[], Awaitable[None]]


class SimulatedCrash(Exception):
    """Raised at a named point to leave the rows as a killed worker would."""


@dataclass(frozen=True)
class Hooks:
    before_atomic_claim: Hook | None = None
    after_claim_select: Hook | None = None
    between_counter_read_write: Hook | None = None
    between_done_and_decrement: Hook | None = None
    crash_at: Literal["after_claim"] | None = None
