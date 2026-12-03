import os
from dataclasses import dataclass

DEFAULT_DSN = "postgresql://minidag:minidag@localhost:60432/minidag"


def _flag(name: str) -> bool:
    return os.environ.get(name, "0") == "1"


@dataclass(frozen=True)
class Settings:
    dsn: str = DEFAULT_DSN
    worker_name: str = "w-0"
    fix_atomic_claim: bool = False
    fix_lease: bool = False
    fix_fencing: bool = False
    fix_fanin_counter: bool = False
    fix_ready_index: bool = False
    task_ms: int = 10
    lease_ms: int = 1000
    heartbeat_ms: int = 250
    poll_ms: int = 500
    fallback_poll_ms: int = 2000

    def __post_init__(self) -> None:
        if self.heartbeat_ms * 4 > self.lease_ms:
            raise ValueError(
                f"heartbeat_ms ({self.heartbeat_ms}) must fit four times in lease_ms "
                f"({self.lease_ms})"
            )

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ
        return cls(
            dsn=env.get("DATABASE_URL", DEFAULT_DSN),
            worker_name=env.get("WORKER_NAME", "w-0"),
            fix_atomic_claim=_flag("FIX_ATOMIC_CLAIM"),
            fix_lease=_flag("FIX_LEASE"),
            fix_fencing=_flag("FIX_FENCING"),
            fix_fanin_counter=_flag("FIX_FANIN_COUNTER"),
            fix_ready_index=_flag("FIX_READY_INDEX"),
            task_ms=int(env.get("TASK_MS", "10")),
            lease_ms=int(env.get("LEASE_MS", "1000")),
            heartbeat_ms=int(env.get("HEARTBEAT_MS", "250")),
            poll_ms=int(env.get("POLL_MS", "500")),
            fallback_poll_ms=int(env.get("FALLBACK_POLL_MS", "2000")),
        )
