from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from minidag.dag import Dag, chain, fan_in, layered, wide

SEED = 42


@dataclass(frozen=True)
class Fault:
    at_s: float
    kind: Literal["kill", "pause"]
    pause_s: float = 0.0


@dataclass(frozen=True)
class Scenario:
    key: int
    problem: str
    fix: str
    switch: str
    base: dict[str, str]
    dag: Callable[[], Dag]
    workers: int
    task_ms: int
    old_rows: int
    faults: list[Fault] = field(default_factory=list)
    measures: list[str] = field(default_factory=list)


ON = "1"

SCENARIOS: list[Scenario] = [
    Scenario(
        key=1,
        problem="Two workers run the same task",
        fix="One-statement claim with SKIP LOCKED",
        switch="FIX_ATOMIC_CLAIM",
        base={
            "FIX_LEASE": ON,
            "FIX_FENCING": ON,
            "FIX_FANIN_COUNTER": ON,
            "FIX_READY_INDEX": ON,
        },
        dag=lambda: wide(2000, SEED),
        workers=16,
        task_ms=5,
        old_rows=0,
        measures=["overlapping", "executions_per_task", "dag_latency_s"],
    ),
    Scenario(
        key=2,
        problem="A crashed worker leaves a task running forever",
        fix="Lease with heartbeat and sweep",
        switch="FIX_LEASE",
        base={
            "FIX_ATOMIC_CLAIM": ON,
            "FIX_FENCING": ON,
            "FIX_FANIN_COUNTER": ON,
            "FIX_READY_INDEX": ON,
        },
        dag=lambda: layered(10, 50, 3, SEED),
        workers=8,
        task_ms=30,
        old_rows=0,
        faults=[Fault(0.5 * t, "kill") for t in range(1, 9)],
        measures=["stuck", "executions_per_task"],
    ),
    Scenario(
        key=3,
        problem="A paused worker writes a stale result",
        fix="Fencing token on heartbeat and completion",
        switch="FIX_FENCING",
        base={
            "FIX_ATOMIC_CLAIM": ON,
            "FIX_LEASE": ON,
            "FIX_FANIN_COUNTER": ON,
            "FIX_READY_INDEX": ON,
        },
        dag=lambda: layered(10, 50, 3, SEED),
        workers=8,
        task_ms=30,
        old_rows=0,
        faults=[Fault(t, "pause", 2.5) for t in (0.3, 0.7, 1.1, 1.5, 1.9)],
        measures=["stale_completions", "overlapping", "wrong_values"],
    ),
    Scenario(
        key=4,
        problem="A fan-in task never starts",
        fix="Counter decrement in the completion transaction",
        switch="FIX_FANIN_COUNTER",
        base={
            "FIX_ATOMIC_CLAIM": ON,
            "FIX_LEASE": ON,
            "FIX_FENCING": ON,
            "FIX_READY_INDEX": ON,
        },
        dag=lambda: fan_in(60, 16, SEED),
        workers=16,
        task_ms=10,
        old_rows=0,
        measures=["stuck", "executions_per_task"],
    ),
    Scenario(
        key=5,
        problem="The claim and the lease sweep scan the whole table",
        fix="Partial indexes on the ready and running tasks",
        switch="FIX_READY_INDEX",
        base={
            "FIX_ATOMIC_CLAIM": ON,
            "FIX_LEASE": ON,
            "FIX_FENCING": ON,
            "FIX_FANIN_COUNTER": ON,
        },
        dag=lambda: chain(100, SEED),
        workers=4,
        task_ms=5,
        old_rows=2_000_000,
        measures=["dag_latency_s", "hop_p50_ms", "rows_read_per_task", "queries_per_task"],
    ),
]
