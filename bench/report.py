from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from bench.scenarios import Scenario

START = "<!-- results:start -->"
END = "<!-- results:end -->"

LABELS = {
    "overlapping": "Overlapping executions",
    "stuck": "Stuck tasks",
    "stale_completions": "Stale completions accepted",
    "wrong_order_starts": "Wrong-order starts",
    "wrong_values": "Wrong values",
    "executions_per_task": "Executions per task",
    "dag_latency_s": "DAG latency",
    "hop_p50_ms": "Hop latency p50",
    "queries_per_task": "Queries per task",
    "rows_read_per_task": "Rows read per task",
}


@dataclass(frozen=True)
class RunResult:
    overlapping: int
    stuck: int
    stale_completions: int
    wrong_order_starts: int
    wrong_values: int
    executions_per_task: float
    dag_latency_s: float
    hop_p50_ms: float
    queries_per_task: float
    rows_read_per_task: float
    seconds: float
    end: Literal["done", "stalled", "timed out"]


def cell(r: RunResult, measure: str) -> str:
    v = getattr(r, measure)
    if measure == "executions_per_task":
        text = f"{v:.2f}"
    elif measure == "dag_latency_s":
        text = f"{v:.1f} s"
    elif measure == "hop_p50_ms":
        text = f"{v:.1f} ms"
    elif measure == "queries_per_task":
        text = f"{v:.1f}"
    elif measure == "rows_read_per_task":
        text = f"{v:,.0f}"
    else:
        text = str(int(v))
    return text if r.end == "done" else f"{text} ({r.end})"


Rows = list[tuple[Scenario, RunResult, RunResult]]


def _table(rows: Rows) -> str:
    lines = [
        "| # | Problem | Switch | Measure | Fix off | Fix on |",
        "|---|---|---|---|---|---|",
    ]
    for s, off, on in rows:
        for m in s.measures:
            lines.append(
                f"| {s.key} | {s.problem} | `{s.switch}` | {LABELS[m]} | {cell(off, m)} "
                f"| {cell(on, m)} |"
            )
    return "\n".join(lines)


def replace_readme_table(readme: str, rows: Rows) -> str:
    if START not in readme or END not in readme:
        raise ValueError(f"The README needs the markers {START} and {END}.")
    head, rest = readme.split(START, 1)
    _, tail = rest.split(END, 1)
    return f"{head}{START}\n{_table(rows)}\n{END}{tail}"


def results_md(rows: Rows, machine: str, now: datetime) -> str:
    out = [
        "# Results",
        "",
        f"Measured by `make bench` on {now:%Y-%m-%d %H:%M} UTC.",
        f"Machine: {machine}.",
        "",
        "Each scenario runs once with its fix off and once with its fix on. "
        "The other switches have the values in the scenario table of the README. "
        "A run ends `done`, `stalled` (no task finished for 5 s after the last fault) "
        "or `timed out` (60 s).",
        "",
        _table(rows),
        "",
        "## All measures",
        "",
    ]
    measures = list(LABELS)
    for s, off, on in rows:
        out += [
            f"### Scenario {s.key}: {s.problem}",
            "",
            f"Switch `{s.switch}`; {s.workers} workers; `task_ms` {s.task_ms}; "
            f"{s.old_rows:,} old rows; {len(s.faults)} faults.",
            "",
            "| Measure | Fix off | Fix on |",
            "|---|---|---|",
            f"| Run end | {off.end} | {on.end} |",
            f"| Run time | {off.seconds:.1f} s | {on.seconds:.1f} s |",
        ]
        out += [f"| {LABELS[m]} | {cell(off, m)} | {cell(on, m)} |" for m in measures]
        out.append("")
    return "\n".join(out)
