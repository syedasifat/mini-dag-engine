from dataclasses import dataclass

import asyncpg

from minidag.dag import Dag

OVERLAPS = """
SELECT count(*) FROM executions a
JOIN executions b ON b.run_id = a.run_id AND b.task_id = a.task_id AND b.id > a.id
WHERE a.run_id = $1
  AND a.ended_at IS NOT NULL AND b.ended_at IS NOT NULL
  AND a.started_at < b.ended_at AND b.started_at < a.ended_at
"""

STALE = """
SELECT count(*) FROM executions e
JOIN tasks t ON t.run_id = e.run_id AND t.task_id = e.task_id
WHERE e.run_id = $1 AND e.outcome = 'accepted' AND e.fence < t.fence
"""

WRONG_ORDER = """
SELECT count(*) FROM tasks t
WHERE t.run_id = $1 AND EXISTS (
    SELECT 1 FROM edges e
    WHERE e.run_id = t.run_id AND e.child = t.task_id
      AND (SELECT min(x.started_at) FROM executions x
           WHERE x.run_id = t.run_id AND x.task_id = t.task_id)
        < coalesce((SELECT min(p.ended_at) FROM executions p
                    WHERE p.run_id = e.run_id AND p.task_id = e.parent
                      AND p.outcome = 'accepted'), 'infinity'))
"""

LATENCY = """
SELECT extract(epoch FROM max(first_done) - (SELECT submitted_at FROM runs WHERE id = $1))
FROM (SELECT min(ended_at) AS first_done FROM executions
      WHERE run_id = $1 AND outcome = 'accepted' GROUP BY task_id) f
"""

HOP = """
SELECT percentile_cont(0.5) WITHIN GROUP (
    ORDER BY extract(epoch FROM started_at - ready_at) * 1000)
FROM tasks WHERE run_id = $1 AND started_at IS NOT NULL AND ready_at IS NOT NULL
"""


@dataclass(frozen=True)
class Audit:
    overlapping: int
    stuck: int
    stale_completions: int
    wrong_order_starts: int
    wrong_values: int
    executions_per_task: float
    dag_latency_s: float
    hop_p50_ms: float


async def audit(conn: asyncpg.Connection, run_id: int, dag: Dag) -> Audit:
    stuck = await conn.fetchval(
        "SELECT count(*) FROM tasks WHERE run_id = $1 AND state <> 'done'", run_id
    )
    expected = dag.expected_values()
    done = await conn.fetch(
        "SELECT task_id, value FROM tasks WHERE run_id = $1 AND state = 'done'", run_id
    )
    wrong_values = sum(1 for r in done if expected.get(r["task_id"]) != r["value"])
    executions = await conn.fetchval("SELECT count(*) FROM executions WHERE run_id = $1", run_id)
    tasks = await conn.fetchval("SELECT count(*) FROM tasks WHERE run_id = $1", run_id)
    return Audit(
        overlapping=await conn.fetchval(OVERLAPS, run_id),
        stuck=stuck,
        stale_completions=await conn.fetchval(STALE, run_id),
        wrong_order_starts=await conn.fetchval(WRONG_ORDER, run_id),
        wrong_values=wrong_values,
        executions_per_task=executions / tasks if tasks else 0.0,
        dag_latency_s=float(await conn.fetchval(LATENCY, run_id) or 0.0),
        hop_p50_ms=float(await conn.fetchval(HOP, run_id) or 0.0),
    )


async def rows_read(conn: asyncpg.Connection) -> int:
    """Rows the tasks table has read so far, from the statistics views."""
    await conn.execute("SELECT pg_stat_force_next_flush()")
    await conn.execute("SELECT pg_stat_clear_snapshot()")
    return int(
        await conn.fetchval(
            "SELECT coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0) "
            "FROM pg_stat_user_tables WHERE relname = 'tasks'"
        )
        or 0
    )
