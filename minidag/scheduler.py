from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg

from minidag.dag import Dag

NOTIFY = "SELECT pg_notify('task_ready', '')"


async def submit(conn: asyncpg.Connection, dag: Dag, notify: bool) -> int:
    indegree = dict.fromkeys(dag.weights, 0)
    for _, child in dag.edges:
        indegree[child] += 1
    ids = list(dag.weights)
    async with conn.transaction():
        run_id = await conn.fetchval("INSERT INTO runs (dag) VALUES ($1) RETURNING id", dag.name)
        await conn.execute(
            """
            INSERT INTO tasks (run_id, task_id, state, remaining_parents, weight, ready_at)
            SELECT $1, t.id, CASE WHEN t.n = 0 THEN 'ready' ELSE 'pending' END, t.n, t.w,
                   CASE WHEN t.n = 0 THEN clock_timestamp() END
            FROM unnest($2::text[], $3::int[], $4::int[]) AS t(id, n, w)
            """,
            run_id,
            ids,
            [indegree[t] for t in ids],
            [dag.weights[t] for t in ids],
        )
        await conn.copy_records_to_table(
            "edges",
            records=[(run_id, p, c) for p, c in dag.edges],
            columns=["run_id", "parent", "child"],
        )
        if notify:
            await conn.execute(NOTIFY)
    return run_id


async def load_old_rows(conn: asyncpg.Connection, n: int) -> None:
    async with conn.transaction():
        run_id = await conn.fetchval(
            "INSERT INTO runs (dag, finished_at) VALUES ('old', clock_timestamp()) RETURNING id"
        )
        await conn.execute(
            """
            INSERT INTO tasks (run_id, task_id, state, weight, value, fence, attempts,
                               ready_at, started_at, finished_at)
            SELECT $1, 'old-' || g, 'done', 1, 1, 1, 1,
                   clock_timestamp(), clock_timestamp(), clock_timestamp()
            FROM generate_series(1, $2::int) AS g
            """,
            run_id,
            n,
        )


async def sweep_expired(conn: asyncpg.Connection, notify: bool) -> int:
    async with conn.transaction():
        status = await conn.execute(
            """
            UPDATE tasks SET state = 'ready', owner = NULL, lease_until = NULL,
                   ready_at = clock_timestamp()
            WHERE state = 'running' AND lease_until < clock_timestamp()
            """
        )
        count = int(status.split()[-1])
        if notify and count > 0:
            await conn.execute(NOTIFY)
    return count


DECREMENT = """
UPDATE tasks c SET remaining_parents = c.remaining_parents - 1,
       state = CASE WHEN c.remaining_parents = 1 THEN 'ready' ELSE c.state END,
       ready_at = CASE WHEN c.remaining_parents = 1 THEN clock_timestamp() ELSE c.ready_at END
FROM edges e
WHERE e.run_id = $1 AND e.parent = $2 AND c.run_id = e.run_id AND c.task_id = e.child
RETURNING c.state
"""


async def complete_and_promote(
    conn: asyncpg.Connection,
    claim: Any,
    value: int,
    fencing: bool,
    notify: bool,
    between: Callable[[], Awaitable[None]] | None = None,
) -> bool:
    """Mark the task done and decrement every child counter in one transaction."""
    async with conn.transaction():
        status = await conn.execute(
            "UPDATE tasks SET state = 'done', value = $3, finished_at = clock_timestamp() "
            "WHERE run_id = $1 AND task_id = $2"
            + (" AND state = 'running' AND fence = $4" if fencing else ""),
            claim.run_id,
            claim.task_id,
            value,
            *((claim.fence,) if fencing else ()),
        )
        if status != "UPDATE 1":
            return False
        if between:
            await between()
        children = await conn.fetch(DECREMENT, claim.run_id, claim.task_id)
        if notify and any(c["state"] == "ready" for c in children):
            await conn.execute(NOTIFY)
    return True
