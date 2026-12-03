from minidag.audit import audit
from minidag.dag import Dag

RUN = 1
BASE = "timestamptz '2026-01-01 00:00:00+00'"


def tiny_dag() -> Dag:
    return Dag("t", {"t1": 1, "t2": 2}, [("t1", "t2")])


async def insert_run(conn):
    await conn.execute(f"INSERT INTO runs (dag, submitted_at) VALUES ('t', {BASE})")


async def insert_task(conn, task_id, fence=1, state="done", value=None, weight=1, remaining=0):
    await conn.execute(
        "INSERT INTO tasks (run_id, task_id, state, weight, value, fence, remaining_parents) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7)",
        RUN,
        task_id,
        state,
        weight,
        value,
        fence,
        remaining,
    )


async def insert_executions(conn, task_id, spans, fence=1, outcome="accepted"):
    for start, end in spans:
        await conn.execute(
            "INSERT INTO executions "
            "(run_id, task_id, worker, fence, started_at, ended_at, outcome) "
            f"VALUES ($1, $2, 'w', $3, {BASE} + $4 * interval '1 second', "
            f"CASE WHEN $5::float8 IS NULL THEN NULL "
            f"ELSE {BASE} + $5 * interval '1 second' END, $6)",
            RUN,
            task_id,
            fence,
            start,
            end,
            outcome if end is not None else None,
        )


async def test_overlap_ignores_executions_without_end(conn):
    await insert_run(conn)
    await insert_executions(conn, "t1", [(0.0, 1.0), (0.5, 1.5), (0.2, None)])
    assert (await audit(conn, RUN, tiny_dag())).overlapping == 1


async def test_stale_completion_is_an_accepted_old_fence(conn):
    await insert_run(conn)
    await insert_task(conn, "t1", fence=2)
    await insert_executions(conn, "t1", [(0.0, 1.0)], fence=1, outcome="accepted")
    await insert_executions(conn, "t1", [(1.0, 2.0)], fence=2, outcome="accepted")
    assert (await audit(conn, RUN, tiny_dag())).stale_completions == 1


async def test_stuck_and_wrong_values(conn):
    await insert_run(conn)
    await insert_task(conn, "t1", value=1, weight=1)
    await insert_task(conn, "t2", state="done", value=99, weight=2)
    await insert_task(conn, "t3", state="pending")
    a = await audit(conn, RUN, tiny_dag())
    assert a.stuck == 1
    assert a.wrong_values == 1


async def test_wrong_order_start_is_a_child_that_starts_before_its_parent_completes(conn):
    await insert_run(conn)
    await insert_task(conn, "t1")
    await insert_task(conn, "t2")
    await conn.execute("INSERT INTO edges VALUES ($1, 't1', 't2')", RUN)
    await insert_executions(conn, "t1", [(1.0, 2.0)])
    await insert_executions(conn, "t2", [(1.5, 2.5)])
    assert (await audit(conn, RUN, tiny_dag())).wrong_order_starts == 1
    await conn.execute("TRUNCATE executions")
    await insert_executions(conn, "t1", [(1.0, 2.0)])
    await insert_executions(conn, "t2", [(2.0, 3.0)])
    assert (await audit(conn, RUN, tiny_dag())).wrong_order_starts == 0
