from minidag.dag import Dag, chain, layered
from minidag.scheduler import submit
from minidag.worker import Worker


def test_expected_values_of_a_diamond():
    d = Dag(
        "d",
        {"a": 1, "b": 2, "c": 3, "d": 4},
        [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")],
    )
    assert d.expected_values() == {"a": 1, "b": 3, "c": 4, "d": 11}


def test_layered_shape_has_fan_in_parents():
    d = layered(layers=3, width=5, fan_in=3, seed=1)
    assert len(d.weights) == 15
    assert all(len(d.parents(t)) == 3 for t in d.weights if not t.startswith("L0"))


async def test_one_worker_finishes_a_chain_with_correct_values(conn, settings):
    dag = chain(20, seed=1)
    run_id = await submit(conn, dag, notify=False)
    w = Worker(settings(task_ms=1))
    await w.start()
    while await w.run_one():
        pass
    await w.close()
    rows = await conn.fetch("SELECT task_id, state, value FROM tasks WHERE run_id = $1", run_id)
    assert all(r["state"] == "done" for r in rows)
    assert {r["task_id"]: r["value"] for r in rows} == dag.expected_values()


async def test_run_one_on_empty_table_returns_false(conn, settings):
    w = Worker(settings())
    await w.start()
    assert await w.run_one() is False
    await w.close()
