import pytest

from minidag.db import apply_schema, set_ready_index
from minidag.settings import Settings


def test_from_env_reads_switches(monkeypatch):
    monkeypatch.setenv("FIX_LEASE", "1")
    monkeypatch.setenv("FIX_FENCING", "0")
    s = Settings.from_env()
    assert s.fix_lease is True and s.fix_fencing is False and s.fix_atomic_claim is False


def test_heartbeat_must_fit_four_times_in_lease():
    with pytest.raises(ValueError, match="heartbeat_ms"):
        Settings(lease_ms=1000, heartbeat_ms=300)


async def test_schema_twice_is_safe(conn):
    await apply_schema(conn)
    await apply_schema(conn)
    names = {
        r["tablename"]
        for r in await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    }
    assert {"runs", "tasks", "edges", "executions", "worker_stats"} <= names


async def test_ready_index_on_and_off(conn):
    await set_ready_index(conn, True)
    await set_ready_index(conn, True)
    await set_ready_index(conn, False)
    idx = await conn.fetchval("SELECT count(*) FROM pg_indexes WHERE indexname LIKE 'tasks_%_idx'")
    assert idx == 0
