from pathlib import Path

import asyncpg

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


async def apply_schema(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)


async def set_ready_index(conn: asyncpg.Connection, on: bool) -> None:
    if on:
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS tasks_ready_idx ON tasks (ready_at) WHERE state = 'ready'"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS tasks_lease_idx ON tasks (lease_until) "
            "WHERE state = 'running'"
        )
    else:
        await conn.execute("DROP INDEX IF EXISTS tasks_ready_idx")
        await conn.execute("DROP INDEX IF EXISTS tasks_lease_idx")


async def reset(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "TRUNCATE runs, tasks, edges, executions, worker_stats RESTART IDENTITY CASCADE"
    )


async def wait_for_db(dsn: str, timeout_s: float) -> None:
    import asyncio
    import time

    deadline = time.monotonic() + timeout_s
    while True:
        try:
            conn = await asyncpg.connect(dsn, timeout=2)
            await conn.close()
            return
        except (TimeoutError, OSError, asyncpg.PostgresError):
            if time.monotonic() >= deadline:
                raise SystemExit(
                    f"PostgreSQL is not reachable at {dsn}. Run make up first."
                ) from None
            await asyncio.sleep(0.5)
