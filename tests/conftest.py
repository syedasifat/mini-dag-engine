import asyncpg
import pytest
import pytest_asyncio

from minidag.db import apply_schema, reset
from minidag.settings import Settings

ADMIN_DSN = "postgresql://minidag:minidag@localhost:60432/minidag"
TEST_DSN = "postgresql://minidag:minidag@localhost:60432/minidag_test"


@pytest_asyncio.fixture(scope="session")
async def dsn():
    admin = await asyncpg.connect(ADMIN_DSN)
    exists = await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = 'minidag_test'")
    if not exists:
        await admin.execute("CREATE DATABASE minidag_test")
    await admin.close()
    c = await asyncpg.connect(TEST_DSN)
    await apply_schema(c)
    await c.close()
    return TEST_DSN


@pytest_asyncio.fixture
async def conn(dsn):
    c = await asyncpg.connect(dsn)
    await reset(c)
    await c.execute("DROP INDEX IF EXISTS tasks_ready_idx")
    await c.execute("DROP INDEX IF EXISTS tasks_lease_idx")
    yield c
    await c.close()


@pytest.fixture
def settings(dsn):
    def make(**kw) -> Settings:
        return Settings(dsn=dsn, **kw)

    return make
