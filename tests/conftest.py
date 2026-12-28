"""Every PostgreSQL test owns a fresh schema, including child processes."""

import os
from collections.abc import Callable, Iterator
from uuid import uuid4

import pytest


@pytest.fixture
def pg_dsn() -> Iterator[str]:
    dsn = os.environ.get("BLIND_FATE_TEST_POSTGRESQL_DSN")
    if not dsn:
        pytest.skip("BLIND_FATE_TEST_POSTGRESQL_DSN is not configured")
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    name = f"bf_test_{uuid4().hex}"
    schema = sql.Identifier(name)
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            yield make_conninfo(dsn, options=f"-c search_path={name} -c lock_timeout=10s")
        finally:
            db.execute("SET lock_timeout = '10s'")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.fixture
def damage_log(pg_dsn: str) -> Callable[[int, bytes | None], None]:
    """Simulate damaged storage in a private fixture, not an authorized writer."""
    import psycopg

    def damage(offset: int, body: bytes | None) -> None:
        with psycopg.connect(pg_dsn) as db:
            row = db.execute("SELECT current_schema()").fetchone()
            assert row and row[0].startswith("bf_test_")
            # Only this transaction ever sees the altered test schema.
            db.execute("ALTER TABLE blind_fate_store_log DISABLE TRIGGER blind_fate_store_immutable")
            if body is None:
                result = db.execute("DELETE FROM blind_fate_store_log WHERE n=%s", (offset,))
            else:
                result = db.execute("UPDATE blind_fate_store_log SET body=%s WHERE n=%s", (body, offset))
            assert result.rowcount == 1
            db.execute("ALTER TABLE blind_fate_store_log ENABLE TRIGGER blind_fate_store_immutable")

    return damage
