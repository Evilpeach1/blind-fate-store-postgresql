"""Boundary checks at the public Store and connection factory."""

from contextlib import closing
from pathlib import Path
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import psycopg
import pytest
from blind_fate.runtime import FormatError, StorageError
from psycopg import sql
from psycopg.conninfo import make_conninfo

from blind_fate_store_postgresql import PostgreSQLStore, store_factory
from blind_fate_store_postgresql._schema import _configure

PATH = Path("input")
IDENTITY = b"test.v1"


def test_factory_does_not_display_connection_details() -> None:
    dsn = "dbname=test password=omitted-from-display"
    assert "omitted-from-display" not in repr(store_factory(dsn))


def test_unsupported_postgresql_version_rejected_before_initialization() -> None:
    db = Mock(spec=psycopg.Connection)
    db.info.server_version = 160012
    with pytest.raises(FormatError, match="unsupported_journal"):
        _configure(db)
    db.execute.assert_not_called()


@pytest.mark.parametrize("dsn", [None, "", "   ", b"dbname=test"])
def test_invalid_dsn_never_falls_back_to_environment(dsn: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(psycopg, "connect", lambda *args, **kwargs: pytest.fail("connected"))
    with pytest.raises(ValueError, match="dsn"):
        store_factory(dsn)
    with pytest.raises(ValueError, match="dsn"):
        PostgreSQLStore(PATH, IDENTITY, dsn=dsn).close()


@pytest.mark.parametrize(
    "name",
    [".", "..", "a/../b", "/abs", "z:/file", "a:b", "   ", "a\x00b", "x\udff0", "超" * 342],
)
def test_invalid_path_rejected_before_connection(name: str) -> None:
    with pytest.raises(StorageError, match="invalid_configuration"):
        store_factory("invalid connection")(Path(name), IDENTITY).close()


@pytest.mark.parametrize("identity", [b"", "wrong", None])
def test_invalid_identity_rejected_before_connection(identity: Any) -> None:
    with pytest.raises(StorageError, match="invalid_configuration"):
        store_factory("invalid connection")(PATH, identity).close()


def test_invalid_connection_never_echoes_its_parameters() -> None:
    with pytest.raises(StorageError, match="journal_open") as error:
        store_factory("invalid-connection=omitted-from-display")(PATH, IDENTITY).close()
    assert "omitted-from-display" not in str(error.value)


def test_missing_schema_cannot_reset_search_path_to_public(pg_dsn: str) -> None:
    # Inspect configuration in isolation: even the broken variant must never run DDL in public.
    missing = "bf_missing_" + uuid4().hex
    with psycopg.connect(pg_dsn) as db:
        db.execute(sql.SQL("SET search_path={}").format(sql.Identifier(missing)))
        assert db.execute("SELECT current_schema()").fetchone() == (None,)
        with pytest.raises(StorageError, match="journal_open"):
            _configure(db)
        assert db.execute("SELECT current_schema()").fetchone() == (None,)


def test_mixed_case_schema_and_distinct_case_sensitive_streams(pg_dsn: str) -> None:
    # Rename only the fixture's own empty namespace and restore it for teardown.
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        row = db.execute("SELECT current_schema()").fetchone()
        assert row and row[0].startswith("bf_test_")
        name = row[0]
        mixed = name.upper()
        rename = sql.SQL("ALTER SCHEMA {} RENAME TO {}")
        db.execute(rename.format(sql.Identifier(name), sql.Identifier(mixed)))
        try:
            factory = store_factory(make_conninfo(pg_dsn, options=f'-c search_path="{mixed}"'))
            with closing(factory(Path("Input"), IDENTITY)) as first:
                first.commit(0, b"one", b"checkpoint")
            with closing(factory(PATH, IDENTITY)) as other:
                assert other.checkpoint() == (0, None)
            with closing(factory(Path("Input"), IDENTITY)) as restored:
                assert restored.checkpoint() == (1, b"checkpoint")
        finally:
            db.execute(rename.format(sql.Identifier(mixed), sql.Identifier(name)))


def test_closed_store_rejects_new_work(pg_dsn: str) -> None:
    store = store_factory(pg_dsn)(PATH, IDENTITY)
    store.close()
    store.close()
    with pytest.raises(StorageError, match="journal_open"):
        store.checkpoint()
    with pytest.raises(StorageError, match="journal_open"):
        store.rows(0, 0)
    with pytest.raises(StorageError, match="journal_open"):
        store.commit(0, b"row", b"snapshot")


def test_store_refuses_invalid_pages_and_batches_without_moving_tip(pg_dsn: str) -> None:
    with closing(store_factory(pg_dsn)(PATH, IDENTITY)) as store:
        for after, through in ((-1, 0), (2, 1), (0, True), (0, 2**63)):
            with pytest.raises(FormatError, match="invalid_page"):
                store.rows(after, through)
        for batch in ((), (b"",), (b"one", b"")):
            with pytest.raises(StorageError, match="invalid_batch"):
                store.commit_many(0, batch, b"snapshot")
        with pytest.raises(StorageError, match="invalid_batch"):
            store.commit(0, b"one", b"")
        with pytest.raises(StorageError, match="invalid_batch"):
            store.commit(False, b"one", b"snapshot")
        assert store.checkpoint() == (0, None)
        assert tuple(store.rows(0, 0)) == ()


@pytest.mark.parametrize("format_number", [1, 2, 3, 4, 5, 9999])
def test_existing_unknown_format_cannot_be_overwritten(pg_dsn: str, format_number: int) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as store:
        store.commit(0, b"one", b"tip")
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute("UPDATE blind_fate_store_meta SET format=%s", (format_number,))
        with pytest.raises(FormatError, match="unsupported_journal"):
            factory(PATH, IDENTITY).close()
        assert db.execute("SELECT format FROM blind_fate_store_meta").fetchone() == (format_number,)
        assert db.execute("SELECT n, body FROM blind_fate_store_log").fetchall() == [(1, b"one")]


def test_a_missing_first_schema_must_not_open_a_different_journal(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        row = db.execute("SELECT current_schema()").fetchone()
        assert row and row[0].startswith("bf_test_")
        wrong = f"bf_missing_{uuid4().hex}"
        ambiguous = make_conninfo(pg_dsn, options=f"-c search_path={wrong},{row[0]}")
        with pytest.raises(StorageError, match="journal_open"):
            store_factory(ambiguous)(PATH, IDENTITY).close()
        assert db.execute("SELECT to_regclass('blind_fate_store_meta')").fetchone() == (None,)


def test_default_search_path_is_never_an_implicit_target(pg_dsn: str) -> None:
    # Only run configuration checks. Never create objects in a default schema.
    with psycopg.connect(pg_dsn) as db:
        db.execute('SET search_path TO "$user", public')
        with pytest.raises(StorageError, match="journal_open"):
            _configure(db)
        db.execute("SET search_path TO public")
        with pytest.raises(StorageError, match="journal_open"):
            _configure(db)


def test_log_is_append_only_even_with_a_live_writer(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as store, psycopg.connect(pg_dsn, autocommit=True) as db:
        store.commit(0, b"original", b"first")
        with pytest.raises(psycopg.errors.CheckViolation, match="append-only"):
            db.execute("UPDATE blind_fate_store_log SET body=%s", (b"changed",))
        with pytest.raises(psycopg.errors.CheckViolation, match="append-only"):
            db.execute("DELETE FROM blind_fate_store_log")
        with pytest.raises(psycopg.errors.CheckViolation, match="append-only"):
            db.execute("TRUNCATE blind_fate_store_log CASCADE")
        store.commit(1, b"more", b"next")
        assert tuple(store.rows(0, 2)) == (b"original", b"more")
        db.execute("DROP TRIGGER blind_fate_store_immutable ON blind_fate_store_log")
        with pytest.raises(FormatError, match="unsupported_journal"):
            factory(PATH, IDENTITY).close()
        assert db.execute("SELECT n FROM blind_fate_store_tip").fetchone() == (2,)


def test_an_explicitly_quoted_schema_can_be_used(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        row = db.execute("SELECT current_schema()").fetchone()
        assert row and row[0].startswith("bf_test_")
        quoted = make_conninfo(pg_dsn, options=f'-c search_path="{row[0]}"')
        with closing(store_factory(quoted)(PATH, IDENTITY)) as store:
            assert store.checkpoint() == (0, None)


@pytest.mark.parametrize(
    "statement",
    [
        "ALTER TABLE blind_fate_store_tip DROP CONSTRAINT blind_fate_store_tip_stream_key",
        "ALTER TABLE blind_fate_store_meta DROP CONSTRAINT blind_fate_store_meta_pkey",
        "ALTER TABLE blind_fate_store_log DROP CONSTRAINT blind_fate_store_log_request_fk",
        "ALTER TABLE blind_fate_store_request DROP CONSTRAINT blind_fate_store_request_stream_id_last_n_fkey",
        "ALTER TABLE blind_fate_store_request ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE blind_fate_store_log DISABLE TRIGGER blind_fate_store_immutable",
        "CREATE OR REPLACE TRIGGER blind_fate_store_immutable BEFORE UPDATE ON blind_fate_store_log "
        "FOR EACH STATEMENT EXECUTE FUNCTION blind_fate_store_immutable()",
    ],
)
def test_missing_integrity_guards_cannot_silently_reopen(pg_dsn: str, statement: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as store:
        store.commit(0, b"one", b"tip")
    with psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute(statement)
        with pytest.raises(FormatError, match="unsupported_journal"):
            factory(PATH, IDENTITY).close()
        assert db.execute("SELECT n, snapshot FROM blind_fate_store_tip").fetchall() == [(1, b"tip")]
