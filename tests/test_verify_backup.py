"""Exercise the offline CLI only against two disposable PostgreSQL schemas."""

import importlib.util
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from types import ModuleType
from uuid import uuid4

import psycopg
import pytest
from blind_fate import Change, Decoded, Gap, Observation, Sample, SessionConfig, Source
from blind_fate.runtime import Plugin
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import TupleRow

from blind_fate_store_postgresql import Client, store_factory

_TOOLS = Path(__file__).resolve().parents[1] / "tools"


def _load_tool(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, _TOOLS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


verify_backup = _load_tool("verify_backup")
temporary_schema = _load_tool("benchmark_postgresql").temporary_schema


@pytest.fixture
def restored(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    with temporary_schema(pg_dsn) as dsn:
        monkeypatch.setenv("SOURCE_DB", pg_dsn)
        monkeypatch.setenv("RESTORE_DB", dsn)
        yield dsn


def _populate(dsn: str, *, reverse: bool = False, body: bytes = b"middle") -> None:
    factory = store_factory(dsn)
    paths = ("Meter", "meter/二")
    for name in reversed(paths) if reverse else paths:
        with closing(factory(Path(name), b"private-identity")) as store:
            if name == "meter/二":
                store.commit_many(0, (b"one", body, b"three"), b"private-snapshot")


def test_different_ids_and_large_binary_rows(
    pg_dsn: str,
    restored: str,
    damage_log: Callable[[int, bytes | None], None],
    capsys: pytest.CaptureFixture[str],
) -> None:
    body = b"\x00\xff" * (2 * 1024 * 1024) + b"!"
    _populate(pg_dsn, body=body)
    _populate(restored, reverse=True, body=body)
    assert verify_backup.main([]) == 0
    damage_log(2, body[:-1] + b"?")
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_log" in error and "meter/二" in error and "offset=2" in error
    assert len(error) < 200


def test_both_scans_are_read_only_repeatable_read(
    pg_dsn: str, restored: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    connections: set[int] = set()
    fetch = psycopg.ServerCursor.fetchone

    def checked(cursor: psycopg.ServerCursor[TupleRow]) -> TupleRow | None:
        db = cursor.connection
        connections.add(db.info.backend_pid)
        settings = db.execute(
            "SELECT current_setting('transaction_read_only'), current_setting('transaction_isolation')"
        ).fetchone()
        assert settings == ("on", "repeatable read")
        return fetch(cursor)

    monkeypatch.setattr(psycopg.ServerCursor, "fetchone", checked)
    assert verify_backup.main([]) == 0
    assert len(connections) == 2


def test_missing_tail_precedes_older_snapshot(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with closing(store_factory(pg_dsn)(Path("meter/二"), b"private-identity")) as store:
        store.checkpoint()
        store.commit(3, b"four", b"next")
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_log" in error and "offset=4" in error


def test_first_changed_log_precedes_changed_seal(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored, body=b"private-payload")
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_log" in error and "offset=2" in error
    assert "private" not in error


def test_missing_row_uses_earlier_key(
    pg_dsn: str,
    restored: str,
    damage_log: Callable[[int, bytes | None], None],
    capsys: pytest.CaptureFixture[str],
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    damage_log(2, None)
    assert verify_backup.main([]) == 1
    assert "offset=2" in capsys.readouterr().err


@pytest.mark.parametrize("field", ["identity", "snapshot", "revision", "seal"])
def test_tip_bytes(pg_dsn: str, restored: str, field: str, capsys: pytest.CaptureFixture[str]) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored) as db:
        db.execute(
            psycopg.sql.SQL("UPDATE blind_fate_store_tip SET {} = %s WHERE n = 3").format(
                psycopg.sql.Identifier(field)
            ),
            (b"private!" * 4,),
        )
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_tip" in error and "meter/二" in error and "offset=3" in error
    assert "private" not in error


def _decode(item: Sample) -> Decoded[int]:
    return Decoded(int(item.content))


class _Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        return Change(state + current.value)


@pytest.mark.parametrize("field", ["checksum", "fingerprint", "last_n"])
def test_receipt_uses_first_offset(
    pg_dsn: str, restored: str, field: str, capsys: pytest.CaptureFixture[str]
) -> None:
    source = Source("backup", "test", 1, "counter", "synthetic")
    plugin = Plugin(SessionConfig(source, "v1"), _decode, _Counter())
    first, batch = uuid4(), uuid4()
    for dsn in (pg_dsn, restored):
        with Client(plugin, Path("counter"), dsn=dsn) as client:
            client.accept(Gap(), request_id=first)
            client.accept_many((Sample(source, 1, 1, b"7"), Gap()), request_id=batch)
    assert verify_backup.main([]) == 0
    with psycopg.connect(restored) as db:
        db.execute(
            psycopg.sql.SQL("UPDATE blind_fate_store_request SET {} = %s WHERE first_n = 2").format(
                psycopg.sql.Identifier(field)
            ),
            (2 if field == "last_n" else bytes(32),),
        )
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_request" in error and "counter" in error and "offset=2" in error
    assert str(batch) not in error


def test_digest_without_body_change(pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored) as db:
        db.execute("ALTER TABLE blind_fate_store_log DISABLE TRIGGER blind_fate_store_immutable")
        db.execute("UPDATE blind_fate_store_log SET digest = %s WHERE n = 2", (bytes(32),))
        db.execute("ALTER TABLE blind_fate_store_log ENABLE TRIGGER blind_fate_store_immutable")
    assert verify_backup.main([]) == 1
    error = capsys.readouterr().err
    assert "blind_fate_store_log" in error and "offset=2" in error


def test_missing_table_and_wrong_format_are_never_repaired(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored, autocommit=True) as db:
        db.execute("UPDATE blind_fate_store_meta SET format = 5")
        assert verify_backup.main([]) != 0
        assert "blind_fate_store_meta" in capsys.readouterr().err
        assert db.execute("SELECT format FROM blind_fate_store_meta").fetchone() == (5,)
        db.execute("UPDATE blind_fate_store_meta SET format = 6")
        db.execute("DROP TABLE blind_fate_store_request CASCADE")
        assert verify_backup.main([]) == 2
        assert "blind_fate_store_request" in capsys.readouterr().err
        assert db.execute("SELECT to_regclass('blind_fate_store_request')").fetchone() == (None,)


def test_reject_filtered_or_rewritten_tables_until_restored(pg_dsn: str, restored: str) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored, autocommit=True) as db:
        db.execute("ALTER TABLE blind_fate_store_tip ENABLE ROW LEVEL SECURITY")
        assert verify_backup.main([]) == 2
        db.execute("ALTER TABLE blind_fate_store_tip DISABLE ROW LEVEL SECURITY")
        db.execute("CREATE RULE guard AS ON DELETE TO blind_fate_store_request DO INSTEAD NOTHING")
        assert verify_backup.main([]) == 2
        db.execute("DROP RULE guard ON blind_fate_store_request")
        assert verify_backup.main([]) == 0


def test_reject_ambiguous_path_even_if_only_one_schema_exists(
    pg_dsn: str, restored: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    options = conninfo_to_dict(restored)["options"]
    assert isinstance(options, str)
    ambiguous = options.replace("search_path=", f"search_path=missing_{uuid4().hex},")
    monkeypatch.setenv("RESTORE_DB", make_conninfo(restored, options=ambiguous))
    assert verify_backup.main([]) == 2


def test_same_server_alias_is_rejected_as_same_target(
    pg_dsn: str, restored: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    source = conninfo_to_dict(pg_dsn)
    assert source["host"] == "127.0.0.1"
    monkeypatch.setenv("RESTORE_DB", make_conninfo(pg_dsn, host="localhost"))
    assert verify_backup.main([]) == 2
    assert "separate copies" in capsys.readouterr().err


def test_distinct_schema_oids_are_separate_targets(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(pg_dsn) as source, psycopg.connect(restored) as restore:
        source_identity = source.execute(
            """SELECT (SELECT system_identifier FROM pg_catalog.pg_control_system()),
                      (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()),
                      (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = current_schema())"""
        ).fetchone()
        restore_identity = restore.execute(
            """SELECT (SELECT system_identifier FROM pg_catalog.pg_control_system()),
                      (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()),
                      (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = current_schema())"""
        ).fetchone()
    assert source_identity is not None and restore_identity is not None
    assert source_identity[:2] == restore_identity[:2]
    assert source_identity[2] != restore_identity[2]
    assert verify_backup.main([]) == 0
    assert capsys.readouterr().out == "OK format 6 data match\n"


def test_rejects_tip_inheritance_that_duplicates_join_rows(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored) as db:
        db.execute("CREATE TABLE copied_tip () INHERITS (blind_fate_store_tip)")
        db.execute(
            """INSERT INTO copied_tip (id, stream, identity, n, snapshot, revision, seal)
               SELECT id, stream, identity, n, snapshot, revision, seal
                 FROM blind_fate_store_tip WHERE stream = 'Meter'"""
        )
    assert verify_backup.main([]) == 2
    assert "inheritance" in capsys.readouterr().err


def test_rejects_tip_without_unique_logical_stream_key(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored) as db:
        db.execute("ALTER TABLE blind_fate_store_tip DROP CONSTRAINT blind_fate_store_tip_stream_key")
    assert verify_backup.main([]) == 2
    assert "unique stream key" in capsys.readouterr().err


def test_rejects_duplicate_tip_ids_after_primary_key_removal(
    pg_dsn: str, restored: str, capsys: pytest.CaptureFixture[str]
) -> None:
    _populate(pg_dsn)
    _populate(restored)
    with psycopg.connect(restored) as db:
        first, second = db.execute("SELECT id FROM blind_fate_store_tip ORDER BY stream").fetchmany(2)
        db.execute("ALTER TABLE blind_fate_store_tip DROP CONSTRAINT blind_fate_store_tip_pkey CASCADE")
        db.execute("ALTER TABLE blind_fate_store_tip ALTER COLUMN id DROP IDENTITY")
        db.execute("UPDATE blind_fate_store_tip SET id = 9223372036854775807 WHERE id = %s", (second[0],))
        db.execute("UPDATE blind_fate_store_tip SET id = %s WHERE id = 9223372036854775807", (first[0],))
    assert verify_backup.main([]) == 2
    assert "unique id key" in capsys.readouterr().err


def test_no_implicit_connection_or_secret_in_diagnostics(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("SOURCE_DB", raising=False)
    monkeypatch.delenv("RESTORE_DB", raising=False)
    assert verify_backup.main([]) == 2
    monkeypatch.setenv("SOURCE_DB", "invalid-option=private-secret")
    monkeypatch.setenv("RESTORE_DB", "invalid-option=private-secret")
    assert verify_backup.main([]) == 2
    output = capsys.readouterr()
    assert "private-secret" not in output.err + output.out
