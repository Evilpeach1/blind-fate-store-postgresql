"""Exercise the public Store contract against a real PostgreSQL instance."""

from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import psycopg
import pytest
from blind_fate import Change, Decoded, Gap, Observation, Sample, SessionConfig, Source, ValueLimits
from blind_fate.runtime import (
    BatchStore,
    Codec,
    FormatError,
    Limits,
    Plugin,
    Runtime,
    StaleWriterError,
    StorageError,
)
from psycopg.conninfo import make_conninfo

from blind_fate_store_postgresql import PostgreSQLStore, store_factory

PATH = Path("meter")
IDENTITY = b"meter.v1"
SOURCE = Source("integration", "postgresql", 0, "counter", "synthetic")


def decode(sample: Sample) -> Decoded[int]:
    return Decoded(int(sample.content))


class Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        return Change(state + current.value, (current.value,))


PLUGIN = Plugin(SessionConfig(SOURCE, "integration.v1"), decode, Counter())


def attempt(store: PostgreSQLStore, body: bytes) -> str:
    try:
        store.commit(0, body, body)
        return "committed"
    except StaleWriterError:
        return "stale"


def test_concurrent_writers_are_cas_serialized(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as first, closing(factory(PATH, IDENTITY)) as second:
        assert isinstance(first, BatchStore)
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = tuple(pool.map(attempt, (first, second), (b"a", b"b")))
        assert sorted(outcomes) == ["committed", "stale"]
        winner = (b"a", b"b")[outcomes.index("committed")]
        assert first.checkpoint() == second.checkpoint() == (1, winner)
        assert tuple(first.rows(0, 1)) == (winner,)


def test_abandoned_reader_never_rolls_back_an_acknowledged_commit(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as writer, closing(factory(PATH, IDENTITY)) as observer:
        writer.commit_many(0, (b"first", b"second"), b"tip")
        old_rows = writer.rows(0, 2)
        assert isinstance(old_rows, Generator)
        with closing(old_rows):
            assert next(old_rows) == b"first"
            writer.commit(2, b"third", b"new-tip")
            assert observer.checkpoint() == (3, b"new-tip")
        assert observer.checkpoint() == (3, b"new-tip")
        assert tuple(observer.rows(0, 3)) == (b"first", b"second", b"third")


@pytest.mark.parametrize(
    "action",
    [
        "RETURN NULL;",
        "RAISE EXCEPTION 'write failed';",
        "NEW.body := 'changed';",
        "NEW.digest := decode(repeat('00',32),'hex');",
        "NEW.n := 99;",
    ],
)
def test_middle_insert_skipped_or_failed_rolls_back_entire_batch(pg_dsn: str, action: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as store, psycopg.connect(pg_dsn, autocommit=True) as conn:
        store.commit(0, b"retained", b"tip")
        conn.execute(
            "CREATE FUNCTION fail_middle() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN IF NEW.n = 3 THEN " + action + " END IF; RETURN NEW; END $$"
        )
        conn.execute(
            "CREATE TRIGGER test_trigger BEFORE INSERT ON blind_fate_store_log "
            "FOR EACH ROW EXECUTE FUNCTION fail_middle()"
        )
        with pytest.raises(StorageError, match="unexpected_journal_changes|commit_unconfirmed"):
            store.commit_many(1, (b"a", b"b", b"c"), b"must-rollback")
        assert store.checkpoint() == (1, b"tip")
        assert tuple(store.rows(0, 1)) == (b"retained",)
        conn.execute("DROP TRIGGER test_trigger ON blind_fate_store_log")
        store.commit_many(1, (b"one", b"two"), b"snapshot")
        assert store.checkpoint() == (3, b"snapshot")
        assert tuple(store.rows(1, 3)) == (b"one", b"two")


@pytest.mark.parametrize("column", ["snapshot", "stream"])
def test_changed_checkpoint_inside_transaction_rolls_back_the_append(pg_dsn: str, column: str) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, IDENTITY)) as store,
        psycopg.connect(pg_dsn, autocommit=True) as conn,
    ):
        store.commit(0, b"first", b"one")
        conn.execute(
            "CREATE FUNCTION replace_tip() RETURNS trigger LANGUAGE plpgsql AS $$ "
            f"BEGIN NEW.{column} := 'changed'; RETURN NEW; END $$"
        )
        conn.execute(
            "CREATE TRIGGER change_tip BEFORE UPDATE ON blind_fate_store_tip "
            "FOR EACH ROW EXECUTE FUNCTION replace_tip()"
        )
        with pytest.raises(StorageError, match="unexpected_journal_changes"):
            store.commit(1, b"second", b"two")
        assert store.checkpoint() == (1, b"one")
        assert tuple(store.rows(0, 1)) == (b"first",)


@pytest.mark.parametrize("operation", ["checkpoint", "history", "commit"])
def test_open_writer_cannot_follow_a_renamed_stream(pg_dsn: str, operation: str) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, IDENTITY)) as store,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        store.commit(0, b"first", b"one")
        db.execute("UPDATE blind_fate_store_tip SET stream='renamed'")
        with pytest.raises(FormatError):
            if operation == "checkpoint":
                store.checkpoint()
            elif operation == "history":
                tuple(store.rows(0, 1))
            else:
                store.commit(1, b"second", b"two")
        assert db.execute("SELECT stream, n FROM blind_fate_store_tip").fetchall() == [("renamed", 1)]


def test_observed_head_cannot_change_at_the_same_offset(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with (
        closing(factory(PATH, IDENTITY)) as first,
        closing(factory(Path("other"), IDENTITY)) as other,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        first.commit(0, b"same", b"first")
        other.commit(0, b"same", b"other")
        # The replacement snapshot has a valid seal but isn't the one pinned by first.
        db.execute(
            "UPDATE blind_fate_store_tip t SET snapshot=p.snapshot, seal=p.seal "
            "FROM blind_fate_store_tip p WHERE t.stream=%s AND p.stream='other'",
            (PATH.as_posix(),),
        )
        with pytest.raises(FormatError, match="inconsistent_tip"):
            first.checkpoint()
        with pytest.raises(FormatError, match="verified_history_changed"):
            first.commit(1, b"extra", b"bad")


def test_read_errors_are_not_misreported_as_a_shorter_history(pg_dsn: str) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, IDENTITY)) as store,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        store.commit(0, b"first", b"one")
        db.execute("ALTER TABLE blind_fate_store_log RENAME TO unavailable")
        with pytest.raises(StorageError, match="journal_read"):
            store.checkpoint()
        with pytest.raises(StorageError, match="journal_read"):
            tuple(store.rows(0, 1))
        db.execute("ALTER TABLE unavailable RENAME TO blind_fate_store_log")
        assert store.checkpoint() == (1, b"one")
        assert tuple(store.rows(0, 1)) == (b"first",)


def test_path_names_stream_and_identity_cannot_be_rebound(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, IDENTITY)) as first, closing(factory(Path("other"), IDENTITY)) as other:
        first.commit(0, b"first", b"first-tip")
        assert other.checkpoint() == (0, None)
        other.commit(0, b"other", b"other-tip")
        assert tuple(first.rows(0, 1)) == (b"first",)
        assert tuple(other.rows(0, 1)) == (b"other",)
        with pytest.raises(FormatError, match="config_mismatch"), closing(factory(PATH, b"new")):
            pytest.fail("the old name must not silently start an unrelated history")


def test_large_identity_is_not_a_database_index_key(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    # A valid Source can exceed PostgreSQL's B-tree entry limit once encoded as ASCII JSON.
    identity = bytes(range(256)) * 32
    with closing(factory(Path("测试") / "meter", identity)) as store:
        store.commit(0, b"one", b"tip")
    with closing(factory(Path("测试/meter"), identity)) as reopened:
        assert reopened.checkpoint() == (1, b"tip")


def test_rows_are_bounded_by_the_original_tip_and_detect_gaps(
    pg_dsn: str, damage_log: Callable[[int, bytes | None], None]
) -> None:
    factory = store_factory(pg_dsn)
    bodies = tuple(f"row-{index}".encode() for index in range(600))
    with closing(factory(PATH, IDENTITY)) as store, closing(factory(PATH, IDENTITY)) as other:
        store.commit_many(0, bodies, b"snapshot")
        rows = store.rows(0, 600)
        assert isinstance(rows, Generator)
        with closing(rows):
            assert next(rows) == bodies[0]
            other.commit(600, b"extra", b"new-tip")
            assert tuple(rows) == bodies[1:]
        assert tuple(store.rows(600, 601)) == (b"extra",)
        assert tuple(store.rows(0, 0)) == ()
        with pytest.raises(FormatError, match="truncated_journal"):
            tuple(store.rows(600, 602))
        damage_log(257, None)
        with pytest.raises(FormatError, match="journal_gap"):
            tuple(store.rows(0, 600))
        with pytest.raises(FormatError, match="inconsistent_tip"):
            store.checkpoint()


def test_concurrent_first_open_serializes_only_schema_setup(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)

    def open_and_close(_: int) -> bool:
        with closing(factory(PATH, IDENTITY)) as store:
            return store.checkpoint() == (0, None)

    with ThreadPoolExecutor(max_workers=8) as pool:
        assert all(pool.map(open_and_close, range(8)))


def test_runtime_recovers_after_writer_conflict(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with (
        Runtime(PLUGIN, PATH, store_factory=factory) as first,
        Runtime(PLUGIN, PATH, store_factory=factory) as stale,
    ):
        accepted = first.accept(Sample(SOURCE, 1, 1, b"2"))
        assert accepted.state == 2
        with pytest.raises(StaleWriterError, match="commit_conflict"):
            stale.accept(Sample(SOURCE, 1, 1, b"7"))
        assert stale.stats().closed
        assert stale.snapshot().offset == 0
    with Runtime(PLUGIN, PATH, store_factory=factory) as recovered:
        assert recovered.stats().startup_replay_rows == 1
        assert recovered.history() == (accepted,)
        next_row = recovered.accept(Sample(SOURCE, 2, 2, b"3"))
        assert next_row.state == 5
        assert tuple(row.entry.offset for row in recovered.history()) == (1, 2)
    with pytest.raises(FormatError, match="config_mismatch"):
        Runtime(
            PLUGIN, PATH, store_factory=factory, limits=Limits(values=ValueLimits(max_depth=32))
        ).close()


def test_runtime_bytes_equal_sqlite_and_replay_rejects_corruption(
    pg_dsn: str, tmp_path: Path, damage_log: Callable[[int, bytes | None], None]
) -> None:
    items = (Sample(SOURCE, 1, 1, b"2"), Gap(), Sample(SOURCE, 3, 2, b"7"))
    factory = store_factory(pg_dsn)
    codec = Codec(())
    with Runtime(PLUGIN, tmp_path / "reference.db") as reference:
        expected = reference.accept_many(items)
        snapshot = reference.snapshot()
    with Runtime(PLUGIN, PATH, store_factory=factory) as writer:
        assert writer.accept_many(items) == expected
        assert writer.snapshot() == snapshot
    with closing(factory(PATH, codec.encode(PLUGIN.config))) as store:
        assert tuple(store.rows(0, len(items))) == tuple(map(codec.encode, expected))
        assert store.checkpoint() == (len(items), codec.encode(snapshot))
    damage_log(2, b"not-json")
    with pytest.raises(FormatError):
        Runtime(PLUGIN, PATH, store_factory=factory).close()


def test_unsupported_or_partial_schema_is_never_migrated(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE blind_fate_store_meta (id SMALLINT PRIMARY KEY, format INTEGER)")
        conn.execute("INSERT INTO blind_fate_store_meta VALUES (1,1)")
        with pytest.raises(FormatError, match="unsupported_journal"), closing(factory(PATH, IDENTITY)):
            pytest.fail("prototype layout must not be reused")
        assert conn.execute("SELECT * FROM blind_fate_store_meta").fetchall() == [(1, 1)]
        assert conn.execute("SELECT to_regclass('blind_fate_store_tip')").fetchone() == (None,)


def test_reject_async_durability(pg_dsn: str) -> None:
    options = psycopg.conninfo.conninfo_to_dict(pg_dsn)["options"]
    asynchronous = make_conninfo(pg_dsn, options=f"{options} -c synchronous_commit=off")
    with (
        pytest.raises(StorageError, match="durability_unavailable"),
        closing(store_factory(asynchronous)(PATH, IDENTITY)),
    ):
        pytest.fail("the server can acknowledge transactions before durability")
