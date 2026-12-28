"""Only a matching version and a verified prefix can skip replay."""

from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import cast
from uuid import uuid4

import psycopg
import pytest
from blind_fate import Change, Decoded, Gap, Observation, Sample, SessionConfig, Source
from blind_fate.runtime import (
    Codec,
    FormatError,
    Plugin,
    Runtime,
    StaleWriterError,
    StorageError,
    VerifiedStore,
    VersionedRules,
)

from blind_fate_store_postgresql import Client, PostgreSQLStore, store_factory

PATH = Path("versioned")
SOURCE = Source("app", "versioned", 1, "counter", "synthetic")
CONFIG = SessionConfig(SOURCE, "v1")
type Damage = Callable[[int, bytes | None], None]


def decode(item: Sample) -> Decoded[int]:
    return Decoded(int(item.content))


class Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        return Change(state + current.value, (current.value,))


class VersionedCounter(Counter, VersionedRules):
    def __init__(self, revision: str):
        self.replay_revision = revision


def plugin(revision: str) -> Plugin[int, int, int]:
    return Plugin(CONFIG, decode, VersionedCounter(revision))


def sample(n: int) -> Sample:
    return Sample(SOURCE, n, n, str(n).encode())


def _flip_sequence(damage_log: Damage, original: bytes) -> None:
    # The next valid input still gives the same final snapshot. Only the
    # historical EventId has changed. A successful replay is not an audit.
    changed = original.replace(b'"sequence":1,', b'"sequence":0,', 1)
    assert sum((a ^ b).bit_count() for a, b in zip(original, changed, strict=True)) == 1
    damage_log(1, changed)


@pytest.mark.parametrize("new_revision", ["a", "b", "", None])
def test_changed_event_id_never_becomes_trusted_on_replay(
    pg_dsn: str, new_revision: str | None, damage_log: Damage
) -> None:
    factory = store_factory(pg_dsn)
    with Runtime(plugin("a"), PATH, store_factory=factory) as writer:
        original, _ = writer.accept_many((sample(1), sample(4)))
    _flip_sequence(damage_log, Codec(()).encode(original))
    rules = Plugin(CONFIG, decode, Counter()) if new_revision is None else plugin(new_revision)
    with pytest.raises(FormatError, match="verified_history_changed"):
        Runtime(rules, PATH, store_factory=factory).close()


def test_concurrent_append_cannot_hide_changed_event_id(pg_dsn: str, damage_log: Damage) -> None:
    with Runtime(plugin("a"), PATH, store_factory=store_factory(pg_dsn)) as peer:
        original, _ = peer.accept_many((sample(1), sample(4)))

        class RacingStore(PostgreSQLStore):
            def checkpoint(self) -> tuple[int, bytes | None]:
                frozen = super().checkpoint()
                assert frozen[0] == 2
                peer.accept(sample(5))
                _flip_sequence(damage_log, Codec(()).encode(original))
                return frozen

        def open_store(path: Path, identity: bytes) -> PostgreSQLStore:
            return RacingStore(path, identity, dsn=pg_dsn)

        with pytest.raises(FormatError, match="verified_history_changed"):
            Runtime(plugin("a"), PATH, store_factory=open_store).close()


def test_history_read_detects_changed_bytes_and_stops_the_live_writer(
    pg_dsn: str, damage_log: Damage
) -> None:
    with Runtime(plugin("a"), PATH, store_factory=store_factory(pg_dsn)) as writer:
        original, _ = writer.accept_many((sample(1), sample(4)))
        _flip_sequence(damage_log, Codec(()).encode(original))
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.history(limit=1)
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.accept(sample(5))
        assert writer.stats().closed and writer.snapshot().offset == 2
    with psycopg.connect(pg_dsn) as db:
        assert db.execute("SELECT n FROM blind_fate_store_tip").fetchall() == [(2,)]


@pytest.mark.parametrize("offset", [1, 63, 64, 65, 127, 128, 129])
def test_partial_history_read_is_anchored_to_the_pinned_tip(pg_dsn: str, offset: int) -> None:
    from blind_fate_store_postgresql._audit import Tip, extend

    factory = store_factory(pg_dsn)
    with Runtime(plugin("a"), PATH, store_factory=factory) as writer:
        for start in range(1, 131, 32):
            writer.accept_many(tuple(sample(n) for n in range(start, min(start + 32, 131))))
    with Runtime(plugin("a"), PATH, store_factory=factory) as reader:
        assert reader.stats().startup_mode == "verified_checkpoint"
        codec = Codec(())
        body = codec.encode(reader.history(after=offset - 1, limit=1)[0])
        sequence = f'"sequence":{offset},'.encode()
        changed = body.replace(sequence, b'"sequence":0,', 1)
        assert changed != body
        identity = cast(PostgreSQLStore, reader._store)._stream.identity
        with psycopg.connect(pg_dsn) as db:
            previous_row = (
                None
                if offset == 1
                else db.execute(
                    "SELECT digest FROM blind_fate_store_log WHERE n=%s", (offset - 1,)
                ).fetchone()
            )
            if offset > 1:
                assert previous_row is not None
            previous = Tip.empty(identity).digest if previous_row is None else previous_row[0]
            key_row = db.execute(
                "SELECT request_id FROM blind_fate_store_log WHERE n=%s", (offset,)
            ).fetchone()
            assert key_row is not None
            key = key_row[0]
            digest = extend(previous, changed, key)
            db.execute("ALTER TABLE blind_fate_store_log DISABLE TRIGGER blind_fate_store_immutable")
            result = db.execute(
                "UPDATE blind_fate_store_log SET body=%s,digest=%s WHERE n=%s", (changed, digest, offset)
            )
            assert result.rowcount == 1
            db.execute("ALTER TABLE blind_fate_store_log ENABLE TRIGGER blind_fate_store_immutable")
        with pytest.raises(FormatError, match="^verified_history_changed$"):
            reader.history(after=offset - 1, limit=1)


def test_full_history_page_checks_sparse_anchors_in_one_query(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from blind_fate_store_postgresql import _queries

    factory = store_factory(pg_dsn)
    with Runtime(plugin("a"), PATH, store_factory=factory) as writer:
        for start in range(1, 131, 32):
            writer.accept_many(tuple(sample(n) for n in range(start, min(start + 32, 131))))
    with Runtime(plugin("a"), PATH, store_factory=factory) as reader:
        original_page = _queries.page
        calls = 0

        def count_page_calls(
            db: psycopg.Connection,
            stream: _queries.Stream,
            after: int,
            through: int,
            *,
            anchor: int,
        ) -> list[_queries.Row]:
            nonlocal calls
            calls += 1
            return original_page(db, stream, after, through, anchor=anchor)

        monkeypatch.setattr(_queries, "page", count_page_calls)
        assert len(reader.history(limit=130)) == 130
        assert calls == 1


def test_only_matching_and_verified_revision_can_skip_rules(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    first, second = plugin("build.a"), plugin("build.b")
    with Runtime(first, PATH, store_factory=factory) as writer:
        assert writer.stats().startup_mode == "empty"
        batch = writer.accept_many((sample(1), Gap("pause"), sample(2)))
        tip = writer.snapshot()
    with Runtime(first, PATH, store_factory=factory) as same:
        assert (same.stats().startup_mode, same.stats().startup_replay_rows) == ("verified_checkpoint", 0)
        assert same.history() == batch and same.snapshot() == tip
        # Reading old history must not feed it into the digest twice.
        assert same.history(after=1) == batch[1:]
        assert same.accept(sample(3)).state == 6
    with Runtime(first, PATH, store_factory=factory) as same:
        assert same.stats().startup_replay_rows == 0
        assert same.snapshot().state == 6
    with Runtime(second, PATH, store_factory=factory) as changed:
        assert changed.stats().startup_mode == "full_replay"
        assert changed.stats().startup_replay_rows == 4
        assert changed.accept(sample(4)).state == 10
    with Runtime(second, PATH, store_factory=factory) as same:
        assert same.stats().startup_mode == "verified_checkpoint"
        assert same.snapshot().state == 10
    with Runtime(first, PATH, store_factory=factory) as old:
        assert old.stats().startup_replay_rows == 5
    with Runtime(plugin(""), PATH, store_factory=factory) as missing:
        assert missing.stats().startup_mode == "verified_fallback"
        assert missing.stats().startup_replay_rows == 5
    with Runtime(Plugin(CONFIG, decode, Counter()), PATH, store_factory=factory) as plain:
        assert plain.stats().startup_replay_rows == 5
        assert plain.accept(sample(5)).state == 15
    # A non-versioned writer clears eligibility for the versioned replay shortcut.
    with Runtime(second, PATH, store_factory=factory) as restored:
        assert restored.stats().startup_replay_rows == 6
        assert restored.snapshot().state == 15


def test_client_uses_the_same_verified_history_and_receipts(pg_dsn: str) -> None:
    identity = uuid4()
    rules = plugin("版本.1")
    items = tuple(map(sample, range(1, 33)))
    with Client(rules, PATH, dsn=pg_dsn) as a, Client(rules, PATH, dsn=pg_dsn) as b:
        committed = a.accept_many(items, request_id=identity)
        assert b.accept_many(items, request_id=identity) == committed
        assert b.accept(sample(33), request_id=uuid4()).state == sum(range(1, 34))
        assert a.accept(sample(34), request_id=uuid4()).state == sum(range(1, 35))
    with Runtime(rules, PATH, store_factory=store_factory(pg_dsn)) as final:
        assert final.stats().startup_mode == "verified_checkpoint"
        assert final.snapshot().offset == 34
        assert final.history(limit=32) == committed


@pytest.mark.parametrize("change", ["prefix", "snapshot", "seal"])
def test_damaged_bytes_fail_verification_even_at_the_same_offset(
    pg_dsn: str, change: str, damage_log: Damage
) -> None:
    factory = store_factory(pg_dsn)
    rules = plugin("a")
    with Runtime(rules, PATH, store_factory=factory) as writer:
        first, *_ = writer.accept_many((sample(1), sample(2), sample(3)))
    with psycopg.connect(pg_dsn) as db:
        if change == "prefix":
            damage_log(1, Codec(()).encode(first) + b" ")
        elif change == "snapshot":
            db.execute(
                "UPDATE blind_fate_store_tip SET snapshot = "
                "convert_to(replace(convert_from(snapshot, 'UTF8'), %s, %s), 'UTF8')",
                ('"state":6', '"state":7'),
            )
        else:
            db.execute("UPDATE blind_fate_store_tip SET seal = %s", (bytes(32),))
    with pytest.raises(FormatError, match="verified_history_changed"):
        Runtime(rules, PATH, store_factory=factory).close()


def test_rejected_transaction_never_advances_audit_cache(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, b"store")) as store, psycopg.connect(pg_dsn, autocommit=True) as db:
        assert isinstance(store, VerifiedStore)
        store.bind("a")
        assert store.load_checkpoint(0) == (0, None)
        store.confirm(0, None)
        store.commit(0, b"one", b"first")
        db.execute("ALTER TABLE blind_fate_store_log ADD CONSTRAINT bound CHECK (n=1)")
        with pytest.raises(StorageError, match="commit_unconfirmed"):
            store.commit(1, b"bad", b"bad")
        db.execute("ALTER TABLE blind_fate_store_log DROP CONSTRAINT bound")
        store.commit(1, b"two", b"second")
    with closing(factory(PATH, b"store")) as reopened:
        reopened.bind("a")
        assert reopened.load_checkpoint(2) == (2, b"second")
        reopened.confirm(2, b"second")
        assert tuple(reopened.rows(0, 2)) == (b"one", b"two")


def test_concurrent_append_does_not_replace_an_older_startup_snapshot(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    rules = plugin("a")
    with (
        Runtime(rules, PATH, store_factory=factory) as writer,
        closing(factory(PATH, Codec(()).encode(CONFIG))) as reader,
    ):
        writer.accept(sample(1))
        count, head = reader.checkpoint()
        writer.accept(sample(2))
        reader.bind("a")
        offset, base = reader.load_checkpoint(count)
        assert offset <= count
        if offset:
            assert (offset, base) == (count, head)
        else:
            assert base is None
            assert len(tuple(reader.rows(0, count))) == count
        reader.confirm(count, head)
        assert reader.checkpoint()[0] == 2


def test_rebased_direct_writer_does_not_trust_an_unscanned_peer_tip(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, b"store")) as peer, closing(factory(PATH, b"store")) as rebased:
        peer.commit(0, b"peer-row", b"peer-tip")
        assert rebased.checkpoint() == (1, b"peer-tip")
        rebased.commit(1, b"local-row", b"local-tip")
        assert rebased._head_offset == 0
        assert 1 not in rebased._anchors
        assert tuple(rebased.rows(0, 2)) == (b"peer-row", b"local-row")


def test_no_unverified_or_incomplete_prefix_can_be_confirmed(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, b"store")) as store:
        assert isinstance(store, VerifiedStore)
        store.commit_many(0, (b"a", b"b"), b"tip")
        assert store.load_checkpoint(2) == (0, None)
        for invalid in ("", "x" * 257, "\ud800"):
            with pytest.raises(FormatError, match="invalid_replay_revision"):
                store.bind(invalid)
        store.bind("a")
        assert store.load_checkpoint(2) == (0, None)
        assert tuple(store.rows(0, 1)) == (b"a",)
        with pytest.raises(FormatError, match="incomplete_audit"):
            store.confirm(2, b"tip")


@pytest.mark.parametrize("known", [0, 1])
def test_observing_a_newer_checkpoint_is_not_a_versioned_write_permit(pg_dsn: str, known: int) -> None:
    factory = store_factory(pg_dsn)
    with closing(factory(PATH, b"store")) as reader, closing(factory(PATH, b"store")) as peer:
        if known:
            reader.commit(0, b"base", b"v1")
        count, head = reader.checkpoint()
        reader.bind("verified")
        assert reader.load_checkpoint(count) == (0, None)
        assert len(tuple(reader.rows(0, count))) == known
        reader.confirm(count, head)
        peer.commit(known, b"other", b"v2")
        # Only checkpoint() sees the new position. No rules have checked the peer's result.
        assert reader.checkpoint() == (known + 1, b"v2")
        with pytest.raises(StaleWriterError, match="commit_conflict"):
            reader.commit(known + 1, b"not-verified", b"bad")
        assert peer.checkpoint() == (known + 1, b"v2")


@pytest.mark.parametrize("fault", ["gap", "lost_tail", "changed_tip", "missing_head"])
def test_detected_damage_blocks_commits_even_after_a_diagnostic_read(
    pg_dsn: str, damage_log: Damage, fault: str
) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, b"store")) as writer,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        writer.commit_many(0, (b"a", b"b", b"c"), b"end")
        if fault in {"gap", "lost_tail"}:
            damage_log(2 if fault == "gap" else 3, None)
            with pytest.raises(FormatError, match="journal_gap|truncated_journal"):
                tuple(writer.rows(0, 3))
        else:
            column = "snapshot" if fault == "changed_tip" else "identity"
            db.execute(f"UPDATE blind_fate_store_tip SET {column}=%s", (b"broken",))
            with pytest.raises(FormatError, match="verified_history_changed|inconsistent_tip"):
                writer.checkpoint()
            # Repairing externally cannot reauthorize a previously failed writer.
            original = b"end" if column == "snapshot" else b"store"
            db.execute(f"UPDATE blind_fate_store_tip SET {column}=%s", (original,))
            assert writer.checkpoint() == (3, b"end")
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.commit(3, b"more", b"must-not-write")
        assert db.execute("SELECT n FROM blind_fate_store_tip").fetchone() == (3,)


def test_wrong_first_offset_with_matching_count_and_tail_stops_writer(pg_dsn: str) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, b"store")) as writer,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        writer.commit_many(0, (b"a", b"b"), b"end")
        with db.transaction():
            schema = db.execute("SELECT current_schema()").fetchone()
            assert schema and schema[0].startswith("bf_test_")
            db.execute("ALTER TABLE blind_fate_store_log DROP CONSTRAINT blind_fate_store_log_n_check")
            db.execute("ALTER TABLE blind_fate_store_log DISABLE TRIGGER blind_fate_store_immutable")
            assert db.execute("UPDATE blind_fate_store_log SET n=0 WHERE n=1").rowcount == 1
            db.execute("ALTER TABLE blind_fate_store_log ENABLE TRIGGER blind_fate_store_immutable")
        with pytest.raises(FormatError, match="journal_gap"):
            writer.checkpoint()
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.commit(2, b"c", b"must-not-write")
        assert db.execute("SELECT n FROM blind_fate_store_log ORDER BY n").fetchall() == [(0,), (2,)]


def test_overreading_the_end_is_not_damage(pg_dsn: str) -> None:
    with closing(store_factory(pg_dsn)(PATH, b"store")) as writer:
        writer.commit(0, b"a", b"tip-1")
        with pytest.raises(FormatError, match="truncated_journal"):
            tuple(writer.rows(0, 2))
        writer.commit(1, b"b", b"tip-2")
        assert writer.checkpoint() == (2, b"tip-2")


@pytest.mark.parametrize("column", ["snapshot", "revision", "seal"])
def test_active_writer_cannot_erase_an_inconsistent_head(pg_dsn: str, column: str) -> None:
    with (
        closing(store_factory(pg_dsn)(PATH, b"store")) as writer,
        psycopg.connect(pg_dsn, autocommit=True) as db,
    ):
        writer.commit(0, b"one", b"snapshot")
        altered = bytes(32)
        db.execute(f"UPDATE blind_fate_store_tip SET {column}=%s", (altered,))
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.commit(1, b"two", b"not-allowed")
        assert db.execute(f"SELECT n, {column} FROM blind_fate_store_tip").fetchone() == (1, altered)
        assert db.execute("SELECT n FROM blind_fate_store_log").fetchall() == [(1,)]
        with pytest.raises(FormatError, match="verified_history_changed"):
            writer.commit(1, b"three", b"not-allowed")


def test_audit_cannot_skip_rows_or_commit_while_incomplete(pg_dsn: str) -> None:
    with closing(store_factory(pg_dsn)(PATH, b"store")) as writer:
        writer.commit_many(0, (b"a", b"b"), b"end")
        writer.bind("a")
        with pytest.raises(FormatError, match="incomplete_audit"):
            writer.commit(2, b"c", b"bad")
        with pytest.raises(FormatError, match="noncontiguous_audit"):
            tuple(writer.rows(1, 2))
        assert tuple(writer.rows(0, 1)) == (b"a",)
        assert tuple(writer.rows(1, 2)) == (b"b",)
        writer.confirm(2, b"end")
        writer.commit(2, b"c", b"ok")
        assert writer.checkpoint() == (3, b"ok")
        writer.commit(3, b"d", b"ok-2")
        assert writer.checkpoint() == (4, b"ok-2")
