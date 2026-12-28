"""Request-level reconciliation on the same database that owns the committed offsets."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Event
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import psycopg
import pytest
from blind_fate import (
    BusyError,
    Change,
    ClosedError,
    Decoded,
    Gap,
    InvalidError,
    Observation,
    Result,
    Sample,
    SessionConfig,
    Source,
)
from blind_fate.runtime import (
    Codec,
    DeadlineError,
    FormatError,
    Plugin,
    Runtime,
    StaleWriterError,
    StorageError,
    WorkerLostError,
)

from blind_fate_store_postgresql import Client, store_factory
from blind_fate_store_postgresql._requests import Request, RequestStore, identify

SOURCE = Source("app", "test", 1, "counter", "synthetic")
PATH = Path("counter")
FIRST = Sample(SOURCE, 1, 1, b"7")


def decode(sample: Sample) -> Decoded[int]:
    return Decoded(int(sample.content))


class Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        if current.value == -1:
            raise RuntimeError("rule fault")
        if current.value == 51 and state == 0:
            raise RuntimeError("requires previously committed state")
        return Change(state + current.value, (current.value,))


PLUGIN = Plugin(SessionConfig(SOURCE, "v1"), decode, Counter())


def test_retry_returns_the_original_bytes_even_after_newer_commits(pg_dsn: str) -> None:
    batch_id, later_id = uuid4(), uuid4()
    items = (FIRST, Gap("offline"), replace(FIRST, sequence=2, content=b"bad"), FIRST)
    later = replace(FIRST, sequence=3, sampled_ms=5)
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        expected = client.accept_many(items, request_id=batch_id)
        assert [row.status for row in expected] == ["accepted", "gap", "failed", "rejected"]
        assert expected[2].entry.fault == "decoder_failed"
        assert expected[3].notes == ("old_sequence",)
        last = client.accept(later, request_id=later_id)
        assert last.state == 14
        assert client.accept_many((later,), request_id=later_id) == (last,)
        assert client.accept_many(items, request_id=batch_id) == expected
    with pytest.raises(ClosedError):
        client.accept(later, request_id=later_id)
    client.close()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as reopened:
        actual = reopened.accept_many(items, request_id=batch_id)
        codec = Codec(())
        assert tuple(map(codec.encode, actual)) == tuple(map(codec.encode, expected))
    with Runtime(PLUGIN, PATH, store_factory=store_factory(pg_dsn)) as restored:
        assert restored.history() == (*expected, last)
        assert restored.snapshot().offset == 5
    with psycopg.connect(pg_dsn) as db:
        assert db.execute("SELECT count(*) FROM blind_fate_store_request").fetchone() == (2,)


def test_lookup_cannot_return_another_streams_receipt_after_rename(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        client.accept(FIRST, request_id=key)
        db.execute("UPDATE blind_fate_store_tip SET stream='other'")
        with pytest.raises(FormatError, match="inconsistent_tip"):
            client.accept(FIRST, request_id=key)
        with pytest.raises(ClosedError):
            client.accept(Gap(), request_id=uuid4())
        assert db.execute("SELECT stream, n FROM blind_fate_store_tip").fetchall() == [("other", 1)]


def test_same_id_different_input_is_not_a_retry(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        original = client.accept(FIRST, request_id=key)
        for other in (
            replace(FIRST, content=b"07"),  # same decoded value, different raw bytes
            replace(FIRST, sampled_ms=2),
            replace(FIRST, sequence=2),
            replace(FIRST, source=replace(SOURCE, name="other")),
            Gap(),
        ):
            with pytest.raises(ValueError, match="request_id"):
                client.accept(other, request_id=key)
        with pytest.raises(ValueError, match="request_id"):
            client.accept_many((FIRST, Gap()), request_id=key)
        assert client.accept(FIRST, request_id=key) == original
        another = client.accept(Gap(), request_id=uuid4())
        assert another.entry.offset == 2
    with Client(PLUGIN, Path("other"), dsn=pg_dsn) as independent:
        assert independent.accept(replace(FIRST, content=b"9"), request_id=key).state == 9


def test_request_fingerprint_distinguishes_boundaries_and_order(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        batch = (replace(FIRST, content=b"1"), replace(FIRST, sequence=2, content=b"23"), Gap("end"))
        client.accept_many(batch, request_id=key)
        for other in (
            (replace(batch[0], content=b"12"), replace(batch[1], content=b"3"), batch[2]),
            (batch[1], batch[0], batch[2]),
            (batch[0], batch[1], Gap("lost")),
        ):
            with pytest.raises(ValueError, match="request_id"):
                client.accept_many(other, request_id=key)


def test_stale_client_reopens_and_respects_the_original_sequence(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as first, Client(PLUGIN, PATH, dsn=pg_dsn) as second:
        initial = first.accept(FIRST, request_id=key)
        old = second.accept(FIRST, request_id=uuid4())
        assert (old.entry.offset, old.status, old.notes) == (2, "rejected", ("old_sequence",))
        assert second.accept(FIRST, request_id=key) == initial
        assert first.accept(replace(FIRST, sequence=2), request_id=uuid4()).state == 14
    with Runtime(PLUGIN, PATH, store_factory=store_factory(pg_dsn)) as restored:
        assert restored.snapshot().offset == 3


def test_invalid_or_failed_request_does_not_reserve_id(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        with pytest.raises(ValueError, match="request_id"):
            client.accept(FIRST, request_id=UUID(int=0))
        with pytest.raises(InvalidError, match="invalid_batch"):
            client.accept_many((), request_id=key)
        with pytest.raises(WorkerLostError, match="rule_failure_uncommitted"):
            client.accept_many((FIRST, replace(FIRST, sequence=2, content=b"-1")), request_id=key)
        assert client.accept(FIRST, request_id=key).entry.offset == 1


def test_invalid_client_and_transport_inputs_never_reach_lookup(pg_dsn: str) -> None:
    invalid: Any = object()
    with pytest.raises(InvalidError, match="invalid_runtime"):
        Client(invalid, PATH, dsn=pg_dsn).close()
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        with patch.object(client._store, "lookup") as lookup:
            with pytest.raises(ValueError, match="request_id"):
                client.accept(FIRST, request_id=invalid)
            for batch in (invalid, (Gap(),) * 33):
                with pytest.raises(InvalidError, match="invalid_batch"):
                    client.accept_many(batch, request_id=key)
            for item in (invalid, replace(FIRST, source=invalid)):
                with pytest.raises(InvalidError, match="invalid_input"):
                    client.accept(item, request_id=key)
            with pytest.raises(InvalidError, match="invalid_transport_payload"):
                client.accept(replace(FIRST, content=invalid), request_id=key)
            for item in (replace(FIRST, sequence=True), replace(FIRST, sampled_ms=False)):
                with pytest.raises(InvalidError, match="invalid_transport_stamp"):
                    client.accept(item, request_id=key)
            lookup.assert_not_called()
        missing = replace(FIRST, sequence=None, sampled_ms=None)
        items = (replace(FIRST, content=b""), missing) + (Gap(),) * 30
        rows = client.accept_many(items, request_id=key)
        assert rows[0].entry.fault == "invalid_payload"
        assert rows[1].notes == ("sequence_required",)
        assert rows[-1].entry.offset == 32
        assert client.accept_many(items, request_id=key) == rows


def test_request_payload_limit_is_inclusive_for_one_item_and_the_whole_batch() -> None:
    codec, key = Codec(()), uuid4()
    limit = 64 * 1024 * 1024
    half = replace(FIRST, content=bytes(limit // 2))
    assert identify(codec, key, (half, half)).key == key
    with pytest.raises(InvalidError, match="batch_input_too_large"):
        identify(codec, key, (half, half, FIRST))
    assert identify(codec, key, (replace(FIRST, content=bytes(limit)),)).key == key
    with pytest.raises(InvalidError, match="invalid_transport_payload"):
        identify(codec, key, (replace(FIRST, content=bytes(limit + 1)),))


def test_finished_request_cannot_be_reused_by_a_commit_without_pending_input(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        first = client.accept(FIRST, request_id=key)
        writer = client._runtime
        assert writer is not None
        # A direct Runtime commit has no request selected and must leave the tip alone.
        with pytest.raises(StorageError, match="invalid_batch"):
            writer.accept(Gap())
        assert writer.stats().closed
        assert client.accept(FIRST, request_id=key) == first
        assert client.accept(Gap(), request_id=uuid4()).entry.offset == 2


def test_rule_failure_survives_exit_and_close_can_be_retried(pg_dsn: str) -> None:
    with closing(Client(PLUGIN, PATH, dsn=pg_dsn)) as client:
        writer = client._runtime
        assert writer is not None
        with (
            pytest.raises(WorkerLostError) as caught,
            patch.object(Runtime, "close", side_effect=WorkerLostError("worker_exit_failed")),
            client,
        ):
            first = client.accept(FIRST, request_id=uuid4())
            client.accept(replace(FIRST, sequence=2, content=b"-1"), request_id=uuid4())
        assert str(caught.value) == "rule_failure_uncommitted"
        assert caught.value.__notes__ == ["Resource cleanup failed (WorkerLostError). Retry close()."]
        assert writer.stats().worker_replacements == 1
        assert writer.stats().worker_pid != 0
        with pytest.raises(ClosedError, match="runtime_closed"):
            client.accept(Gap(), request_id=uuid4())
        client.close()
        assert writer.stats().worker_pid == 0
    with Runtime(PLUGIN, PATH, store_factory=store_factory(pg_dsn)) as restored:
        assert restored.history() == (first,)


def test_exit_preserves_exception_identity_cause_and_existing_notes(pg_dsn: str) -> None:
    failure = SystemExit(2)
    failure.add_note("original note")
    cause = ValueError("original cause")
    with (
        closing(Client(PLUGIN, PATH, dsn=pg_dsn)) as client,
        pytest.raises(SystemExit) as caught,
        patch.object(Runtime, "close", side_effect=SystemExit("private detail")),
        client,
    ):
        raise failure from cause
    assert caught.value is failure
    assert failure.__cause__ is cause
    assert failure.__context__ is None
    assert failure.__suppress_context__
    assert failure.__notes__ == ["original note", "Resource cleanup failed (SystemExit). Retry close()."]


def test_exit_after_success_propagates_close_error_and_keeps_commit(pg_dsn: str) -> None:
    key = uuid4()
    cleanup = OSError("close failed")
    with closing(Client(PLUGIN, PATH, dsn=pg_dsn)) as client:
        with pytest.raises(OSError) as caught, patch.object(Runtime, "close", side_effect=cleanup), client:
            saved = client.accept(FIRST, request_id=key)
        assert caught.value is cleanup
        assert client._store.pending is None
        with pytest.raises(ClosedError), client:
            pytest.fail("a failed close must not reopen the client")
        client.close()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as reopened:
        assert reopened.accept(FIRST, request_id=key) == saved
        assert reopened.accept(Gap(), request_id=uuid4()).entry.offset == 2


@pytest.mark.parametrize(
    ("error_type", "code"),
    [
        (StorageError, "commit_unconfirmed"),
        (StaleWriterError, "commit_conflict"),
        (FormatError, "wrong_tip"),
    ],
)
def test_commit_error_survives_repeated_cleanup_failures(
    pg_dsn: str, error_type: type[StorageError | FormatError], code: str
) -> None:
    failure = error_type(code)
    key = uuid4()
    with closing(Client(PLUGIN, PATH, dsn=pg_dsn)) as client:
        store = client._store
        with (
            pytest.raises(error_type) as caught,
            patch.object(store, "commit_many", side_effect=failure) as commit,
            patch.object(store, "close", side_effect=OSError("private detail")) as close,
            client,
        ):
            client.accept_many((FIRST, Gap()), request_id=key)
        assert caught.value is failure
        assert failure.__context__ is None
        assert failure.__cause__ is None
        assert not failure.__suppress_context__
        # Runtime stops on commit failure, then Client disconnects and exits.
        assert close.call_count == 3
        assert failure.__notes__ == ["Resource cleanup failed (OSError). Retry close()."] * 3
        commit.assert_called_once()
        assert store.pending is None
        with pytest.raises(ClosedError):
            client.accept(FIRST, request_id=key)
        with patch.object(store, "close", wraps=store.close) as retry:
            client.close()
            client.close()
            retry.assert_called_once()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as reopened:
        assert reopened.accept(FIRST, request_id=key).entry.offset == 1


def test_request_insert_failure_rolls_back_history_and_checkpoint(pg_dsn: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute("ALTER TABLE blind_fate_store_request ADD CONSTRAINT fail_write CHECK (false)")
        with pytest.raises(StorageError, match="commit_unconfirmed"):
            client.accept(FIRST, request_id=key)
        assert db.execute("SELECT n, snapshot FROM blind_fate_store_tip").fetchall() == [(0, None)]
        assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (0,)
        db.execute("ALTER TABLE blind_fate_store_request DROP CONSTRAINT fail_write")
        assert client.accept(FIRST, request_id=key).entry.offset == 1


def test_receipt_cannot_be_lost_separately_from_its_committed_batch(pg_dsn: str) -> None:
    key = uuid4()
    items = (FIRST, Gap("rest"), replace(FIRST, sequence=2))
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        expected = client.accept_many(items, request_id=key)
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            db.execute("DELETE FROM blind_fate_store_request WHERE request_id=%s", (key,))
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            db.execute("UPDATE blind_fate_store_request SET request_id=%s", (uuid4(),))
        assert client.accept_many(items, request_id=key) == expected
        assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (3,)
    with Client(PLUGIN, PATH, dsn=pg_dsn) as reopened:
        assert reopened.accept_many(items, request_id=key) == expected


@pytest.mark.parametrize(
    "action",
    [
        "RETURN NULL;",
        "NEW.checksum := decode(repeat('00',32),'hex'); RETURN NEW;",
        "NEW.fingerprint := decode(repeat('00',32),'hex'); RETURN NEW;",
    ],
)
def test_suppressed_receipt_cannot_advance_either_log_or_tip(pg_dsn: str, action: str) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute(
            "CREATE FUNCTION skip_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN " + action + " END $$"
        )
        db.execute(
            "CREATE TRIGGER no_receipt BEFORE INSERT ON blind_fate_store_request "
            "FOR EACH ROW EXECUTE FUNCTION skip_receipt()"
        )
        with pytest.raises(StorageError, match="unexpected_journal_changes|commit_unconfirmed"):
            client.accept(FIRST, request_id=key)
        assert db.execute("SELECT n, snapshot FROM blind_fate_store_tip").fetchall() == [(0, None)]
        assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM blind_fate_store_request").fetchone() == (0,)
        db.execute("DROP TRIGGER no_receipt ON blind_fate_store_request")
        assert client.accept(FIRST, request_id=key).entry.offset == 1


def test_lost_acknowledgement_after_real_database_commit(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = uuid4()
    transaction = psycopg.Connection.transaction
    dropped = False

    @contextmanager
    def lose_one_reply(connection: psycopg.Connection) -> Iterator[None]:
        nonlocal dropped
        with transaction(connection):
            yield
        if not dropped:
            dropped = True
            connection.close()
            raise psycopg.OperationalError("simulated loss after successful COMMIT")

    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        monkeypatch.setattr(psycopg.Connection, "transaction", lose_one_reply)
        result = client.accept(FIRST, request_id=key)
        assert dropped
        assert result.entry.offset == 1
        assert client.accept(FIRST, request_id=key) == result
    with Runtime(PLUGIN, PATH, store_factory=store_factory(pg_dsn)) as restored:
        assert restored.history() == (result,)


def test_failed_reconnect_preserves_commit_error_until_explicit_retry(pg_dsn: str) -> None:
    key = uuid4()
    failure = StorageError("commit_unconfirmed")
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        with (
            patch.object(RequestStore, "commit_many", side_effect=failure) as commit,
            patch.object(psycopg, "connect", side_effect=psycopg.OperationalError("offline")) as connect,
            pytest.raises(StorageError) as caught,
        ):
            client.accept(FIRST, request_id=key)
        assert caught.value is failure
        assert isinstance(failure.__cause__, StorageError)
        assert str(failure.__cause__) == "journal_open"
        commit.assert_called_once()
        connect.assert_called_once()
        assert client.accept(FIRST, request_id=key).entry.offset == 1


def test_lost_ack_then_worker_start_failure_preserves_uncertain_commit(pg_dsn: str) -> None:
    key = uuid4()
    failure = StorageError("commit_unconfirmed")
    boot_error = WorkerLostError("spawn_failed")
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        commit = client._store.commit_many

        def lose_reply(previous: int, results: tuple[bytes, ...], checkpoint: bytes) -> None:
            commit(previous, results, checkpoint)
            raise failure

        with (
            patch.object(client._store, "commit_many", side_effect=lose_reply) as write,
            patch.object(Runtime, "__init__", side_effect=boot_error) as boot,
            pytest.raises(StorageError) as caught,
        ):
            client.accept(FIRST, request_id=key)
        assert caught.value is failure and failure.__cause__ is boot_error
        write.assert_called_once()
        boot.assert_called_once()
        recovered = client.accept(FIRST, request_id=key)
        assert (recovered.entry.offset, recovered.state) == (1, 7)
        assert client._runtime is not None and client._runtime.stats().committed == 0
        assert client._runtime.history() == (recovered,)


@pytest.mark.parametrize("lookup_error", [StaleWriterError("commit_conflict"), FormatError("wrong_page")])
def test_reconciliation_never_rewrites_or_masks_corruption_on_cleanup(
    pg_dsn: str, lookup_error: StaleWriterError | FormatError
) -> None:
    failure = StorageError("commit_unconfirmed")
    expected = lookup_error if isinstance(lookup_error, FormatError) else failure
    with closing(Client(PLUGIN, PATH, dsn=pg_dsn)) as client:
        original = client._store
        # Close the first store normally. Only the fresh connection fails to close.
        with (
            patch.object(original, "close", wraps=original.close),
            patch.object(RequestStore, "close", side_effect=OSError("private detail")),
            patch.object(RequestStore, "lookup", autospec=True, side_effect=[None, lookup_error]) as lookup,
            patch.object(RequestStore, "commit_many", side_effect=failure) as commit,
            pytest.raises(type(expected)) as caught,
        ):
            client.accept(FIRST, request_id=uuid4())
        assert caught.value is expected
        assert expected.__notes__ == ["Resource cleanup failed (OSError). Retry close()."]
        if expected is failure:
            assert failure.__cause__ is lookup_error
        commit.assert_called_once()
        assert lookup.call_count == 2
        assert lookup.call_args_list[0].args[0] is original
        assert lookup.call_args_list[1].args[0] is not original
        assert lookup.call_args_list[0].args[1:] == lookup.call_args_list[1].args[1:]
        with pytest.raises(ClosedError):
            client.accept(Gap(), request_id=uuid4())


def test_stale_client_checks_tip_before_running_a_state_dependent_rule(pg_dsn: str) -> None:
    with Client(PLUGIN, PATH, dsn=pg_dsn) as first, Client(PLUGIN, PATH, dsn=pg_dsn) as second:
        assert first.accept(FIRST, request_id=uuid4()).state == 7
        item = replace(FIRST, sequence=2, content=b"51")
        result = second.accept(item, request_id=uuid4())
        assert (result.entry.offset, result.state) == (2, 58)


@pytest.mark.parametrize("same_request", [True, False])
def test_peer_advances_after_lookup_before_state_dependent_rule(pg_dsn: str, same_request: bool) -> None:
    key = uuid4()
    item = (
        replace(FIRST, sequence=2, sampled_ms=2, content=b"51")
        if same_request
        else replace(FIRST, content=b"-1")
    )
    batch = (item, Gap("batch"))
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, Client(PLUGIN, PATH, dsn=pg_dsn) as peer:
        writer = client._runtime
        assert writer is not None
        submit = writer.accept_many

        def advance_peer(items: tuple[Sample | Gap, ...]) -> tuple[Result[int, int, int], ...]:
            assert writer.snapshot().offset == 0
            assert peer.accept(FIRST, request_id=uuid4()).state == 7
            if same_request:
                assert peer.accept_many(batch, request_id=key)[0].state == 58
            return submit(items)  # Both inputs fail in the obsolete state.

        with patch.object(writer, "accept_many", side_effect=advance_peer) as run:
            rows = client.accept_many(batch, request_id=key)
        run.assert_called_once_with(batch)
        assert writer.stats().closed and writer.stats().worker_replacements == 1
        assert [row.entry.offset for row in rows] == [2, 3]
        if same_request:
            assert rows[0].state == 58 and rows[0].status == "accepted"
        else:
            assert (rows[0].status, rows[0].notes) == ("rejected", ("old_sequence",))
        assert client._runtime is not None and client._runtime.stats().committed == (
            0 if same_request else 2
        )
        assert peer.accept_many(batch, request_id=key) == rows
        assert client._runtime.history()[1:] == rows


@pytest.mark.parametrize("closed", [True, False])
def test_timeout_or_broken_runtime_is_not_retried_on_a_newer_tip(pg_dsn: str, closed: bool) -> None:
    failure = WorkerLostError("spawn_failed") if closed else DeadlineError("worker_timeout")
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, Client(PLUGIN, PATH, dsn=pg_dsn) as peer:
        writer = client._runtime
        assert writer is not None

        def fail(items: tuple[Sample | Gap, ...]) -> None:
            peer.accept(Gap(), request_id=uuid4())
            if closed:
                writer.close()
            raise failure

        with (
            patch.object(writer, "accept_many", side_effect=fail),
            pytest.raises(WorkerLostError) as caught,
        ):
            client.accept(FIRST, request_id=uuid4())
        assert caught.value is failure and client._store.pending is None
        assert peer.accept(Gap(), request_id=uuid4()).entry.offset == 2


def test_last_cas_miss_returns_peers_receipt_without_a_fourth_write(pg_dsn: str) -> None:
    key = uuid4()
    bases: list[int] = []
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, Client(PLUGIN, PATH, dsn=pg_dsn) as peer:
        write = client._write

        def race(
            writer: Runtime[int, int, int], request: Request, items: tuple[Sample | Gap, ...]
        ) -> tuple[Result[int, int, int], ...]:
            bases.append(writer.snapshot().offset)
            assert request.key == key and items == (FIRST,)
            if len(bases) < 3:
                peer.accept(Gap("move"), request_id=uuid4())
            else:
                peer.accept(FIRST, request_id=key)
            return write(writer, request, items)

        with patch.object(client, "_write", side_effect=race):
            recovered = client.accept(FIRST, request_id=key)
        assert bases == [0, 1, 2]
        assert recovered.entry.offset == 3 and peer.accept(FIRST, request_id=key) == recovered
        assert client._runtime is not None and client._runtime.stats().committed == 0
        assert peer._runtime is not None and client._runtime.history() == peer._runtime.history()


def test_last_lookup_conflict_reopens_before_receipt_reconciliation(pg_dsn: str) -> None:
    key = uuid4()
    lookups = 0
    writes = 0
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, Client(PLUGIN, PATH, dsn=pg_dsn) as peer:
        lookup = client._lookup
        write = client._write

        def race_lookup(
            writer: Runtime[int, int, int], request: Request, size: int
        ) -> tuple[Result[int, int, int], ...] | None:
            nonlocal lookups
            lookups += 1
            if lookups == 2:
                peer.accept(Gap("move"), request_id=uuid4())
            elif lookups == 3:
                peer.accept(FIRST, request_id=key)
            return lookup(writer, request, size)

        def race_write(
            writer: Runtime[int, int, int], request: Request, items: tuple[Sample | Gap, ...]
        ) -> tuple[Result[int, int, int], ...]:
            nonlocal writes
            writes += 1
            assert writes == 1
            peer.accept(Gap("move"), request_id=uuid4())
            return write(writer, request, items)

        with (
            patch.object(client, "_lookup", side_effect=race_lookup),
            patch.object(client, "_write", side_effect=race_write),
        ):
            recovered = client.accept(FIRST, request_id=key)
        assert recovered.entry.offset == 3
        assert writes == 1 and lookups == 4
        assert client._runtime is not None and client._runtime.stats().committed == 0
        assert peer.accept(FIRST, request_id=key) == recovered


def test_conflict_budget_is_bounded_and_last_attempt_never_advances(pg_dsn: str) -> None:
    # An update suppressed by the database looks exactly like a lost CAS.
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        db.execute("CREATE SEQUENCE attempts")
        db.execute(
            "CREATE FUNCTION skip_write() RETURNS TRIGGER LANGUAGE plpgsql AS $$ "
            "BEGIN PERFORM nextval('attempts'); RETURN NULL; END $$"
        )
        db.execute(
            "CREATE TRIGGER no_write BEFORE UPDATE ON blind_fate_store_tip "
            "FOR EACH ROW EXECUTE FUNCTION skip_write()"
        )
        with pytest.raises(StaleWriterError, match="commit_conflict"):
            client.accept(FIRST, request_id=key)
        assert db.execute("SELECT last_value FROM attempts").fetchone() == (3,)
        assert db.execute("SELECT n FROM blind_fate_store_tip").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM blind_fate_store_request").fetchone() == (0,)
        db.execute("DROP TRIGGER no_write ON blind_fate_store_tip")
        assert client.accept(FIRST, request_id=key).entry.offset == 1


@pytest.mark.parametrize(
    ("damage", "code"),
    [
        ("UPDATE blind_fate_store_tip SET n=1", "inconsistent_tip"),
        ("UPDATE blind_fate_store_request SET last_n=first_n", "invalid_position"),
    ],
)
def test_invalid_positions_stop_the_client_before_another_write(
    pg_dsn: str, damage: str, code: str
) -> None:
    key = uuid4()
    batch = (FIRST, Gap())
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        client.accept_many(batch, request_id=key)
        assert db.execute(damage).rowcount == 1
        with pytest.raises(FormatError, match=code):
            client.accept_many(batch, request_id=key)
        with pytest.raises(ClosedError):
            client.accept(Gap(), request_id=uuid4())
        assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (2,)


@pytest.mark.parametrize("disconnect", [False, True])
def test_corrupt_receipt_fails_closed_without_resubmission(pg_dsn: str, disconnect: bool) -> None:
    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, psycopg.connect(pg_dsn, autocommit=True) as db:
        client.accept(FIRST, request_id=key)
        db.execute("UPDATE blind_fate_store_request SET checksum = %s", (bytes(32),))
        if disconnect:
            client._store.close()  # Force a fresh lookup after journal_read.
        with pytest.raises(FormatError, match="wrong_page"):
            client.accept(FIRST, request_id=key)
        with pytest.raises(ClosedError):
            client.accept(Gap(), request_id=uuid4())
        assert db.execute("SELECT n FROM blind_fate_store_tip").fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (1,)


def test_lost_connection_before_commit_never_causes_a_blind_retry(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    transaction = psycopg.Connection.transaction
    dropped = False

    @contextmanager
    def close_before_commit(connection: psycopg.Connection) -> Iterator[None]:
        nonlocal dropped
        with transaction(connection):
            yield
            if not dropped:
                dropped = True
                connection.close()
                raise psycopg.OperationalError("connection closed before commit")

    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        monkeypatch.setattr(psycopg.Connection, "transaction", close_before_commit)
        with pytest.raises(StorageError, match="commit_unconfirmed"):
            client.accept(FIRST, request_id=key)
        with psycopg.connect(pg_dsn) as db:
            assert db.execute("SELECT n, snapshot FROM blind_fate_store_tip").fetchone() == (0, None)
            assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM blind_fate_store_request").fetchone() == (0,)
        assert client.accept(FIRST, request_id=key).entry.offset == 1


def test_busy_client_refuses_both_submit_and_close(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    submit = Runtime.accept_many
    entered, proceed = Event(), Event()

    def hold(writer: Any, items: Any) -> Any:
        entered.set()
        assert proceed.wait(10)
        return submit(writer, items)

    key = uuid4()
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client, ThreadPoolExecutor(1) as pool:
        monkeypatch.setattr(Runtime, "accept_many", hold)
        future = pool.submit(client.accept, FIRST, request_id=key)
        try:
            assert entered.wait(10)
            with pytest.raises(BusyError, match="runtime_busy"):
                client.accept(FIRST, request_id=key)
            with pytest.raises(BusyError, match="runtime_busy"):
                client.close()
        finally:
            proceed.set()
        first = future.result(timeout=10)
        assert first.entry.offset == 1
        assert client.accept(FIRST, request_id=key) == first
    with pytest.raises(ClosedError), client:
        pytest.fail("closed client unexpectedly reopened")


def test_huge_invalid_stamps_still_get_distinct_replayable_receipts(pg_dsn: str) -> None:
    key = uuid4()
    # Runtime accepts integer transport, then records a domain rejection. The
    # request fingerprint must not depend on Python's int-to-decimal digit limit.
    item = replace(FIRST, sequence=1 << 20000)
    with Client(PLUGIN, PATH, dsn=pg_dsn) as client:
        expected = client.accept(item, request_id=key)
        assert (expected.status, expected.notes) == ("rejected", ("sequence_required",))
        assert client.accept(item, request_id=key) == expected
        with pytest.raises(ValueError, match="request_id"):
            client.accept(replace(item, sequence=1 << 20001), request_id=key)
        assert client.accept(FIRST, request_id=uuid4()).entry.offset == 2
