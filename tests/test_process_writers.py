"""Compete through independent Runtime hosts and their spawned workers."""

from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from multiprocessing import get_context
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from blind_fate import Change, Decoded, Gap, Header, Observation, Sample, SessionConfig, Snapshot, Source
from blind_fate.runtime import Plugin, Runtime, StaleWriterError

from blind_fate_store_postgresql import Client, PostgreSQLStore, store_factory

_BATCHES = ((2, 3), (7, 11))
_TIMEOUT = 30


def _decode(sample: Sample) -> Decoded[int]:
    return Decoded(int(sample.content))


class _Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        return Change(state + current.value, (current.value,))


def _plugin(stream: str) -> Plugin[int, int, int]:
    source = Source("writers", "postgresql", 0, stream, "synthetic")
    return Plugin(SessionConfig(source, "counter.v1"), _decode, _Counter())


def _runtime(pg_dsn: str, stream: str) -> Runtime[int, int, int]:
    return Runtime(_plugin(stream), Path(stream), store_factory=store_factory(pg_dsn))


def _batch(tip: Snapshot[int, int], values: tuple[int, ...]) -> tuple[Sample, ...]:
    return tuple(
        Sample(tip.config.source, n, n, str(value).encode())
        for n, value in enumerate(values, tip.offset + 1)
    )


def _check(writer: Runtime[int, int, int], values: tuple[int, ...]) -> None:
    tip = writer.snapshot()
    assert (tip.offset, tip.highest_sequence, tip.state) == (len(values), len(values), sum(values))
    for n, (row, value) in enumerate(zip(writer.history(), values, strict=True), 1):
        assert row.entry.config == tip.config
        assert row.entry.offset == n
        assert row.entry.header == Header(tip.config.source, n, n)
        assert row.entry.decoded == Decoded(value)
        assert (row.status, row.notes, row.events) == ("accepted", (), (value,))


def _write(pg_dsn: str, stream: str, index: int, barrier: Barrier, sender: Connection) -> None:
    values = _BATCHES[index]
    with _runtime(pg_dsn, stream) as writer:
        tip = writer.snapshot()
        assert tip.offset == 0
        pid = writer.stats().worker_pid
        batch = _batch(tip, values)
        barrier.wait()
        try:
            rows = writer.accept_many(batch)
        except StaleWriterError:
            assert writer.stats().closed
            stale = True
        else:
            stale = False
            assert rows == writer.history()
            _check(writer, values)
        barrier.wait()  # Both streams must make progress before either host leaves.

    assert writer.stats().worker_pid == 0
    if stale:
        # Reconcile the winner first. The original sequence numbers are now occupied.
        with _runtime(pg_dsn, stream) as recovered:
            winner = _BATCHES[1 - index]
            _check(recovered, winner)
            tip = recovered.snapshot()
            appended = recovered.accept_many(_batch(tip, values))
            assert appended == recovered.history(after=tip.offset)
            _check(recovered, winner + values)
    sender.send((pid, stale))


def _reap(process: BaseProcess) -> None:
    if process.is_alive():
        process.kill()
    process.join(timeout=5)
    process.close()


@contextmanager
def _spawn(
    pg_dsn: str, target: Callable[..., None], first: tuple[object, ...], second: tuple[object, ...]
) -> Iterator[Sequence[tuple[BaseProcess, Any]]]:
    ctx = get_context("spawn")
    barrier = ctx.Barrier(2, timeout=_TIMEOUT)
    with ExitStack() as stack:
        hosts = []
        for args in (first, second):
            reader, sender = ctx.Pipe(duplex=False)
            stack.enter_context(reader)
            with sender:
                host = ctx.Process(target=target, args=(pg_dsn, *args, barrier, sender))
                host.start()
                stack.callback(_reap, host)
                hosts.append((host, reader))

        replies = []
        for host, reader in hosts:
            if not reader.poll(_TIMEOUT):
                raise TimeoutError(f"writer {host.pid} timed out")
            replies.append((host, reader.recv()))
            host.join(timeout=5)
            assert host.exitcode == 0
        yield replies


def _race(pg_dsn: str, streams: tuple[str, str]) -> list[bool]:
    with _spawn(pg_dsn, _write, (streams[0], 0), (streams[1], 1)) as hosts:
        workers = {pid for _, (pid, _) in hosts}
        conflicts = [stale for _, (_, stale) in hosts]
        assert len(workers) == 2 and 0 not in workers
        assert workers.isdisjoint(host.pid for host, _ in hosts)
        return conflicts


def test_same_stream_commits_one_batch_then_recovers(pg_dsn: str) -> None:
    conflicts = _race(pg_dsn, ("counter", "counter"))
    assert sorted(conflicts) == [False, True]
    with _runtime(pg_dsn, "counter") as restored:
        _check(restored, _BATCHES[conflicts.index(False)] + _BATCHES[conflicts.index(True)])


def test_independent_streams_commit_in_parallel(pg_dsn: str) -> None:
    streams = ("counter", "other")
    assert _race(pg_dsn, streams) == [False, False]
    for stream, values in zip(streams, _BATCHES, strict=True):
        with _runtime(pg_dsn, stream) as restored:
            _check(restored, values)


def _client(pg_dsn: str) -> Client[int, int, int]:
    return Client(_plugin("counter"), Path("counter"), dsn=pg_dsn)


def _request(
    pg_dsn: str, request_id: UUID, items: tuple[Sample | Gap, ...], barrier: Barrier, sender: Connection
) -> None:
    with _client(pg_dsn) as client:
        barrier.wait()
        rows = client.accept_many(items, request_id=request_id)
    sender.send(rows)


def test_same_request_id_commits_once_then_accepts_new_input(pg_dsn: str) -> None:
    source = _plugin("counter").config.source
    items = (Sample(source, 1, 1, b"2"), Sample(source, 2, 2, b"3"))
    request_id = uuid4()
    request = (request_id, items)
    with _spawn(pg_dsn, _request, request, request) as hosts:
        first, second = (rows for _, rows in hosts)
        assert first == second
    with _runtime(pg_dsn, "counter") as restored:
        assert restored.history() == first
        _check(restored, (2, 3))
    with _client(pg_dsn) as client:
        assert client.accept_many(items, request_id=request_id) == first
        last = client.accept(Sample(source, 3, 3, b"5"), request_id=uuid4())
    with _runtime(pg_dsn, "counter") as restored:
        assert restored.history() == (*first, last)
        _check(restored, (2, 3, 5))


def _conflicting_request(
    pg_dsn: str, request_id: UUID, items: tuple[Sample, ...], barrier: Barrier, sender: Connection
) -> None:
    commit = PostgreSQLStore.commit_many

    def commit_together(
        store: PostgreSQLStore, previous: int, results: tuple[bytes, ...], checkpoint: bytes
    ) -> None:
        # Both lookups must miss the receipt before either real transaction can commit.
        assert previous == 0
        barrier.wait()
        commit(store, previous, results, checkpoint)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(PostgreSQLStore, "commit_many", commit_together)
        try:
            _request(pg_dsn, request_id, items, barrier, sender)
        except ValueError as error:
            assert "request_id" in str(error)
            sender.send(error)


def test_same_request_id_with_different_inputs_commits_only_one_batch(pg_dsn: str) -> None:
    source = _plugin("counter").config.source
    request_id = uuid4()
    first = Sample(source, 1, 1, b"2")
    batches = [(first, Sample(source, 2, 2, value)) for value in (b"3", b"7")]
    with _spawn(pg_dsn, _conflicting_request, (request_id, batches[0]), (request_id, batches[1])) as hosts:
        conflicts = [isinstance(reply, ValueError) for _, reply in hosts]
        assert sorted(conflicts) == [False, True]
        winner = conflicts.index(False)
        rows = hosts[winner][1]

    values = (2, int(batches[winner][1].content))
    with _runtime(pg_dsn, "counter") as restored:
        assert restored.history() == rows
        _check(restored, values)
    with _client(pg_dsn) as client:
        with pytest.raises(ValueError, match="request_id"):
            client.accept_many(batches[1 - winner], request_id=request_id)
        assert client.accept_many(batches[winner], request_id=request_id) == rows
        last = client.accept(Sample(source, 3, 3, b"5"), request_id=uuid4())
    with _runtime(pg_dsn, "counter") as restored:
        assert restored.history() == (*rows, last)
        _check(restored, (*values, 5))


def test_distinct_request_ids_commit_whole_batches_and_replay(pg_dsn: str) -> None:
    requests = ((uuid4(), (Gap("a1"), Gap("a2"))), (uuid4(), (Gap("b1"), Gap("b2"))))
    with _spawn(pg_dsn, _request, *requests) as hosts:
        first, second = (rows for _, rows in hosts)
    with _runtime(pg_dsn, "counter") as restored:
        history = restored.history()
        assert history in (first + second, second + first)
        assert tuple(row.entry.offset for row in history) == (1, 2, 3, 4)
    for (request_id, items), rows in zip(requests, (first, second), strict=True):
        assert tuple(row.entry.header for row in rows) == items
        assert all(row.status == "gap" for row in rows)
        with _client(pg_dsn) as client:
            assert client.accept_many(items, request_id=request_id) == rows
    with _runtime(pg_dsn, "counter") as restored:
        assert restored.history() == history
        assert restored.snapshot().offset == 4
