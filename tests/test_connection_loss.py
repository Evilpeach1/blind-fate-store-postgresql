"""Cut a real loopback connection at COMMIT, without replacing psycopg transactions."""

import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from select import select
from socket import create_connection, create_server, socket
from threading import Event
from uuid import uuid4

import pytest
from blind_fate import Change, Decoded, Observation, Sample, SessionConfig, Source
from blind_fate.runtime import Codec, Plugin, Runtime, StaleWriterError, StorageError

try:
    import psycopg
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
except ModuleNotFoundError as exc:
    if exc.name != "psycopg":
        raise
    pytest.skip("psycopg is not installed", allow_module_level=True)

from blind_fate_store_postgresql import Client, store_factory

pytestmark = pytest.mark.parametrize("committed", [False, True], ids=["before_commit", "lost_reply"])
PATH = Path("counter")
SOURCE = Source("loss", "postgresql", 1, "counter", "synthetic")
FIRST = Sample(SOURCE, 1, 1, b"7")

_HOST = "127.0.0.1"
_TIMEOUT = 15
# Simple Query, CommandComplete and ReadyForQuery (idle), including frame lengths.
_COMMIT = b"Q\0\0\0\x0bCOMMIT\0"
_REPLY = b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I"


def _decode(sample: Sample) -> Decoded[int]:
    return Decoded(int(sample.content))


class _Counter:
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        return Change(state + current.value, (current.value,))


PLUGIN = Plugin(SessionConfig(SOURCE, "v1"), _decode, _Counter())


@pytest.fixture
def local_db(request: pytest.FixtureRequest) -> tuple[str, int]:
    # Check before requesting pg_dsn: that fixture connects and creates a schema.
    raw = os.environ.get("BLIND_FATE_TEST_POSTGRESQL_DSN", "")
    try:
        params = conninfo_to_dict(raw)
        port = int(params.get("port") or 0)
    except (psycopg.ProgrammingError, ValueError):
        pytest.skip("invalid PostgreSQL DSN")
    if (
        params.get("host") != _HOST
        or any(key in params or f"PG{key.upper()}" in os.environ for key in ("hostaddr", "service"))
        or not 1 <= port <= 65535
    ):
        pytest.skip("requires a single explicit 127.0.0.1 host and port")
    try:
        with psycopg.connect(raw, connect_timeout=3) as db:
            if getattr(db.pgconn, "ssl_in_use", True) or getattr(db.pgconn, "used_gssapi", True):
                pytest.skip("the relay requires an unencrypted test connection")
    except (psycopg.OperationalError, psycopg.NotSupportedError):
        pytest.skip("local PostgreSQL unavailable")
    return request.getfixturevalue("pg_dsn"), port


def _forward(listener: socket, port: int, armed: Event | None, committed: bool) -> None:
    client, _ = listener.accept()
    with client, create_connection((_HOST, port), timeout=_TIMEOUT) as server:
        client.settimeout(_TIMEOUT)
        tail = b""
        while True:
            ready, _, _ = select([client, server], [], [], _TIMEOUT)
            assert ready, "relay timed out"
            for source in ready:
                data = source.recv(65536)
                if not data:
                    assert armed is None, "connection ended without the target COMMIT"
                    return
                if source is server:
                    client.sendall(data)
                    continue
                # Synchronous psycopg waits for this reply. TCP can split the query.
                tail = (tail + data)[-len(_COMMIT) :]
                if armed is not None and armed.is_set() and tail == _COMMIT:
                    if committed:
                        server.sendall(data)
                        with server.makefile("rb") as reply:
                            assert reply.read(len(_REPLY)) == _REPLY
                    return  # Discard either the final query bytes or the entire reply.
                server.sendall(data)


@contextmanager
def _relay(db: tuple[str, int], committed: bool, *, reconnect: bool) -> Iterator[tuple[str, Event]]:
    dsn, port = db
    armed = Event()
    try:
        listener = create_server((_HOST, 0))
    except OSError as exc:
        pytest.skip(f"cannot listen on loopback: {exc}")
    with listener, ThreadPoolExecutor(1) as pool:
        listener.settimeout(_TIMEOUT)
        first = pool.submit(_forward, listener, port, armed, committed)
        if reconnect:
            second = pool.submit(_forward, listener, port, None, False)
        yield make_conninfo(dsn, port=listener.getsockname()[1], connect_timeout=_TIMEOUT), armed
        first.result()
        if reconnect:
            second.result()


def test_store_reopens_at_the_atomic_batch_boundary(local_db: tuple[str, int], committed: bool) -> None:
    local_dsn, _ = local_db
    batch = (b"one", b"two")
    with (
        _relay(local_db, committed, reconnect=False) as (dsn, armed),
        closing(store_factory(dsn)(PATH, b"store")) as writer,
    ):
        writer.commit(0, b"prefix", b"old")
        armed.set()
        with pytest.raises(StorageError, match="^commit_unconfirmed$"):
            writer.commit_many(1, batch, b"new")
    with closing(store_factory(local_dsn)(PATH, b"store")) as reopened:
        assert reopened.checkpoint() == ((3, b"new") if committed else (1, b"old"))
        if committed:
            with pytest.raises(StaleWriterError, match="^commit_conflict$"):
                reopened.commit_many(1, batch, b"new")
        else:
            reopened.commit_many(1, batch, b"new")
        assert reopened.checkpoint() == (3, b"new")
        assert tuple(reopened.rows(0, 3)) == (b"prefix", *batch)


def test_client_reconciles_one_request_after_disconnect(local_db: tuple[str, int], committed: bool) -> None:
    local_dsn, _ = local_db
    key = uuid4()
    items = (FIRST, replace(FIRST, sequence=2, content=b"5"))
    with (
        _relay(local_db, committed, reconnect=True) as (dsn, armed),
        Client(PLUGIN, PATH, dsn=dsn) as client,
    ):
        armed.set()
        if committed:
            rows = client.accept_many(items, request_id=key)
        else:
            with pytest.raises(StorageError, match="^commit_unconfirmed$"):
                client.accept_many(items, request_id=key)
        with psycopg.connect(local_dsn) as db:
            receipts = db.execute("SELECT request_id, first_n, last_n FROM blind_fate_store_request")
            assert receipts.fetchall() == ([(key, 1, 2)] if committed else [])
            if not committed:
                assert db.execute("SELECT n, snapshot FROM blind_fate_store_tip").fetchall() == [(0, None)]
                assert db.execute("SELECT count(*) FROM blind_fate_store_log").fetchone() == (0,)
                rows = client.accept_many(items, request_id=key)
    assert [(row.entry.offset, row.state) for row in rows] == [(1, 7), (2, 12)]
    with Client(PLUGIN, PATH, dsn=local_dsn) as reopened:
        retry = reopened.accept_many(items, request_id=key)
        codec = Codec(())
        assert tuple(map(codec.encode, retry)) == tuple(map(codec.encode, rows))
        last = reopened.accept(replace(FIRST, sequence=3), request_id=uuid4())
        assert (last.entry.offset, last.state) == (3, 19)
    with Runtime(PLUGIN, PATH, store_factory=store_factory(local_dsn)) as restored:
        assert restored.history() == (*rows, last)
        assert restored.snapshot().offset == 3
