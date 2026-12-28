"""One contract for the two kernel journals and the independent PostgreSQL Store."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import partial
from pathlib import Path

import pytest
from blind_fate.runtime import BatchStore, CheckpointJournal, FormatError, StaleWriterError, VerifiedJournal

from blind_fate_store_postgresql import store_factory

type OpenStore = Callable[[bytes], BatchStore]


@pytest.fixture(params=("postgresql", "checkpoint", "verified"))
def open_store(request: pytest.FixtureRequest, tmp_path: Path) -> OpenStore:
    if request.param == "postgresql":
        return partial(store_factory(request.getfixturevalue("pg_dsn")), Path("stream"))
    journal = CheckpointJournal if request.param == "checkpoint" else VerifiedJournal
    return partial(journal, tmp_path / "stream.db")


def _commit(store: BatchStore, body: bytes) -> str:
    try:
        store.commit(0, body, b"snapshot")
        return "committed"
    except StaleWriterError:
        return "stale"


def test_two_writers_cas_only_allows_one_commit(open_store: OpenStore) -> None:
    with (
        closing(open_store(b"identity")) as first,
        closing(open_store(b"identity")) as second,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        bodies = (b"a", b"b")
        outcomes = tuple(pool.map(_commit, (first, second), bodies))
        assert sorted(outcomes) == ["committed", "stale"]
        assert first.checkpoint() == second.checkpoint() == (1, b"snapshot")
        assert tuple(first.rows(0, 1)) == tuple(second.rows(0, 1)) == (bodies[outcomes.index("committed")],)


def test_batch_commit_is_atomic_and_restartable(open_store: OpenStore) -> None:
    with closing(open_store(b"identity")) as first:
        first.commit_many(0, (b"one", b"two"), b"tip")
        with pytest.raises(StaleWriterError, match="commit_conflict"):
            first.commit_many(1, (b"three", b"four"), b"wrong")
    with closing(open_store(b"identity")) as reopened:
        assert reopened.checkpoint() == (2, b"tip")
        assert tuple(reopened.rows(0, 2)) == (b"one", b"two")


def test_identity_conflict_is_rejected(open_store: OpenStore) -> None:
    with closing(open_store(b"one")) as original:
        original.commit(0, b"body", b"first")
    with pytest.raises(FormatError, match="config_mismatch"), closing(open_store(b"two")):
        pytest.fail("another identity took over an existing stream")
    with closing(open_store(b"one")) as reopened:
        assert reopened.checkpoint() == (1, b"first")
        assert tuple(reopened.rows(0, 1)) == (b"body",)
