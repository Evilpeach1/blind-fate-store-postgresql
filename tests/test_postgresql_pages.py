"""Exercise PostgreSQL byte and row boundaries through the public Store and Runtime."""

from collections.abc import Callable, Generator
from contextlib import closing
from itertools import islice
from pathlib import Path

import psycopg
import pytest
from blind_fate import Change, Decoded, Observation, Sample, SessionConfig, Source
from blind_fate.runtime import Codec, FormatError, Plugin, Runtime

from blind_fate_store_postgresql import store_factory

_PAGE_BYTES = 4 * 1024 * 1024
_PATH = Path("pages")
_IDENTITY = b"pages.v1"


def _decode(sample: Sample) -> Decoded[tuple[str, ...]]:
    return Decoded(("x" * 1024,) * int(sample.content))


class _CountBlocks:
    def initial(self) -> int:
        return 0

    def advance(
        self,
        state: int,
        previous: Observation[tuple[str, ...]] | None,
        current: Observation[tuple[str, ...]],
    ) -> Change[int, int]:
        return Change(state + len(current.value))


def test_large_results_replay_across_byte_pages_and_an_oversized_row(pg_dsn: str) -> None:
    source = Source("pages", "postgresql", 0, "blocks", "synthetic")
    plugin = Plugin(SessionConfig(source, "blocks.v1"), _decode, _CountBlocks())
    factory = store_factory(pg_dsn)
    counts = (2048, 2049, 4096, 1)
    items = tuple(Sample(source, n, n, str(count).encode()) for n, count in enumerate(counts, 1))
    codec = Codec(())
    with Runtime(plugin, _PATH, store_factory=factory) as writer:
        results = writer.accept_many(items)
        snapshot = writer.snapshot()
        assert snapshot.state == sum(counts)
        bodies = tuple(map(codec.encode, results))
        # The first two results must split. The third needs a page of its own.
        assert max(map(len, bodies[:2])) < _PAGE_BYTES < len(bodies[0]) + len(bodies[1])
        assert len(bodies[2]) > _PAGE_BYTES
        assert writer.history(after=1, limit=2) == results[1:3]

    with closing(factory(_PATH, codec.encode(plugin.config))) as store:
        assert tuple(store.rows(0, len(items))) == bodies
        assert store.checkpoint() == (len(items), codec.encode(snapshot))
    with Runtime(plugin, _PATH, store_factory=factory) as restored:
        assert restored.stats().startup_replay_rows == len(items)
        assert restored.snapshot() == snapshot
        assert restored.history() == results


def test_closing_one_paged_reader_preserves_commits_and_the_other_reader(pg_dsn: str) -> None:
    factory = store_factory(pg_dsn)
    bodies = (b"before", b"x" * (_PAGE_BYTES + 1), b"after", b"last")
    with closing(factory(_PATH, _IDENTITY)) as writer, closing(factory(_PATH, _IDENTITY)) as peer:
        writer.commit_many(0, bodies, b"initial")
        remaining = writer.rows(0, 4)
        partial = writer.rows(0, 4)
        assert isinstance(remaining, Generator) and isinstance(partial, Generator)
        with closing(remaining):
            assert next(remaining) == bodies[0]
            with closing(partial):
                assert tuple(islice(partial, 2)) == bodies[:2]
                writer.commit(4, b"fifth", b"tip-5")
                assert peer.checkpoint() == (5, b"tip-5")
            peer.commit(5, b"sixth", b"tip-6")
            assert tuple(remaining) == bodies[1:]
    with closing(factory(_PATH, _IDENTITY)) as reopened:
        assert reopened.checkpoint() == (6, b"tip-6")
        assert tuple(reopened.rows(4, 6)) == (b"fifth", b"sixth")


def test_large_records_stop_scanning_at_the_first_verified_byte_anchor(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from blind_fate_store_postgresql import _queries

    source = Source("pages", "postgresql", 0, "blocks", "synthetic")
    plugin = Plugin(SessionConfig(source, "blocks.large.v1"), _decode, _CountBlocks())
    factory = store_factory(pg_dsn)
    items = tuple(Sample(source, n, n, b"3072") for n in range(1, 9))
    with Runtime(plugin, _PATH, store_factory=factory) as writer:
        for item in items:
            writer.accept(item)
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
        history = writer.history(limit=len(items) - 1)
        assert len(history) == len(items) - 1
        for result in history:
            decoded = result.entry.decoded
            assert decoded is not None
            value = decoded.value
            assert value is not None
            assert len(value) == 3072
        assert calls <= 2 * len(items), f"scanned {calls} SQL pages for {len(history)} returned rows"


@pytest.mark.parametrize(("count", "width"), [(2, _PAGE_BYTES // 2), (256, 1)], ids=["4MiB", "256-rows"])
def test_gap_immediately_after_a_full_page_is_not_end_of_history(
    pg_dsn: str, count: int, width: int, damage_log: Callable[[int, bytes | None], None]
) -> None:
    page = tuple(bytes([n]) * width for n in range(count))
    bodies = (b"skip", *page, b"!", b"last")
    with closing(store_factory(pg_dsn)(_PATH, _IDENTITY)) as store:
        store.commit_many(0, bodies, b"tip")
        rows = store.rows(1, len(bodies))
        assert isinstance(rows, Generator)
        with closing(rows):
            assert tuple(islice(rows, count)) == page
            # The next byte must not have been fetched as part of the full page.
            missing = count + 2
            damage_log(missing, None)
            with pytest.raises(FormatError, match="^journal_gap$"):
                next(rows)
        # With the same hole at the requested end, the next page is empty.
        with pytest.raises(FormatError, match="^truncated_journal$"):
            tuple(store.rows(1, missing))
