"""Benchmark the PostgreSQL Store using BLIND_FATE_TEST_POSTGRESQL_DSN.

Run once for a smoke check, or use --rounds 5 --commits 40 for a longer comparison.
Each round uses a fresh schema and alternates write order. Checkpoint latency
is the median of six calls. Setup, warmup and byte comparisons are excluded.
"""

import argparse
import os
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from itertools import islice
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import uuid4

import psycopg
from blind_fate.runtime import BatchStore
from psycopg import sql
from psycopg.conninfo import make_conninfo

from blind_fate_store_postgresql import store_factory

STREAM = Path("benchmark")
IDENTITY = b"benchmark.v1"
BATCH = 32
PAGE = 256  # Warm up one full page so even the shortest run reads across a boundary.


@contextmanager
def temporary_schema(dsn: str) -> Iterator[str]:
    name = f"bf_bench_{uuid4().hex}"
    schema = sql.Identifier(name)
    scoped = make_conninfo(
        dsn, connect_timeout=5, options=f"-c search_path={name} -c lock_timeout=3s -c statement_timeout=10s"
    )
    with psycopg.connect(scoped, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            yield scoped
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def block(kind: str, offset: int) -> bytes:
    return f"{kind}-{offset}".encode().ljust(1024, b".")


def write(store: BatchStore, rows: tuple[bytes, ...], start: int, size: int, commits: int) -> float:
    end = start + size * commits
    batches = [(i, rows[i : i + size], block("tip", i + size)) for i in range(start, end, size)]
    before = perf_counter()
    for previous, batch, tip in batches:
        if size == 1:
            store.commit(previous, batch[0], tip)
        else:
            store.commit_many(previous, batch, tip)
    elapsed = perf_counter() - before
    if store.checkpoint() != (end, block("tip", end)):
        raise RuntimeError(f"checkpoint mismatch at offset {end}")
    return (end - start) / elapsed


def append_during_read(store: BatchStore, rows: tuple[bytes, ...]) -> None:
    reader = store.rows(0, len(rows))
    if not isinstance(reader, Generator):
        raise TypeError("expected a closable PostgreSQL rows generator")
    with closing(reader):
        if tuple(islice(reader, PAGE + 1)) != rows[: PAGE + 1]:
            raise RuntimeError("page boundary mismatch")
        # Commit on the same connection, then abandon the partially read second page.
        store.commit(len(rows), b"extra", b"new-tip")


def measure(
    dsn: str, rows: tuple[bytes, ...], commits: int, reverse: bool
) -> tuple[float, float, float, float]:
    factory = store_factory(dsn)
    count = len(rows)
    rates = {}
    with closing(factory(STREAM, IDENTITY)) as store:
        write(store, rows, 0, BATCH, PAGE // BATCH)
        offset = PAGE
        for size in (BATCH, 1) if reverse else (1, BATCH):
            rates[size] = write(store, rows, offset, size, commits)
            offset += size * commits

        before = perf_counter()
        actual = tuple(store.rows(0, count))
        read_rate = count / (perf_counter() - before)
        if actual != rows:
            raise RuntimeError("ordered log bytes differ from input")
        latencies = []
        for _ in range(6):
            before = perf_counter()
            tip = store.checkpoint()
            latencies.append((perf_counter() - before) * 1000)
            if tip != (count, block("tip", count)):
                raise RuntimeError("checkpoint mismatch after read")
        append_during_read(store, rows)

    with closing(factory(STREAM, IDENTITY)) as reopened:
        if reopened.checkpoint() != (count + 1, b"new-tip"):
            raise RuntimeError("acknowledged checkpoint lost after reader close")
        if tuple(reopened.rows(0, count + 1)) != (*rows, b"extra"):
            raise RuntimeError("log mismatch after independent reopen")
    return rates[1], rates[BATCH], read_rate, median(latencies)


def report(label: str, single: float, batch: float, read: float, checkpoint: float) -> None:
    print(
        f"{label}  commit={single:.1f} rows/s  batch{BATCH}={batch:.1f} rows/s  "
        f"read={read:.1f} rows/s  checkpoint={checkpoint:.3f} ms"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=1, help="independent rounds (1-10, default 1)")
    parser.add_argument(
        "--commits", type=int, default=8, help="transactions per write size (1-100, default 8)"
    )
    args = parser.parse_args()
    if not 1 <= args.rounds <= 10 or not 1 <= args.commits <= 100:
        parser.error("expected 1-10 rounds and 1-100 commits per size")
    dsn = os.environ.get("BLIND_FATE_TEST_POSTGRESQL_DSN", "").strip()
    if not dsn:
        parser.error("set BLIND_FATE_TEST_POSTGRESQL_DSN explicitly")
    count = PAGE + (1 + BATCH) * args.commits
    rows = tuple(block("row", n) for n in range(1, count + 1))
    print(f"rounds={args.rounds} commits/size={args.commits} 1024 B/row warmup={PAGE} read_rows={count}")
    samples = []
    for i in range(args.rounds):
        try:
            with temporary_schema(dsn) as scoped:
                sample = measure(scoped, rows, args.commits, reverse=i % 2 == 1)
        except psycopg.Error as exc:
            # Driver diagnostics may include connection details.
            code = exc.sqlstate or type(exc).__name__
            raise SystemExit(f"PostgreSQL error ({code})") from None
        samples.append(sample)
        report(f"round {i + 1}", *sample)
        print(
            f"OK ordered bytes + checkpoint, paged append + reader close + independent reopen n={count + 1}"
        )
    if len(samples) > 1:
        report("median", *(median(column) for column in zip(*samples, strict=True)))


if __name__ == "__main__":
    main()
