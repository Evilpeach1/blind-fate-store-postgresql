"""Race PostgreSQL Clients on one stream in a disposable schema.

From the plugin root, set BLIND_FATE_TEST_POSTGRESQL_DSN to a test database.
With the Store on PYTHONPATH, run either command:
  python -m tools.stress_postgresql
  python tools/stress_postgresql.py --writers 3 --rounds 4 --batch-size 5

Each round races one shared UUID, then one private UUID per writer. Writers
repeat every request after all rounds. Private wins count the rounds in
which each writer committed its private batch first.
Only StaleWriterError escaping Client is counted and retried (up to 4 retries
per call). Client-internal retries are not observable. The limit is 8192
committed rows, calculated as (writers + 1) * rounds * batch size.
Timeout covers writers and verification. Cleanup allows another 2 seconds
for normal shutdown before killing unfinished hosts.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Iterable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from multiprocessing import get_context
from multiprocessing.connection import wait
from multiprocessing.process import BaseProcess
from multiprocessing.sharedctypes import Synchronized, SynchronizedArray
from multiprocessing.synchronize import Barrier
from pathlib import Path
from threading import BrokenBarrierError
from time import monotonic, sleep
from typing import TYPE_CHECKING
from uuid import NAMESPACE_URL, UUID, uuid5

import psycopg
from blind_fate import (
    Change,
    Decoded,
    Entry,
    FullReplay,
    Gap,
    Observation,
    Result,
    Sample,
    SessionConfig,
    Snapshot,
    Source,
)
from blind_fate.runtime import Codec, Plugin, Runtime, StaleWriterError

from blind_fate_store_postgresql import Client, store_factory

if TYPE_CHECKING or __package__:
    from tools.benchmark_postgresql import temporary_schema
else:
    from benchmark_postgresql import temporary_schema

STREAM = Path("stress")
CONFIG = SessionConfig(Source("stress", "postgresql", 0, "gaps", "synthetic"), "gaps.v1")
MAX_RETRIES = 4


def decode(sample: Sample) -> Decoded[int]:
    raise AssertionError("a Gap must bypass decoding")


class GapRules(FullReplay):
    def initial(self) -> int:
        return 0

    def advance(
        self, state: int, previous: Observation[int] | None, current: Observation[int]
    ) -> Change[int, int]:
        raise AssertionError("a Gap must bypass rules")


PLUGIN = Plugin(CONFIG, decode, GapRules())
CODEC = Codec(PLUGIN.records)


@dataclass
class Report:
    # One writer per report. The parent reads it only after a clean exit.
    starts: SynchronizedArray[int]
    retries: Synchronized[int]


def labels(writer: int, rounds: int) -> Iterator[str]:
    for n in range(rounds):
        yield f"shared.{n}"
        yield f"writer.{writer}.{n}"


def batch(label: str, size: int) -> tuple[Gap, ...]:
    return tuple(Gap(f"{label}.{i}") for i in range(size))


def receipts(first: int, items: tuple[Gap, ...]) -> tuple[Result[int, int, int], ...]:
    return tuple(
        Result(Entry(CONFIG, n, gap), "gap", (gap.reason,), 0) for n, gap in enumerate(items, first)
    )


def submit(
    client: Client[int, int, int], key: UUID, items: tuple[Gap, ...], report: Report, deadline: float
) -> tuple[Result[int, int, int], ...]:
    retries = 0
    while True:
        if monotonic() >= deadline:
            raise SystemExit("writer deadline exceeded")
        try:
            return client.accept_many(items, request_id=key)
        except StaleWriterError:
            if retries == MAX_RETRIES:
                raise
            report.retries.value += 1
            sleep(0.01 * 2**retries)
            retries += 1


def synchronize(barrier: Barrier, deadline: float) -> None:
    try:
        barrier.wait(timeout=max(0, deadline - monotonic()))
    except BrokenBarrierError:
        raise SystemExit("writer synchronization timed out") from None


def write(
    dsn: str, writer: int, rounds: int, size: int, barrier: Barrier, report: Report, deadline: float
) -> None:
    with Client(PLUGIN, STREAM, dsn=dsn) as client:
        originals = []
        for i, label in enumerate(labels(writer, rounds)):
            key = uuid5(NAMESPACE_URL, f"blind-fate/stress/{size}/{label}")
            items = batch(label, size)
            synchronize(barrier, deadline)
            rows = submit(client, key, items, report, deadline)
            body = CODEC.encode(rows)
            if not rows or body != CODEC.encode(receipts(rows[0].entry.offset, items)):
                raise RuntimeError(f"invalid receipt for {label}")
            report.starts[i] = rows[0].entry.offset
            originals.append((key, items, body))

        synchronize(barrier, deadline)
        for key, items, body in originals:
            if CODEC.encode(submit(client, key, items, report, deadline)) != body:
                raise RuntimeError(f"duplicate returned different rows for {items[0].reason}")


def expected(reports: list[Report], rounds: int, size: int) -> Iterator[Result[int, int, int]]:
    starts: dict[str, int] = {}
    for writer, report in enumerate(reports):
        for i, label in enumerate(labels(writer, rounds)):
            first = report.starts[i]
            if starts.setdefault(label, first) != first:
                raise RuntimeError(f"writers disagree on the offset for {label}")
    # Sort whole batches, never individual rows. Interleaving must fail even across pages.
    for label in sorted(starts, key=starts.__getitem__):
        yield from receipts(starts[label], batch(label, size))


def history(runtime: Runtime[int, int, int], limit: int) -> Iterator[Result[int, int, int]]:
    after = 0
    while page := runtime.history(after=after, limit=limit):
        yield from page
        after = page[-1].entry.offset


def verify(dsn: str, reports: list[Report], rounds: int, size: int) -> None:
    count = (len(reports) + 1) * rounds * size
    with Runtime(PLUGIN, STREAM, store_factory=store_factory(dsn)) as runtime:
        if runtime.stats().startup_replay_rows != count:
            raise RuntimeError(f"expected full replay of {count} rows")
        tip: Snapshot[int, int] = Snapshot(CONFIG, count, None, None, 0, False, None)
        if CODEC.encode(runtime.snapshot()) != CODEC.encode(tip):
            raise RuntimeError("unexpected snapshot after replay")
        # The first page ends inside the second batch, even in the smallest run.
        pairs = zip(history(runtime, size + 1), expected(reports, rounds, size), strict=True)
        for offset, (saved, acknowledged) in enumerate(pairs, 1):
            if saved.entry.offset != offset or CODEC.encode(saved) != CODEC.encode(acknowledged):
                raise RuntimeError(
                    f"history mismatch at offset {offset}, expected {acknowledged.entry.header}"
                )


def reap(process: BaseProcess) -> None:
    if process.is_alive():
        process.kill()
    process.join(timeout=5)
    process.close()


def supervise(processes: Iterable[BaseProcess], deadline: float) -> None:
    with ExitStack() as stack:
        pending = {}
        for process in processes:
            if monotonic() >= deadline:
                raise TimeoutError(f"deadline exceeded before starting {process.name}")
            process.start()
            stack.callback(reap, process)
            pending[process.sentinel] = process
        while pending:
            remaining = deadline - monotonic()
            ready = wait(pending, timeout=remaining) if remaining > 0 else []
            if not ready:
                # Share one grace period for Client.close(), including in-flight worker spawns.
                for host in pending.values():
                    host.join(timeout=max(0, deadline + 2 - monotonic()))
                names = ", ".join(p.name for p in pending.values())
                raise TimeoutError(f"deadline exceeded waiting for {names}")
            for sentinel in set(pending).intersection(ready):
                process = pending.pop(sentinel)
                process.join(timeout=5)
                if process.exitcode != 0:
                    raise RuntimeError(f"{process.name} exited with code {process.exitcode}")


def run(dsn: str, writers: int, rounds: int, size: int, timeout: int) -> None:
    ctx = get_context("spawn")
    barrier = ctx.Barrier(writers)
    reports = [Report(ctx.Array("q", rounds * 2), ctx.Value("i", 0)) for _ in range(writers)]
    start = monotonic()
    deadline = start + timeout
    hosts = [
        ctx.Process(
            name=f"writer-{i}", target=write, args=(dsn, i, rounds, size, barrier, report, deadline)
        )
        for i, report in enumerate(reports)
    ]
    supervise(hosts, deadline)
    written = monotonic()
    verifier = ctx.Process(name="replay", target=verify, args=(dsn, reports, rounds, size))
    supervise([verifier], deadline)
    finished = monotonic()
    retries = [report.retries.value for report in reports]
    wins = [0] * writers
    # Each pair of offsets contains the shared batch followed by the private one.
    for offsets in zip(*(report.starts[1::2] for report in reports), strict=True):
        wins[offsets.index(min(offsets))] += 1
    batches = (writers + 1) * rounds
    calls = 4 * writers * rounds
    print(
        f"writers={writers} rounds={rounds} batch_size={size} submissions={calls} "
        f"duplicates={calls - batches} batches={batches} rows={batches * size}\n"
        f"private_wins={wins} stale_retries={sum(retries)} retries_by_writer={retries}\n"
        f"writers_s={written - start:.3f} verify_s={finished - written:.3f} total_s={finished - start:.3f}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--writers", type=int, default=2, help="concurrent processes (2-8, default 2)")
    parser.add_argument("--rounds", type=int, default=2, help="rounds per writer (1-100, default 2)")
    parser.add_argument("--batch-size", type=int, default=3, help="Gaps per UUID (2-32, default 3)")
    parser.add_argument(
        "--timeout", type=int, default=60, help="writers + replay in seconds (1-600, default 60)"
    )
    args = parser.parse_args()
    if not 2 <= args.writers <= 8 or not 1 <= args.rounds <= 100:
        parser.error("expected 2-8 writers and 1-100 rounds")
    if not 2 <= args.batch_size <= 32 or not 1 <= args.timeout <= 600:
        parser.error("expected batch size 2-32 and timeout 1-600")
    if (args.writers + 1) * args.rounds * args.batch_size > 8192:
        parser.error("at most 8192 committed rows per run")
    dsn = os.environ.get("BLIND_FATE_TEST_POSTGRESQL_DSN", "").strip()
    if not dsn:
        parser.error("set BLIND_FATE_TEST_POSTGRESQL_DSN explicitly")
    try:
        with temporary_schema(dsn) as scoped:
            run(scoped, args.writers, args.rounds, args.batch_size, args.timeout)
    except TimeoutError as exc:
        raise SystemExit(str(exc)) from None
    except psycopg.Error as exc:
        raise SystemExit(f"PostgreSQL error ({exc.sqlstate or type(exc).__name__})") from None
    print(
        "OK identical receipts, contiguous offsets, intact batches exactly once, full replay and snapshot"
    )


if __name__ == "__main__":
    main()
