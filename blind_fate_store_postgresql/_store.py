"""Blind Fate Store, BatchStore and VerifiedStore over one dedicated PostgreSQL connection."""

from collections.abc import Callable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock

import psycopg
from blind_fate.runtime import FormatError, StaleWriterError, StorageError

from . import _queries
from ._audit import Tip, encode_revision, extend
from ._schema import MAX_BYTES, MAX_OFFSET, bind, check_dsn, stream_name

_ANCHOR_ROWS = 64
_ANCHOR_BYTES = _queries.MAX_PAGE_BYTES


@dataclass(frozen=True, slots=True)
class _Factory:
    dsn: str = field(repr=False)

    def __call__(self, path: Path, identity: bytes) -> "PostgreSQLStore":
        return PostgreSQLStore(path, identity, dsn=self.dsn)


def store_factory(dsn: str) -> Callable[[Path, bytes], "PostgreSQLStore"]:
    """Bind a libpq connection string to Runtime's (path, identity) factory."""
    check_dsn(dsn)
    return _Factory(dsn)


def _valid_batch(previous: int, results: tuple[bytes, ...], checkpoint: bytes) -> bool:
    if type(results) is not tuple or not results:
        return False
    if type(previous) is not int or not 0 <= previous <= MAX_OFFSET - len(results):
        return False
    if type(checkpoint) is not bytes or not 0 < len(checkpoint) <= MAX_BYTES:
        return False
    return all(type(body) is bytes and body for body in results) and sum(map(len, results)) <= MAX_BYTES


class PostgreSQLStore:
    """One Runtime owns one connection; independent writers use separate instances."""

    def __init__(self, path: Path, identity: bytes, *, dsn: str):
        check_dsn(dsn)
        if type(identity) is not bytes or not identity:
            raise StorageError("invalid_configuration")
        stream = stream_name(path)
        self._lock = Lock()
        self._tip = Tip.empty(identity)
        self._anchors = {0: self._tip.digest}
        self._head_offset = 0
        self._head_digest = self._tip.digest
        self._anchor_rows_since = 0
        self._anchor_bytes_since = 0
        self._revision: bytes | None = None
        self._scanned: tuple[int, bytes] | None = None
        self._verified: tuple[int, bytes | None] | None = None
        self._damaged = False
        try:
            with ExitStack() as stack:
                db = psycopg.connect(dsn, autocommit=True)
                stack.callback(db.close)
                self._stream = _queries.Stream(bind(db, stream, identity), stream, identity)
                self._db = db
                stack.pop_all()
        except psycopg.Error:
            raise StorageError("journal_open") from None

    def _check_open(self) -> None:
        if self._db.closed:
            raise StorageError("journal_open")

    def _require_intact(self) -> None:
        self._check_open()
        if self._damaged:
            raise FormatError("verified_history_changed")

    def _read_tip(self) -> Tip:
        try:
            tip = _queries.checkpoint(self._db, self._stream)
            if tip.offset < self._tip.offset or (
                tip.offset == self._tip.offset and tip.seal != self._tip.seal
            ):
                raise FormatError("inconsistent_tip")
            return tip
        except FormatError:
            # Keep diagnostic reads available but never append on this connection again.
            self._damaged = True
            raise
        except psycopg.Error:
            raise StorageError("journal_read") from None

    def checkpoint(self) -> tuple[int, bytes | None]:
        """Pin this head and its seal together, even if another writer subsequently advances."""
        with self._lock:
            self._check_open()
            self._tip = self._read_tip()
            return self._tip.offset, self._tip.snapshot

    def bind(self, revision: str) -> None:
        self._require_intact()
        self._revision = encode_revision(revision)
        self._scanned = (0, Tip.empty(self._stream.identity).digest)
        self._verified = None

    def load_checkpoint(self, through: int) -> tuple[int, bytes | None]:
        self._require_intact()
        if self._scanned is None or through == 0:
            return 0, None
        if not self._tip.offset:
            self.checkpoint()  # Direct VerifiedStore use without an earlier checkpoint().
        tip = self._tip
        if tip.offset != through or tip.revision != self._revision:
            # Runtime will consume the very same checked iterator during full replay.
            return 0, None
        for _ in self.rows(0, through):
            pass
        return tip.offset, tip.snapshot

    def confirm(self, count: int, head: bytes | None) -> None:
        """Only a complete verified prefix can authorize the next versioned commit."""
        self._require_intact()
        if (
            type(count) is not int
            or type(head) not in (bytes, type(None))
            or self._scanned != (count, self._tip.digest)
            or self._tip.offset != count
            or self._tip.snapshot != head
        ):
            raise FormatError("incomplete_audit")
        self._verified = (count, self._tip.seal)
        self._scanned = None

    def rows(self, after: int, through: int) -> Iterator[bytes]:
        if type(after) is not int or type(through) is not int or not 0 <= after <= through <= MAX_OFFSET:
            raise FormatError("invalid_page")
        with self._lock:
            self._check_open()
            if through > self._tip.offset:
                self._tip = self._read_tip()
            tip = self._tip
        return self._iter_rows(after, through, tip)

    def _page(self, after: int, through: int, anchor: int) -> list[_queries.Row]:
        try:
            with self._lock:
                self._check_open()
                return _queries.page(self._db, self._stream, after, through, anchor=anchor)
        except psycopg.Error:
            raise StorageError("journal_read") from None

    def _iter_rows(self, after: int, through: int, tip: Tip) -> Iterator[bytes]:
        if after == through:
            return
        if self._scanned is not None:
            yield from self._scan_rows(after, through, tip, track=True)
            return
        if after == 0 and through == tip.offset:
            yield from self._scan_rows(after, through, tip, track=False)
            return
        ephemeral_anchor: tuple[int, bytes] | None = None
        while after < through:
            page, ephemeral_anchor = self._verified_page(after, through, tip, ephemeral_anchor)
            if not page:
                if after < tip.offset:
                    self._damaged = True
                raise FormatError("truncated_journal")
            for offset, body, digest in page:
                if offset != after + 1:
                    self._damaged = True
                    raise FormatError("journal_gap")
                after = offset
                ephemeral_anchor = (offset, digest)
                yield body

    def _scan_rows(self, after: int, through: int, tip: Tip, *, track: bool) -> Iterator[bytes]:
        """Stream a legacy audit or full replay, publishing anchors only at a verified tip."""
        initial = Tip.empty(self._stream.identity).digest
        digest: bytes | None = initial if after == 0 else None
        pending: dict[int, bytes] = {0: initial} if after == 0 else {}
        block_rows = 0
        block_bytes = 0
        while after < through:
            page = self._page(after, through, after if digest is None else 0)
            if not page:
                if after < tip.offset:
                    self._damaged = True
                raise FormatError("truncated_journal")
            for offset, body, key, link, anchor in page:
                if digest is None:
                    digest = anchor
                if offset != after + 1 or digest is None:
                    self._damaged = True
                    raise FormatError("journal_gap")
                self._verify_row(tip, after, digest, extend(digest, body, key), link, track=track)
                digest = link
                after = offset
                block_rows += 1
                block_bytes += len(body)
                if block_rows >= _ANCHOR_ROWS or block_bytes >= _ANCHOR_BYTES:
                    pending[offset] = digest
                    block_rows = 0
                    block_bytes = 0
                yield body
        if after == tip.offset and digest is not None and digest == tip.digest and pending:
            pending[after] = digest
            self._publish_anchors(pending, tip, block_rows, block_bytes)

    def _publish_anchors(
        self, pending: dict[int, bytes], tip: Tip, rows_since: int, bytes_since: int
    ) -> None:
        with self._lock:
            for offset, digest in pending.items():
                existing = self._anchors.get(offset)
                if existing is not None and existing != digest:
                    self._damaged = True
                    raise FormatError("verified_history_changed")
            self._anchors.update(pending)
            self._head_offset = tip.offset
            self._head_digest = tip.digest
            self._anchor_rows_since = rows_since
            self._anchor_bytes_since = bytes_since

    def _anchor_snapshot(self, tip: Tip) -> dict[int, bytes]:
        anchors = {offset: digest for offset, digest in self._anchors.items() if offset <= tip.offset}
        if self._head_offset <= tip.offset:
            anchors[self._head_offset] = self._head_digest
        return anchors

    @staticmethod
    def _capture_page_body(
        output: list[tuple[int, bytes, bytes]],
        offset: int,
        body: bytes,
        digest: bytes,
        used: int,
        full: bool,
    ) -> tuple[int, bool]:
        if full:
            return used, True
        if output and (len(output) >= _queries.MAX_PAGE_ROWS or used + len(body) > _queries.MAX_PAGE_BYTES):
            return used, True
        output.append((offset, body, digest))
        used += len(body)
        return used, len(output) >= _queries.MAX_PAGE_ROWS or used >= _queries.MAX_PAGE_BYTES

    def _scan_anchor_block(
        self,
        cursor: int,
        boundary: int,
        after: int,
        through: int,
        tip: Tip,
        digest: bytes,
        anchors: dict[int, bytes],
        output: list[tuple[int, bytes, bytes]],
        used: int,
        full: bool,
    ) -> tuple[int, bytes, dict[int, bytes], int, bool, int, int]:
        block_rows = 0
        block_bytes = 0
        pending: dict[int, bytes] = {}
        finished = False
        while cursor < boundary:
            page = _queries.page(self._db, self._stream, cursor, boundary, anchor=0)
            if not page:
                self._damaged = True
                code = "truncated_journal" if cursor < through else "journal_gap"
                raise FormatError(code)
            for row in page:
                cursor, digest, used, full, block_rows, block_bytes, finished = self._scan_anchor_row(
                    row,
                    cursor,
                    digest,
                    after,
                    through,
                    tip,
                    anchors,
                    output,
                    pending,
                    used,
                    full,
                    block_rows,
                    block_bytes,
                )
                if finished:
                    break
            if finished:
                break
        return cursor, digest, pending, used, full, block_rows, block_bytes

    def _scan_anchor_row(
        self,
        row: _queries.Row,
        cursor: int,
        digest: bytes,
        after: int,
        through: int,
        tip: Tip,
        anchors: dict[int, bytes],
        output: list[tuple[int, bytes, bytes]],
        pending: dict[int, bytes],
        used: int,
        full: bool,
        block_rows: int,
        block_bytes: int,
    ) -> tuple[int, bytes, int, bool, int, int, bool]:
        offset, body, key, link, _anchor = row
        expected_offset = cursor + 1
        if offset != expected_offset:
            self._damaged = True
            raise FormatError(self._page_gap_code(expected_offset, offset, through))
        computed = extend(digest, body, key)
        self._verify_row(tip, cursor, digest, computed, link)
        expected = anchors.get(offset)
        if expected is not None and link != expected:
            self._damaged = True
            raise FormatError("verified_history_changed")
        block_rows += 1
        block_bytes += len(body)
        if after < offset <= through:
            used, full = self._capture_page_body(output, offset, body, link, used, full)
        natural_anchor = block_rows >= _ANCHOR_ROWS or block_bytes >= _ANCHOR_BYTES
        if natural_anchor or expected is not None:
            pending[offset] = link
            if natural_anchor:
                block_rows = 0
                block_bytes = 0
        return (
            offset,
            link,
            used,
            full,
            block_rows,
            block_bytes,
            full and expected is not None,
        )

    @staticmethod
    def _page_gap_code(expected_offset: int, offset: int, through: int) -> str:
        if expected_offset == through and offset > through:
            return "truncated_journal"
        return "journal_gap"

    def _verify_page_snapshot(
        self, after: int, through: int, tip: Tip, anchors: dict[int, bytes]
    ) -> tuple[list[tuple[int, bytes, bytes]], dict[int, bytes], bool, int, int]:
        output: list[tuple[int, bytes, bytes]] = []
        pending: dict[int, bytes] = {}
        used = 0
        full = False
        starts = [offset for offset in anchors if offset <= after]
        if not starts:
            raise FormatError("incomplete_audit")
        start = max(starts)
        digest = anchors[start]
        cursor = start
        anchored_tip = False
        with self._db.transaction():
            self._db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            # Fetch a normal output page in one pass, then validate it against
            # every sparse anchor crossed by that page. A short caller page
            # still stops at its next anchor so its rows are checked before
            # they are returned.
            requested_end = min(through, after + _queries.MAX_PAGE_ROWS)
            boundaries = [offset for offset in anchors if offset >= requested_end and offset > cursor]
            boundary = min(boundaries) if boundaries else tip.offset
            expected = anchors.get(boundary, tip.digest if boundary == tip.offset else None)
            if expected is None:
                raise FormatError("incomplete_audit")
            cursor, digest, additions, used, full, block_rows, block_bytes = self._scan_anchor_block(
                cursor, boundary, after, through, tip, digest, anchors, output, used, full
            )
            pending.update(additions)
            stopped_on_anchor = cursor in pending and pending[cursor] == digest
            if cursor != boundary and not stopped_on_anchor:
                raise FormatError("incomplete_audit")
            if cursor == boundary and digest != expected:
                self._damaged = True
                raise FormatError("verified_history_changed")
            pending[cursor] = digest
            if cursor == tip.offset:
                anchored_tip = True
        return output, pending, anchored_tip, block_rows, block_bytes

    def _verified_page(
        self,
        after: int,
        through: int,
        tip: Tip,
        ephemeral_anchor: tuple[int, bytes] | None = None,
    ) -> tuple[list[tuple[int, bytes, bytes]], tuple[int, bytes] | None]:
        try:
            with self._lock:
                self._check_open()
                anchors = self._anchor_snapshot(tip)
                if ephemeral_anchor is not None:
                    offset, digest = ephemeral_anchor
                    existing = anchors.get(offset)
                    if existing is not None and existing != digest:
                        self._damaged = True
                        raise FormatError("verified_history_changed")
                    anchors[offset] = digest
                output, pending, anchored_tip, rows_since, bytes_since = self._verify_page_snapshot(
                    after, through, tip, anchors
                )
                for offset, value in pending.items():
                    existing = self._anchors.get(offset)
                    if existing is not None and existing != value:
                        self._damaged = True
                        raise FormatError("verified_history_changed")
                self._anchors.update(pending)
                if anchored_tip:
                    self._head_offset = tip.offset
                    self._head_digest = tip.digest
                    self._anchor_rows_since = rows_since
                    self._anchor_bytes_since = bytes_since
        except FormatError:
            self._damaged = True
            raise
        except psycopg.Error:
            raise StorageError("journal_read") from None
        next_anchor = (output[-1][0], output[-1][2]) if output else ephemeral_anchor
        return output, next_anchor

    def _verify_row(
        self, tip: Tip, after: int, previous: bytes, computed: bytes, link: bytes, *, track: bool = True
    ) -> None:
        if computed != link or (after + 1 == tip.offset and computed != tip.digest):
            self._damaged = True
            raise FormatError("verified_history_changed")
        if track and self._scanned is not None:
            if self._scanned != (after, previous):
                raise FormatError("noncontiguous_audit")
            self._scanned = (after + 1, computed)

    def _advance_anchors(self, base: Tip, tip: Tip, results: tuple[bytes, ...], chain: list[bytes]) -> None:
        if self._head_offset != base.offset or self._head_digest != base.digest:
            return
        block_rows = self._anchor_rows_since
        block_bytes = self._anchor_bytes_since
        for offset, body, digest in zip(
            range(base.offset + 1, tip.offset + 1), results, chain, strict=True
        ):
            block_rows += 1
            block_bytes += len(body)
            if block_rows >= _ANCHOR_ROWS or block_bytes >= _ANCHOR_BYTES:
                self._anchors[offset] = digest
                block_rows = 0
                block_bytes = 0
        self._head_offset = tip.offset
        self._head_digest = tip.digest
        self._anchor_rows_since = block_rows
        self._anchor_bytes_since = block_bytes

    def commit(self, previous: int, result: bytes, checkpoint: bytes) -> None:
        self.commit_many(previous, (result,), checkpoint)

    def _base(self, previous: int) -> Tip:
        # Observing another writer's checkpoint never verifies its rule transitions.
        if self._revision is not None and (
            self._tip.offset != previous or self._verified != (previous, self._tip.seal)
        ):
            raise StaleWriterError("commit_conflict")
        if self._tip.offset == previous:
            base = self._tip
        else:
            # Direct Store callers may know an offset committed by a peer.
            latest = self._read_tip()
            if latest.offset != previous:
                raise StaleWriterError("commit_conflict")
            base = latest
        expected = self._anchors.get(base.offset)
        if self._head_offset == base.offset:
            expected = self._head_digest
        if expected is not None and expected != base.digest:
            self._damaged = True
            raise FormatError("verified_history_changed")
        return base

    def commit_many(self, previous: int, results: tuple[bytes, ...], checkpoint: bytes) -> None:
        if not _valid_batch(previous, results, checkpoint):
            raise StorageError("invalid_batch")
        with self._lock:
            self._require_intact()
            if self._scanned is not None:
                raise FormatError("incomplete_audit")
            base = self._base(previous)
            try:
                # Assignment follows COMMIT; rejected and uncertain transactions
                # can never move the in-memory head forward.
                tip, chain = _queries.append(
                    self._db,
                    self._stream,
                    base,
                    self._revision,
                    results,
                    checkpoint,
                    self._receipt(results),
                )
            except StaleWriterError:
                # Do not retry a changed snapshot at the same offset as a normal race.
                self._read_tip()
                raise
            except psycopg.Error:
                raise StorageError("commit_unconfirmed") from None
            self._tip = tip
            self._advance_anchors(base, tip, results, chain)
            self._verified = (self._tip.offset, self._tip.seal)

    def _receipt(self, results: tuple[bytes, ...]) -> _queries.Receipt:
        return None, None, None

    def close(self) -> None:
        with self._lock:
            self._db.close()
