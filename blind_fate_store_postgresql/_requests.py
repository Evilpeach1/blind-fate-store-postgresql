"""Bind one immutable input batch to one committed range. Never store raw inputs."""

from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

import psycopg
from blind_fate import Gap, InvalidError, Sample, Source
from blind_fate.runtime import Codec, FormatError, StaleWriterError, StorageError

from ._schema import MAX_BYTES, MAX_OFFSET
from ._store import PostgreSQLStore


def _digest(parts: Iterable[bytes]) -> bytes:
    digest = sha256()
    for part in parts:
        digest.update(len(part).to_bytes(8, "big"))
        digest.update(part)
    return digest.digest()


def _stamp(value: int | None) -> int | str | None:
    # Runtime persists domain rejections even for very large integers. Preserve
    # the exact original stamp without using unbounded decimal conversion.
    if value is None:
        return None
    if type(value) is not int:
        raise InvalidError("invalid_transport_stamp")
    return value if 0 <= value <= MAX_OFFSET else hex(value)


def _parts(codec: Codec, items: tuple[Sample | Gap, ...]) -> Iterable[bytes]:
    total = 0
    for item in items:
        if type(item) is Gap:
            yield codec.encode(item)
            continue
        if type(item) is not Sample or type(item.source) is not Source:
            raise InvalidError("invalid_input")
        if type(item.content) is not bytes or len(item.content) > MAX_BYTES:
            raise InvalidError("invalid_transport_payload")
        total += len(item.content)
        if total > MAX_BYTES:
            raise InvalidError("batch_input_too_large")
        yield codec.encode((item.source, _stamp(item.sequence), _stamp(item.sampled_ms)))
        yield item.content


@dataclass(frozen=True, slots=True)
class Request:
    key: UUID
    fingerprint: bytes

    def checksum(self, results: tuple[bytes, ...]) -> bytes:
        return _digest((self.key.bytes, self.fingerprint, *results))


def identify(codec: Codec, request_id: UUID, items: tuple[Sample | Gap, ...]) -> Request:
    if type(request_id) is not UUID or not request_id.int:
        raise ValueError("request_id must be a non-nil UUID")
    if type(items) is not tuple or not 1 <= len(items) <= 32:
        raise InvalidError("invalid_batch")
    return Request(request_id, _digest(_parts(codec, items)))


class RequestStore(PostgreSQLStore):
    """Private to one Client. Its lock serializes request selection and Runtime calls."""

    pending: Request | None = None

    def lookup(self, request: Request, size: int, offset: int) -> tuple[int, bytes] | None:
        try:
            row = self._db.execute(
                """SELECT t.n, r.fingerprint, r.first_n, r.last_n, r.checksum
                     FROM blind_fate_store_tip t
                     LEFT JOIN blind_fate_store_request r ON r.stream_id = t.id AND r.request_id = %s
                    WHERE t.id = %s AND t.stream = %s AND t.identity = %s""",
                (request.key, *self._stream),
                binary=True,
            ).fetchone()
        except psycopg.Error:
            raise StorageError("journal_read") from None
        if row is None or row[0] < offset:
            raise FormatError("inconsistent_tip")
        tip, fingerprint, first, last, checksum = row
        if fingerprint is None:
            # Do not evaluate state-dependent rules on a known-stale worker.
            # The final transaction still needs its CAS for races after lookup.
            if tip != offset:
                raise StaleWriterError("commit_conflict")
            return None
        if fingerprint != request.fingerprint:
            raise ValueError("request_id already used for different input")
        if first < 1 or last - first + 1 != size or last > tip:
            raise FormatError("invalid_position")
        if last > offset:
            raise StaleWriterError("commit_conflict")
        return last, checksum

    def _receipt(self, results: tuple[bytes, ...]) -> tuple[UUID, bytes, bytes]:
        request = self.pending
        if request is None:
            raise StorageError("invalid_batch")
        return request.key, request.fingerprint, request.checksum(results)
