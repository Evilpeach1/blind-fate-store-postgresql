"""One SQL snapshot per operation. No cursor or transaction crosses a Python yield."""

from hashlib import sha256
from typing import NamedTuple
from uuid import UUID

import psycopg
from blind_fate.runtime import FormatError, StaleWriterError, StorageError

from ._audit import Tip

type Receipt = tuple[UUID | None, bytes | None, bytes | None]
type Row = tuple[int, bytes, UUID | None, bytes, bytes | None]
MAX_PAGE_ROWS = 256
MAX_PAGE_BYTES = 4 * 1024 * 1024


class Stream(NamedTuple):
    """A generated database id alone is not a stable logical stream binding."""

    id: int
    name: str
    identity: bytes


# Do not group by or copy a potentially large snapshot for every log row.
_CHECKPOINT = """
    SELECT t.n, t.snapshot, t.revision, tail.digest, t.seal, bounds.total, bounds.first, bounds.last
      FROM blind_fate_store_tip t
      LEFT JOIN blind_fate_store_log tail ON tail.stream_id = t.id AND tail.n = t.n
      CROSS JOIN LATERAL (
          SELECT count(*), min(n), max(n) FROM blind_fate_store_log WHERE stream_id = t.id
      ) AS bounds(total, first, last)
     WHERE t.id = %s AND t.stream = %s AND t.identity = %s
"""

# Range first, then byte limit. A single large legal record gets its own page.
# For a partial read, fetch the preceding link once in this same SQL snapshot.
_PAGE = f"""
    SELECT n, body, request_id, digest,
           CASE WHEN n = %(first)s AND %(anchor)s > 0
                THEN (SELECT digest FROM blind_fate_store_log
                       WHERE stream_id = %(id)s AND n = %(anchor)s) END
      FROM (
        SELECT n, body, request_id, digest,
               sum(octet_length(body)) OVER (ORDER BY n ROWS UNBOUNDED PRECEDING) AS used
          FROM blind_fate_store_log
         WHERE stream_id = %(id)s AND n >= %(first)s AND n <= %(last)s
           AND EXISTS (SELECT FROM blind_fate_store_tip
                        WHERE id = %(id)s AND stream = %(name)s AND identity = %(identity)b)
    ) AS page
     WHERE used <= {MAX_PAGE_BYTES} OR n = %(first)s
     ORDER BY n
"""

# Only a successful CAS produces rows. Compare RETURNING values to the
# original input on the server, not just the affected counts. A BEFORE
# trigger can silently replace values or suppress part of a batch.
_APPEND = """
    WITH advanced AS (
        UPDATE blind_fate_store_tip
           SET n = n + %(count)s, snapshot = %(snapshot)b, revision = %(revision)b, seal = %(seal)b
         WHERE id = %(id)s AND stream = %(name)s AND identity = %(identity)b AND n = %(previous)s
           AND seal IS NOT DISTINCT FROM %(base)b::bytea
           AND revision IS NOT DISTINCT FROM %(prior_revision)b::bytea
           AND sha256(snapshot) IS NOT DISTINCT FROM %(prior_snapshot)b::bytea
         RETURNING id, n, (id = %(id)s AND stream = %(name)s AND identity = %(identity)b
                       AND snapshot = %(snapshot)b
                       AND revision IS NOT DISTINCT FROM %(revision)b::bytea AND seal = %(seal)b) AS intact
    ), expected AS (
        SELECT advanced.id AS stream_id, %(previous)s + batch.ordinality AS n, batch.body, batch.digest,
               CASE WHEN batch.ordinality = 1 THEN %(key)s::uuid END AS request_id
          FROM advanced CROSS JOIN unnest(%(results)b::bytea[], %(chain)b::bytea[])
               WITH ORDINALITY AS batch(body, digest, ordinality)
    ), appended AS (
        -- Insert only. MERGE RETURNING compares each source/target pair
        -- without copying the batch into two materialized result sets.
        MERGE INTO blind_fate_store_log AS a USING expected AS e ON FALSE
        WHEN NOT MATCHED THEN INSERT (stream_id, n, body, digest, request_id)
            VALUES (e.stream_id, e.n, e.body, e.digest, e.request_id)
        RETURNING (a.stream_id = e.stream_id AND a.n = e.n AND a.body = e.body AND a.digest = e.digest
               AND a.request_id IS NOT DISTINCT FROM e.request_id) AS intact
    ), receipted AS (
        INSERT INTO blind_fate_store_request (stream_id, request_id, fingerprint, checksum, first_n, last_n)
        SELECT id, %(key)s::uuid, %(fingerprint)b::bytea, %(checksum)b::bytea, %(previous)s::bigint + 1, n
          FROM advanced WHERE %(key)s::uuid IS NOT NULL
        RETURNING (stream_id = %(id)s AND request_id = %(key)s::uuid AND fingerprint = %(fingerprint)b
               AND checksum = %(checksum)b AND first_n = %(previous)s::bigint + 1
               AND last_n = %(previous)s::bigint + %(count)s) AS intact
    )
    SELECT (SELECT n FROM advanced), (SELECT intact FROM advanced), count(*), (SELECT intact FROM receipted)
      FROM appended WHERE intact
"""


def checkpoint(db: psycopg.Connection, stream: Stream) -> Tip:
    row = db.execute(_CHECKPOINT, stream, binary=True).fetchone()
    if not row:
        raise FormatError("inconsistent_tip")
    position, snapshot, revision, digest, seal, total, first, last = row
    if position != total or position != (last or 0) or (position == 0) != (snapshot is None):
        raise FormatError("inconsistent_tip")
    if not position:
        return Tip.empty(stream.identity)
    if first != 1 or digest is None:
        raise FormatError("journal_gap")
    tip = Tip(position, snapshot, revision, digest, seal)
    tip.verify()
    return tip


def page(db: psycopg.Connection, stream: Stream, after: int, through: int, *, anchor: int) -> list[Row]:
    params = {
        **stream._asdict(),
        "first": after + 1,
        "last": min(through, after + MAX_PAGE_ROWS),
        "anchor": anchor,
    }
    with db.cursor(binary=True) as cursor:
        cursor.execute(_PAGE, params)
        return [(n, body, key, digest, previous) for n, body, key, digest, previous in cursor]


def append(
    db: psycopg.Connection,
    stream: Stream,
    base: Tip,
    revision: bytes | None,
    results: tuple[bytes, ...],
    snapshot: bytes,
    receipt: Receipt,
) -> tuple[Tip, list[bytes]]:
    key, fingerprint, checksum = receipt
    tip, chain = base.append(results, snapshot, revision, key)
    params = {
        **stream._asdict(),
        "previous": base.offset,
        "base": base.seal,
        "prior_revision": base.revision,
        "prior_snapshot": sha256(base.snapshot).digest() if base.snapshot is not None else None,
        "snapshot": snapshot,
        "revision": revision,
        "seal": tip.seal,
        "count": len(results),
        "results": list(results),
        "chain": chain,
        "key": key,
        "fingerprint": fingerprint,
        "checksum": checksum,
    }
    with db.transaction():
        row = db.execute(_APPEND, params).fetchone()
        if row == (None, None, 0, None):
            raise StaleWriterError("commit_conflict")
        if row != (tip.offset, True, len(results), True if key is not None else None):
            raise StorageError("unexpected_journal_changes")
    return tip, chain
