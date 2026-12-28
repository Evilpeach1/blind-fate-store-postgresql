"""Compare two offline Blind Fate PostgreSQL format 6 copies without replay.

Set SOURCE_DB and RESTORE_DB to complete libpq DSNs, each with a database
and one dedicated schema (e.g. options='-c search_path=counter_demo').
Keep both copies idle. Exit 0 for equal data, 1 for a difference, 2 for an
invalid store, connection or configuration. Stored digests are compared as bytes.
This checks row equality and the unique logical keys needed for its joins. It
does not verify the complete schema, constraints, triggers or source authenticity.
"""

import argparse
import os
import sys
from typing import LiteralString

import psycopg
from psycopg.conninfo import conninfo_to_dict

# The first two columns are the logical location. Never compare sequence IDs.
_QUERIES: dict[str, LiteralString] = {
    "blind_fate_store_log": """
        SELECT t.stream, l.n, l.body, l.digest, l.request_id
        FROM blind_fate_store_log l LEFT JOIN blind_fate_store_tip t ON t.id = l.stream_id
        ORDER BY t.stream, l.n""",
    "blind_fate_store_request": """
        SELECT t.stream, r.first_n, r.last_n, r.request_id, r.fingerprint, r.checksum
        FROM blind_fate_store_request r LEFT JOIN blind_fate_store_tip t ON t.id = r.stream_id
        ORDER BY t.stream, r.first_n, r.request_id""",
    "blind_fate_store_tip": """
        SELECT stream, n, identity, snapshot, revision, seal
        FROM blind_fate_store_tip ORDER BY stream""",
}


class _StoreError(Exception):
    """Only fixed, safe diagnostics may leave the verifier."""


def _dsn(name: str) -> str:
    dsn = os.environ.get(name, "")
    params = conninfo_to_dict(dsn)
    if not params.get("dbname") or not params.get("options"):
        raise _StoreError(f"{name} requires a database and explicit search_path")
    return dsn


def _check(db: psycopg.Connection, name: str) -> tuple[int, int, int]:
    db.read_only = True
    db.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    # Reject unresolved names even if PostgreSQL would quietly skip them.
    row = db.execute(
        """SELECT current_schema() FROM pg_catalog.pg_settings
           WHERE name = 'search_path' AND source = 'client'
             AND pg_catalog.parse_ident(setting) = ARRAY[current_schema()::text]
             AND current_schema() NOT IN ('public', 'information_schema')
             AND left(current_schema(), 3) <> 'pg_'
             AND current_setting('server_encoding') = 'UTF8'
             AND current_setting('client_encoding') = 'UTF8'"""
    ).fetchone()
    if not row:
        raise _StoreError(f"{name} requires one dedicated schema and UTF8")
    for table in ("blind_fate_store_meta", *_QUERIES):
        if not db.execute(
            """SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
               WHERE s.nspname = current_schema() AND c.relname = %s AND c.relkind = 'r'
                 AND c.relpersistence = 'p' AND NOT c.relrowsecurity
                 AND NOT EXISTS (SELECT FROM pg_catalog.pg_rewrite WHERE ev_class = c.oid)""",
            (table,),
        ).fetchone():
            raise _StoreError(f"{name} missing or unsupported table {table}")
    if db.execute(
        """SELECT 1
             FROM pg_catalog.pg_inherits i
            WHERE i.inhparent IN (
                      SELECT c.oid FROM pg_catalog.pg_class c
                       WHERE c.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace
                                                WHERE nspname = current_schema())
                         AND c.relname = ANY(%s)
                  )
               OR i.inhrelid IN (
                      SELECT c.oid FROM pg_catalog.pg_class c
                       WHERE c.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace
                                                WHERE nspname = current_schema())
                         AND c.relname = ANY(%s)
                  )
            LIMIT 1""",
        (list(("blind_fate_store_meta", *_QUERIES)), list(("blind_fate_store_meta", *_QUERIES))),
    ).fetchone():
        raise _StoreError(f"{name} unsupported table inheritance")
    if not db.execute(
        """SELECT 1
             FROM pg_catalog.pg_constraint c
             JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
             JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attname = 'stream'
            WHERE t.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace
                                     WHERE nspname = current_schema())
              AND t.relname = 'blind_fate_store_tip'
              AND c.contype = 'u' AND c.convalidated AND NOT c.condeferrable
              AND c.conkey = ARRAY[a.attnum]::smallint[]"""
    ).fetchone():
        raise _StoreError(f"{name} requires a unique stream key on blind_fate_store_tip")
    if not db.execute(
        """SELECT 1
             FROM pg_catalog.pg_constraint c
             JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
             JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attname = 'id'
            WHERE t.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace
                                     WHERE nspname = current_schema())
              AND t.relname = 'blind_fate_store_tip'
              AND c.contype IN ('p', 'u') AND c.convalidated AND NOT c.condeferrable
              AND c.conkey = ARRAY[a.attnum]::smallint[]"""
    ).fetchone():
        raise _StoreError(f"{name} requires a unique id key on blind_fate_store_tip")
    meta = db.execute("SELECT count(*), min(id), min(format) FROM blind_fate_store_meta").fetchone()
    if meta != (1, 1, 6):
        raise _StoreError(f"{name} invalid blind_fate_store_meta (expected format 6)")
    identity = db.execute(
        """SELECT system_identifier,
                  (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()),
                  (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = current_schema())
             FROM pg_catalog.pg_control_system()"""
    ).fetchone()
    # Exact target identity is cluster system_identifier plus database and schema OIDs.
    # Host aliases and ports are endpoint details, not the identity of stored data.
    if not identity or any(value is None for value in identity):
        raise _StoreError(f"{name} cannot establish exact server and schema identity")
    return int(identity[0]), int(identity[1]), int(identity[2])


def _difference(
    source: psycopg.Connection, restored: psycopg.Connection, table: str
) -> tuple[str, int] | None:
    with source.cursor("backup", binary=True) as left, restored.cursor("backup", binary=True) as right:
        left.execute(_QUERIES[table])
        right.execute(_QUERIES[table])
        while True:
            a, b = left.fetchone(), right.fetchone()
            if a is None and b is None:
                return None
            if (a and a[0] is None) or (b and b[0] is None):
                raise _StoreError(f"{table} orphaned stream reference")
            if a != b:
                return min((row[0], row[1]) for row in (a, b) if row is not None)
            # Release both bytea values before fetching another pair.
            del a, b


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    _, unknown = parser.parse_known_args(argv)
    if unknown:
        parser.error("supply DSNs only via SOURCE_DB and RESTORE_DB")
    stage = "connection"
    differences: list[tuple[str, bool, int, str]] = []
    try:
        source_dsn, restore_dsn = _dsn("SOURCE_DB"), _dsn("RESTORE_DB")
        with psycopg.connect(source_dsn) as source, psycopg.connect(restore_dsn) as restored:
            stage = "SOURCE_DB search_path or metadata"
            original = _check(source, "SOURCE_DB")
            stage = "RESTORE_DB search_path or metadata"
            if original == _check(restored, "RESTORE_DB"):
                raise _StoreError("SOURCE_DB and RESTORE_DB must select separate copies")
            for stage in _QUERIES:
                key = _difference(source, restored, stage)
                if key is not None:
                    # An older tip must not mask the first missing log or receipt.
                    stream, offset = key
                    differences.append((stream, stage == "blind_fate_store_tip", offset, stage))
    except _StoreError as exc:
        print(exc, file=sys.stderr)
        return 2
    except (psycopg.Error, UnicodeError) as exc:
        code = exc.sqlstate if isinstance(exc, psycopg.Error) else None
        print(f"{stage} failed ({code or type(exc).__name__})", file=sys.stderr)
        return 2
    if differences:
        stream, _, offset, table = min(differences)
        print(f"Mismatch {table} stream={stream!r} offset={offset}", file=sys.stderr)
        return 1
    print("OK format 6 data match")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
