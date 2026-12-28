"""Initialize a dedicated PostgreSQL schema once. Never repair or migrate on open."""

from pathlib import Path

import psycopg
from blind_fate.runtime import FormatError, StorageError

_FORMAT = 6
MAX_BYTES = 64 * 1024 * 1024
MAX_OFFSET = 2**63 - 1
_TABLES = (
    "blind_fate_store_meta",
    "blind_fate_store_tip",
    "blind_fate_store_log",
    "blind_fate_store_request",
)

_DDL = (
    """CREATE TABLE blind_fate_store_meta (
        id SMALLINT PRIMARY KEY CHECK (id = 1),
        format INTEGER NOT NULL
    )""",
    """CREATE TABLE blind_fate_store_tip (
        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        stream TEXT COLLATE "C" UNIQUE NOT NULL CHECK (octet_length(stream) BETWEEN 1 AND 1024),
        identity BYTEA NOT NULL CHECK (octet_length(identity) > 0),
        n BIGINT NOT NULL DEFAULT 0 CHECK (n >= 0),
        snapshot BYTEA,
        revision BYTEA,
        seal BYTEA,
        CHECK ((n = 0) = (seal IS NULL)),
        CHECK (revision IS NULL OR (n > 0 AND octet_length(revision) BETWEEN 1 AND 1024)),
        CHECK (octet_length(seal) = 32),
        CHECK ((n = 0) = (snapshot IS NULL)),
        CHECK (octet_length(snapshot) BETWEEN 1 AND 67108864)
    )""",
    """CREATE TABLE blind_fate_store_log (
        stream_id BIGINT NOT NULL REFERENCES blind_fate_store_tip(id),
        n BIGINT NOT NULL CHECK (n > 0),
        body BYTEA NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 67108864),
        digest BYTEA NOT NULL CHECK (octet_length(digest) = 32),
        request_id UUID,
        PRIMARY KEY (stream_id, n)
    )""",
    """CREATE TABLE blind_fate_store_request (
        stream_id BIGINT NOT NULL,
        request_id UUID NOT NULL CHECK (request_id <> '00000000-0000-0000-0000-000000000000'),
        fingerprint BYTEA NOT NULL CHECK (octet_length(fingerprint) = 32),
        checksum BYTEA NOT NULL CHECK (octet_length(checksum) = 32),
        first_n BIGINT NOT NULL,
        last_n BIGINT NOT NULL CHECK (last_n - first_n BETWEEN 0 AND 31),
        PRIMARY KEY (stream_id, request_id),
        FOREIGN KEY (stream_id, first_n) REFERENCES blind_fate_store_log(stream_id, n),
        FOREIGN KEY (stream_id, last_n) REFERENCES blind_fate_store_log(stream_id, n)
    )""",
    # A client batch links its first row back to its receipt. All three
    # references are checked at the end of the same data-modifying statement.
    """ALTER TABLE blind_fate_store_log ADD CONSTRAINT blind_fate_store_log_request_fk
        FOREIGN KEY (stream_id, request_id) REFERENCES blind_fate_store_request(stream_id, request_id)""",
    # No trigger runs on the append path. A live writer need not rescan the
    # entire prefix on every commit merely to exclude ordinary SQL mutations.
    """CREATE FUNCTION blind_fate_store_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'blind_fate_store_log is append-only' USING ERRCODE = '23514';
        END
    $$""",
    """CREATE TRIGGER blind_fate_store_immutable
        BEFORE UPDATE OR DELETE OR TRUNCATE ON blind_fate_store_log
        FOR EACH STATEMENT EXECUTE FUNCTION blind_fate_store_immutable()""",
)


def check_dsn(dsn: str) -> None:
    if type(dsn) is not str or not dsn.strip():
        raise ValueError("dsn must be a non-empty string")


def stream_name(path: Path) -> str:
    """Use a portable, case-sensitive logical path, never the local working directory."""
    if not isinstance(path, Path) or path.anchor or not path.parts:
        raise StorageError("invalid_configuration")
    name = path.as_posix()
    if ".." in path.parts or not name.strip() or any(char in name for char in ("\\", ":", "\x00")):
        raise StorageError("invalid_configuration")
    try:
        size = len(name.encode("utf-8"))
    except UnicodeEncodeError:
        raise StorageError("invalid_configuration") from None
    if size > 1024:
        raise StorageError("invalid_configuration")
    return name


def _configure(db: psycopg.Connection) -> None:
    if db.info.server_version < 170000:  # MERGE ... RETURNING requires PostgreSQL 17.
        raise FormatError("unsupported_journal")
    # Require a single existing, dedicated schema. Checking current_schema()
    # alone cannot distinguish the intended target from a search_path fallback.
    settings = db.execute(
        """SELECT current_setting('fsync'), current_setting('synchronous_commit')
            WHERE current_schema() NOT IN ('public', 'pg_catalog', 'information_schema')
              AND current_setting('search_path') IN (
                  quote_ident(current_schema()), '"' || replace(current_schema(), '"', '""') || '"'
              )
              AND current_setting('server_encoding') = 'UTF8'
              AND current_setting('session_replication_role') <> 'replica'
              AND current_setting('client_encoding') = 'UTF8'"""
    ).fetchone()
    if not settings:
        raise StorageError("journal_open")
    if settings[0] != "on" or settings[1] == "off":
        raise StorageError("durability_unavailable")


def _exists(db: psycopg.Connection) -> bool:
    rows = db.execute(
        """SELECT relkind, relpersistence, relrowsecurity, relhasrules
             FROM pg_catalog.pg_class
            WHERE relnamespace = (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = current_schema())
              AND relname = ANY(%s)""",
        (list(_TABLES),),
    ).fetchall()
    if not rows:
        return False
    if len(rows) != len(_TABLES) or any(row != ("r", "p", False, False) for row in rows):
        raise FormatError("unsupported_journal")
    return True


def _bootstrap(db: psycopg.Connection) -> None:
    if not _exists(db):
        # A fresh READ COMMITTED statement sees DDL committed by the first opener.
        db.execute("SELECT pg_advisory_xact_lock(hashtext(current_schema()), hashtext('blind_fate_store'))")
        if not _exists(db):
            for command in _DDL:
                db.execute(command)
            db.execute("INSERT INTO blind_fate_store_meta VALUES (1, %s)", (_FORMAT,))
    # A partial restore can have the right rows and version while still
    # missing post-data constraints. Verify the append guard and the actual
    # FK column mappings, not the names chosen for individual constraints.
    rows = db.execute(
        """SELECT id, format FROM blind_fate_store_meta
            WHERE EXISTS (
                SELECT FROM pg_catalog.pg_trigger
                 WHERE tgrelid = 'blind_fate_store_log'::regclass
                   AND tgname = 'blind_fate_store_immutable' AND tgenabled IN ('O', 'A')
                   AND tgfoid = to_regprocedure('blind_fate_store_immutable()')
                   AND tgtype = 58  -- BEFORE UPDATE OR DELETE OR TRUNCATE, statement level
                   AND tgqual IS NULL AND tgattr = ''::int2vector
            ) AND NOT EXISTS (
                VALUES ('blind_fate_store_meta'::regclass, 'p'::"char", '{1}'::smallint[]),
                       ('blind_fate_store_tip', 'p', '{1}'),
                       ('blind_fate_store_tip', 'u', '{2}'),
                       ('blind_fate_store_log', 'p', '{1,2}'),
                       ('blind_fate_store_request', 'p', '{1,2}')
                EXCEPT
                SELECT conrelid, contype, conkey FROM pg_catalog.pg_constraint
                 WHERE conrelid IN ('blind_fate_store_meta'::regclass, 'blind_fate_store_tip'::regclass,
                                    'blind_fate_store_log'::regclass, 'blind_fate_store_request'::regclass)
                   AND contype IN ('p', 'u') AND convalidated AND NOT condeferrable
            ) AND NOT EXISTS (
                VALUES ('blind_fate_store_log'::regclass, '{1}'::smallint[],
                        'blind_fate_store_tip'::regclass, '{1}'::smallint[]),
                       ('blind_fate_store_log', '{1,5}', 'blind_fate_store_request', '{1,2}'),
                       ('blind_fate_store_request', '{1,5}', 'blind_fate_store_log', '{1,2}'),
                       ('blind_fate_store_request', '{1,6}', 'blind_fate_store_log', '{1,2}')
                EXCEPT
                SELECT conrelid, conkey, confrelid, confkey FROM pg_catalog.pg_constraint c
                 WHERE conrelid IN ('blind_fate_store_log'::regclass, 'blind_fate_store_request'::regclass)
                   AND contype = 'f' AND convalidated AND NOT condeferrable
                   AND confupdtype = 'a' AND confdeltype = 'a'
                   AND NOT EXISTS (
                       SELECT FROM pg_catalog.pg_trigger
                        WHERE tgconstraint = c.oid AND tgenabled NOT IN ('O', 'A')
                   )
            )"""
    ).fetchall()
    if rows != [(1, _FORMAT)]:
        raise FormatError("unsupported_journal")


def bind(db: psycopg.Connection, stream: str, identity: bytes) -> int:
    db.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
    with db.transaction():
        _configure(db)
        _bootstrap(db)
        select = "SELECT id, identity FROM blind_fate_store_tip WHERE stream = %s"
        row = db.execute(select, (stream,), binary=True).fetchone()
        if not row:
            # Reserve an id only for a new stream. In a race a subsequent
            # READ COMMITTED statement sees the other opener's committed row.
            db.execute(
                """INSERT INTO blind_fate_store_tip (stream, identity)
                   VALUES (%s, %s) ON CONFLICT (stream) DO NOTHING""",
                (stream, identity),
            )
            row = db.execute(select, (stream,), binary=True).fetchone()
        if not row or row[1] != identity:
            raise FormatError("config_mismatch")
        return int(row[0])
