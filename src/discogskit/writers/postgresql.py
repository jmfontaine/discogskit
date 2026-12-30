"""PostgreSQL writer: DDL generation, ADBC ingest, index building.

Uses two PostgreSQL client libraries for different purposes:

- **ADBC** (``adbc_driver_postgresql``): bulk data writes via ``adbc_ingest``, which uses the COPY protocol under the
  hood and accepts Arrow RecordBatches directly — the fastest path from Arrow to PostgreSQL, avoiding row-by-row
  serialization.

- **psycopg**: DDL operations (CREATE TABLE, CREATE INDEX) because ADBC's DBAPI layer doesn't support arbitrary SQL
  well.

Tables are created bare (no PK, no FK, no indexes) and constraints are added AFTER bulk load. This is a standard
PostgreSQL bulk-loading optimization: inserting into indexed tables triggers per-row index maintenance, which is far
slower than building indexes once after all data is loaded.

UNLOGGED tables skip WAL (Write-Ahead Log) writes for ~2x speedup on parse+load. The tradeoff: tables remain unlogged
permanently — data is not recovered after a crash unless the user converts them back with
``ALTER TABLE … SET LOGGED``. This is acceptable for imports where the source .xml.gz is the durable copy and can be
re-loaded quickly.
"""

from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed, wait
from contextlib import suppress
from threading import Event, Lock, Thread
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

import psycopg
import pyarrow as pa
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from discogskit._console import status
from discogskit.writers import OutputExistsError

if TYPE_CHECKING:
    from collections.abc import Callable

    from adbc_driver_postgresql.dbapi import Connection

    from discogskit.entities import EntityDef

# ------------------------------------------------------------------------------------------------------------------------
# Arrow → PostgreSQL DDL generation
#
# DDL is generated from the Arrow schemas (defined in entity modules) so that column types and nullability stay in sync
# with the parsing code. The Arrow schemas are the single source of truth.
# ------------------------------------------------------------------------------------------------------------------------

_ARROW_TO_PG: dict[pa.DataType, sql.SQL] = {
    pa.bool_(): sql.SQL("BOOLEAN"),
    pa.int32(): sql.SQL("INTEGER"),
    pa.int64(): sql.SQL("BIGINT"),
    pa.utf8(): sql.SQL("TEXT"),
}


def _arrow_to_pg_type(arrow_type: pa.DataType) -> sql.Composable:
    if isinstance(arrow_type, pa.ListType):
        inner = _ARROW_TO_PG.get(arrow_type.value_type)
        if inner is None:
            raise ValueError(f"Unsupported list value type: {arrow_type.value_type}")
        return inner + sql.SQL("[]")
    pg = _ARROW_TO_PG.get(arrow_type)
    if pg is None:
        raise ValueError(f"Unsupported Arrow type: {arrow_type}")
    return pg


def generate_ddl(
    table_name: str,
    schema: pa.Schema,
    *,
    final_name: str | None = None,
    unlogged: bool = False,
) -> sql.Composed:
    """Generate CREATE TABLE DDL from an Arrow schema."""
    prefix = sql.SQL("CREATE UNLOGGED TABLE") if unlogged else sql.SQL("CREATE TABLE")
    col_defs: list[sql.Composable] = []
    for field in schema:
        pg_type = _arrow_to_pg_type(field.type)
        col: sql.Composable = sql.Identifier(field.name) + sql.SQL(" ") + pg_type
        if not field.nullable:
            # PostgreSQL 18 records NOT NULL names, including the staging
            # table's name unless we supply the final one here.
            if final_name is not None:
                col += sql.SQL(" CONSTRAINT {}").format(
                    sql.Identifier(f"{final_name}_{field.name}_not_null")
                )
            col += sql.SQL(" NOT NULL")
        col_defs.append(col)
    return sql.SQL("{} {} (\n    {}\n)").format(
        prefix,
        sql.Identifier(table_name),
        sql.SQL(",\n    ").join(col_defs),
    )


def _primary_key_ddl(table_name: str) -> sql.Composed:
    """ALTER TABLE adding the root table's primary key on ``id``, run after the bulk load."""
    return sql.SQL("ALTER TABLE {} ADD PRIMARY KEY ({})").format(
        sql.Identifier(table_name), sql.Identifier("id")
    )


def _index_ddl(table_name: str, column: str) -> sql.Composed:
    """CREATE INDEX on a child table's link column, run after the bulk load."""
    return sql.SQL("CREATE INDEX ON {} ({})").format(
        sql.Identifier(table_name), sql.Identifier(column)
    )


def _foreign_key_ddl(table_name: str, column: str, ref_table: str) -> sql.Composed:
    """ALTER TABLE adding a child table's foreign key to its root table's ``id``, run after the indexes."""
    return sql.SQL("ALTER TABLE {} ADD FOREIGN KEY ({}) REFERENCES {}({})").format(
        sql.Identifier(table_name),
        sql.Identifier(column),
        sql.Identifier(ref_table),
        sql.Identifier("id"),
    )


# ------------------------------------------------------------------------------------------------------------------------
# Table group splitting (for multi-writer parallelism)
#
# When using multiple write workers, each worker gets its own ADBC connection and a subset of tables to flush
# concurrently. Naive round-robin distributes tables without regard for cost; instead we use profiled flush weights
# (TABLE_WEIGHTS in entity modules) and greedy bin-packing: sort tables heaviest-first, assign each to the lightest
# group. The weights are stable across runs because the Discogs data distribution is consistent.
# ------------------------------------------------------------------------------------------------------------------------


def _split_table_groups(n: int, entity: EntityDef) -> list[list[str]]:
    """Distribute tables across n groups, balanced by profiled flush weight."""
    sorted_tables = sorted(
        entity.table_order,
        key=lambda t: entity.table_weights.get(t, 0),
        reverse=True,
    )
    groups: list[list[str]] = [[] for _ in range(n)]
    group_weights = [0.0] * n
    for tname in sorted_tables:
        lightest = min(range(n), key=lambda i: group_weights[i])
        groups[lightest].append(tname)
        group_weights[lightest] += entity.table_weights.get(tname, 0)
    return groups


# ------------------------------------------------------------------------------------------------------------------------
# ADBC flush helpers
# ------------------------------------------------------------------------------------------------------------------------


def _flush_group(
    adbc_conn,
    tables: dict[str, pa.RecordBatch],
    schemas: dict[str, pa.Schema],
    names: dict[str, str],
) -> dict[str, float]:
    """Flush a subset of tables. Returns per-table flush time plus ``"_commit"``."""
    timings: dict[str, float] = {}
    with adbc_conn.cursor() as cur:
        for table_name, batch in tables.items():
            t0 = time.perf_counter()
            if batch.num_rows:
                reader = pa.RecordBatchReader.from_batches(schemas[table_name], [batch])
                cur.adbc_ingest(names[table_name], reader, mode="append")
            timings[table_name] = time.perf_counter() - t0
    t_commit = time.perf_counter()
    adbc_conn.commit()
    timings["_commit"] = time.perf_counter() - t_commit
    return timings


# ------------------------------------------------------------------------------------------------------------------------
# Client encoding
#
# ADBC sends Arrow's UTF-8 bytes as they are, whatever the session's client_encoding: with LATIN1, the server would
# convert "Björk" from Latin-1 and store "BjÃ¶rk" without an error. So __init__ sets client_encoding in the DSN every
# connection uses, where it wins over PGCLIENTENCODING, libpq ``options``, PGOPTIONS and role or database defaults, and
# each write connection is checked once open, since a connection pooler or a login trigger can still change it.
# ------------------------------------------------------------------------------------------------------------------------


def _open_write_connection(dsn: str) -> Connection:
    """Open an ADBC connection. Raises ``ValueError`` if its session isn't in UTF-8."""
    import adbc_driver_postgresql.dbapi as adbc_pg

    conn = adbc_pg.connect(dsn)
    try:
        with conn.cursor() as cur:
            # Not current_setting(), which can also spell UTF-8 "UNICODE".
            cur.execute("SELECT pg_client_encoding()::text")
            row = cur.fetchone()
        # Don't hold the query's snapshot until the first write.
        conn.rollback()
        encoding = row[0] if row else None
        if encoding != "UTF8":
            raise ValueError(
                f"Can't write to PostgreSQL: a write connection's client_encoding is {encoding}, not UTF8, which "
                "could corrupt non-ASCII text. discogskit asks for UTF8 when it connects, so something changed it "
                "afterwards, such as a connection pooler or a login event trigger. Connect to the server directly, or "
                "stop it from setting client_encoding. Tables this run hasn't loaded yet are unchanged."
            )
    except BaseException:
        # Report the check's error, not a failure to close.
        with suppress(Exception):
            conn.close()
        raise
    return conn


# ------------------------------------------------------------------------------------------------------------------------
# Parallel index creation
#
# Each index builds on its own connection in a worker thread. Worker threads never see KeyboardInterrupt, and leaving a
# ``with ThreadPoolExecutor`` block waits for every queued task, so one failed CREATE INDEX or a Ctrl+C would still build
# every remaining index before reporting. Instead, the first error or interrupt drops the queued tasks, cancels the
# running statements on the server, and waits for them to stop before re-raising.
# ------------------------------------------------------------------------------------------------------------------------

# Seconds between cancel requests while aborted index builds stop. The server ignores a cancel that reaches a
# connection before its CREATE INDEX starts, so the request repeats until every build has stopped.
_CANCEL_INTERVAL = 0.5


def _create_indexes(dsn: str, tables: list[str], column: str, workers: int) -> None:
    """Index *column* on each of *tables*, *workers* at a time, each on its own connection."""
    aborted = False
    lock = Lock()
    running: set[psycopg.Connection] = set()

    def create(table: str) -> None:
        conn = psycopg.connect(dsn, autocommit=True)
        try:
            with lock:
                if aborted:
                    return
                running.add(conn)
            conn.execute(_index_ddl(table, column))
        finally:
            # Under the lock, so the connection is never cancelled once closed.
            with lock:
                running.discard(conn)
            conn.close()

    executor = ThreadPoolExecutor(max_workers=workers)
    futures = []
    try:
        try:
            # Submitting is inside the handler: Ctrl+C here must also cancel the
            # tasks already running.
            for t in tables:
                futures.append(executor.submit(create, t))
            for f in as_completed(futures):
                f.result()
        except BaseException:
            executor.shutdown(wait=False, cancel_futures=True)
            with lock:
                aborted = True
            # wait() never counts a future cancelled off the queue as done.
            started = [f for f in futures if not f.cancelled()]
            while True:
                # A second Ctrl+C mustn't cut this short: a build the cancels
                # missed would run to the end, and the first error would be lost.
                try:
                    with lock:
                        for conn in running:
                            # Re-raise the original error, not a failed cancel.
                            with suppress(Exception):
                                conn.cancel_safe()
                    if not wait(started, timeout=_CANCEL_INTERVAL).not_done:
                        break
                except KeyboardInterrupt:
                    continue
            raise
    finally:
        executor.shutdown()


# ------------------------------------------------------------------------------------------------------------------------
# Schema targeting
#
# Without --pg-schema, every statement is unqualified and lands wherever the DSN's search_path resolves it (unchanged
# behavior). With --pg-schema, self._conn gets an explicit SET search_path so current_schema() and every unqualified
# statement on it resolve to the chosen schema; self._dsn is rewritten with the equivalent libpq ``options`` so every
# later connection (ADBC, including multi-writer, and the per-index connections finalize() opens) resolves the same
# way, with no changes needed to the statements themselves. __init__ verifies a fresh ADBC connection agrees with
# self._conn on current_schema() before any work starts: the schema name goes through a different parser (libpq's
# ``options`` splitting) there than in self._conn's SET, so an unquoted or unescaped name could silently resolve
# differently and land data in the wrong place.
# ------------------------------------------------------------------------------------------------------------------------


def _dsn_with_schema(dsn: str, schema: str) -> str:
    """Append ``-csearch_path=<schema>`` to the DSN's libpq ``options``, keeping existing ones.

    Without ``options`` in the DSN, the existing ones are ``PGOPTIONS``'s: libpq reads that variable only when the
    conninfo sets no ``options``, so setting them here would otherwise drop it.
    """
    ident = '"' + schema.replace('"', '""') + '"'
    opt = "-csearch_path=" + "".join(
        f"\\{ch}" if ch.isspace() or ch == "\\" else ch for ch in ident
    )
    params = conninfo_to_dict(dsn)
    existing = params["options"] if "options" in params else os.environ.get("PGOPTIONS")
    return make_conninfo(dsn, options=f"{existing} {opt}" if existing else opt)


# ------------------------------------------------------------------------------------------------------------------------
# PostgreSQLWriter
# ------------------------------------------------------------------------------------------------------------------------


class _Closeable(Protocol):
    def close(self) -> None: ...


# Seconds close() waits for each connection to close before abandoning it, so an unresponsive server (e.g. after
# Ctrl-C) can't block it forever.
_CLOSE_TIMEOUT = 5.0


def _close_with_timeout(
    conn: _Closeable, *, cleanup: Callable[[], None] | None = None
) -> None:
    """Bound both cleanup and close if the server stops responding."""

    def close() -> None:
        try:
            if cleanup is not None:
                cleanup()
        finally:
            conn.close()

    t = Thread(daemon=True, target=close)
    t.start()
    t.join(_CLOSE_TIMEOUT)
    if t.is_alive():
        status(
            "Close",
            f"gave up on a {type(conn).__name__} after {_CLOSE_TIMEOUT:.0f}s; "
            "it stays open until discogskit exits",
        )


def _cancel_quietly(conn) -> None:
    """Ask the server to cancel ``conn``'s running statement. Best effort: the interrupt is what gets reported."""
    with suppress(Exception):
        conn.adbc_cancel()


class PostgreSQLWriter:
    """Writer implementation for PostgreSQL via psycopg (DDL) and ADBC (ingest)."""

    def __init__(
        self,
        dsn: str,
        *,
        create_schema: bool = False,
        fk: bool = False,
        index_workers: int = 2,
        overwrite: bool = False,
        schema: str | None = None,
        unlogged: bool = False,
        write_workers: int = 1,
    ) -> None:
        # Checked before connecting: an unusable value would otherwise fail only in setup(), after decompressing and
        # splitting the dump, or be ignored.
        if create_schema and not schema:
            raise ValueError(
                "create_schema requires schema (--pg-create-schema requires --pg-schema)."
            )
        if write_workers < 1:
            raise ValueError(f"write_workers must be at least 1, got {write_workers}")
        self._fk = fk
        self._index_workers = index_workers
        self._overwrite = overwrite
        self._unlogged = unlogged
        self._write_workers = write_workers

        dsn = make_conninfo(dsn, client_encoding="UTF8")
        self._conn = psycopg.connect(dsn, autocommit=True)

        if schema is not None:
            try:
                exists = self._conn.execute(
                    "SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,)
                ).fetchone()
                if exists is None:
                    if not create_schema:
                        raise ValueError(
                            f"Schema {schema!r} does not exist. Create it first, "
                            "or pass --pg-create-schema to create it."
                        )
                    try:
                        self._conn.execute(
                            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
                        )
                    except psycopg.errors.InsufficientPrivilege as exc:
                        raise ValueError(
                            f"Can't create schema {schema!r}: {exc}. Grant CREATE "
                            "on the database to this role, or create the schema "
                            "yourself."
                        ) from None

                has_usage = self._conn.execute(
                    "SELECT has_schema_privilege(current_user, %s, 'USAGE')",
                    (schema,),
                ).fetchone()
                if not (has_usage and has_usage[0]):
                    raise ValueError(
                        f"Can't target schema {schema!r}: this role lacks USAGE "
                        "on it. Grant USAGE (and CREATE, to create tables) on "
                        "the schema to this role."
                    )

                self._conn.execute(
                    sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
                )
                ddl_row = self._conn.execute("SELECT current_schema()").fetchone()
                ddl_schema = ddl_row[0] if ddl_row else None
                if ddl_schema != schema:
                    raise ValueError(
                        f"Can't target schema {schema!r}: current_schema() "
                        f"resolved to {ddl_schema!r} instead."
                    )

                dsn = _dsn_with_schema(dsn, schema)
                check_conn = _open_write_connection(dsn)
                try:
                    with check_conn.cursor() as cur:
                        cur.execute("SELECT current_schema()")
                        adbc_row = cur.fetchone()
                        adbc_schema = adbc_row[0] if adbc_row else None
                finally:
                    check_conn.close()
                if adbc_schema != schema:
                    raise ValueError(
                        f"Can't target schema {schema!r}: PostgreSQL write "
                        f"connections resolved {adbc_schema!r} instead."
                    )
            except Exception:
                self._conn.close()
                raise

        self._dsn = dsn

        # ADBC connections + table groups + executor (set up lazily in setup())
        self._adbc_conn = None
        self._adbc_conns: list = []
        self._executor: ThreadPoolExecutor | None = None
        self._groups: list[list[str]] = []
        self._schemas: dict[str, pa.Schema] = {}
        self._table_names: dict[str, str] = {}
        self._staging_schema: str | None = None
        # cancel() only flags a request; this thread sends it, because libpq sends a cancel request over a new
        # connection to the server and waits for it with no deadline. Started last, once nothing above can fail.
        self._cancel_requested = Event()
        self._closing = False
        self._canceller = Thread(
            daemon=True,
            name="discogskit-pg-cancel",
            target=self._send_cancel_requests,
        )
        self._canceller.start()

    def _send_cancel_requests(self) -> None:
        """Run on ``self._canceller``: ask the server to cancel each write connection's statement per request."""
        while True:
            self._cancel_requested.wait()
            # Cleared before sending, so a request made while sending gets its own round.
            self._cancel_requested.clear()
            if self._closing:
                return
            for conn in [self._adbc_conn, *self._adbc_conns]:
                if conn is not None:
                    _cancel_quietly(conn)

    def _current_schema(self) -> str:
        """The schema unqualified CREATE TABLE lands in. Raises ValueError if search_path names no existing one."""
        row = self._conn.execute("SELECT current_schema()").fetchone()
        schema = row[0] if row else None
        if schema is None:
            raise ValueError(
                "No schema to create tables in: search_path names no existing schema"
            )
        return schema

    def _discard_staging(self) -> None:
        """A failed load may have committed whole chunks on several connections."""
        if self._staging_schema is None:
            return
        names = list(self._table_names.values())
        try:
            self._drop_tables(names, self._staging_schema)
        except (psycopg.Error, OutputExistsError) as exc:
            status(
                "Cleanup", f"Could not remove staging tables {', '.join(names)}: {exc}"
            )

    def _drop_tables(self, names: list[str], schema: str) -> None:
        """Drop only the named tables in this schema. Refuse any outside dependencies."""
        # One DROP for all tables: foreign keys between them don't block it, and
        # PostgreSQL lists every outside dependent.
        tables = sql.SQL(", ").join(sql.Identifier(schema, t) for t in names)
        try:
            self._conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(tables))
        except psycopg.errors.DependentObjectsStillExist as exc:
            detail = exc.diag.message_detail or ""
            dependents = "".join(f"\n  {line}" for line in detail.splitlines())
            raise OutputExistsError(
                f"Can't overwrite tables in schema {schema}: other objects "
                f"depend on them.{dependents}\n"
                "Drop or change those objects first, or load into another schema."
            ) from None

    def _publish(self, entity: EntityDef) -> None:
        """Replace all the entity's tables in one catalog transaction."""
        schema = self._staging_schema
        if schema is None:
            return
        with self._conn.transaction():
            self._drop_tables(entity.table_order, schema)
            existing = self._relations(schema)
            root = entity.table_order[0]
            for name, staged in self._table_names.items():
                self._conn.execute(
                    sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                        sql.Identifier(schema, staged), sql.Identifier(name)
                    )
                )
                # PostgreSQL follows table OIDs through a rename, but keeps the names
                # it gave the indexes and constraints when they were built.
                suffix = "pkey" if name == root else f"{entity.fk_column}_idx"
                # Like CREATE INDEX, add a number when another relation has that name.
                index = f"{name}_{suffix}"
                number = 0
                while index in existing:
                    number += 1
                    index = f"{name}_{suffix}{number}"
                self._conn.execute(
                    sql.SQL("ALTER INDEX {} RENAME TO {}").format(
                        sql.Identifier(schema, f"{staged}_{suffix}"),
                        sql.Identifier(index),
                    )
                )
                if self._fk and name != root:
                    self._conn.execute(
                        sql.SQL("ALTER TABLE {} RENAME CONSTRAINT {} TO {}").format(
                            sql.Identifier(schema, name),
                            sql.Identifier(f"{staged}_{entity.fk_column}_fkey"),
                            sql.Identifier(f"{name}_{entity.fk_column}_fkey"),
                        )
                    )
        self._staging_schema = None

    def _relations(self, schema: str) -> dict[str, str]:
        """Relation names and kinds, including tables the role can't read."""
        return dict(
            self._conn.execute(
                "SELECT c.relname, c.relkind FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s",
                (schema,),
            )
        )

    def cancel(self) -> None:
        """Ask the server to cancel any statement running on the write connections, e.g. a COPY waiting on a lock.

        ADBC cancels a statement on Ctrl+C only when it runs on the main thread, and writes run on the pipeline's
        writer thread, so the pipeline calls this instead. The cancelled write fails; ``close()`` still follows.
        Returns at once: the requests go out on a thread of their own, since one can wait on the server forever.
        """
        self._cancel_requested.set()

    def check(self, entity: EntityDef) -> None:
        """Raise ``OutputExistsError`` if any of ``entity``'s tables exists in the current schema and overwrite is
        off."""
        if self._overwrite:
            return
        # Only the current schema counts: a same-named table elsewhere on search_path is never ours.
        schema = self._current_schema()
        relations = self._relations(schema)
        conflict = {t for t in entity.table_order if relations.get(t) in ("p", "r")}
        if conflict:
            example = min(conflict)
            raise OutputExistsError(
                f"Tables already exist in schema {schema} "
                f"(e.g. {example}). Use --overwrite to replace them."
            )

    def setup(self, entity: EntityDef) -> None:
        """Open the ADBC connections and create the tables to write in the current schema."""
        # Unqualified CREATE TABLE lands in current_schema(); every check and drop
        # names it explicitly, so a same-named table elsewhere on search_path is
        # never mistaken for ours.
        schema = self._current_schema()
        # Checked again here, before any destructive operation: tables can appear
        # after the caller's own check().
        self.check(entity)

        # Open the write connections before touching any table, so a connection
        # that can't open (driver, max_connections) or isn't in UTF-8 leaves the old tables in place.
        # One connection per table group, never more groups than tables.
        self._schemas = entity.schemas
        n = min(self._write_workers, len(entity.table_order))
        conns = []
        try:
            for _ in range(n):
                conns.append(_open_write_connection(self._dsn))
        except BaseException:
            for conn in conns:
                # Report the connect error, not a failure to close.
                with suppress(Exception):
                    conn.close()
            raise
        if n == 1:
            self._adbc_conn = conns[0]
        else:
            self._groups = _split_table_groups(n, entity)
            self._adbc_conns = conns
            self._executor = ThreadPoolExecutor(max_workers=n)

        # TEMP tables are private to a connection. COPY and CREATE INDEX run on
        # separate connections, and the caller may only have CREATE on this schema.
        prefix = f"discogskit_{uuid4().hex}_"
        self._table_names = {
            t: f"{prefix}{i}" if self._overwrite else t
            for i, t in enumerate(entity.table_order)
        }
        t_ddl = time.perf_counter()
        with self._conn.transaction():
            for t in entity.table_order:
                try:
                    self._conn.execute(
                        generate_ddl(
                            self._table_names[t],
                            entity.schemas[t],
                            final_name=t if self._overwrite else None,
                            unlogged=self._unlogged,
                        )
                    )
                except (
                    psycopg.errors.DuplicateObject,
                    psycopg.errors.DuplicateTable,
                    # From the catalog's unique indexes: the other transaction was
                    # still creating its table when this one started to.
                    psycopg.errors.UniqueViolation,
                ) as exc:
                    if self._overwrite:
                        raise
                    raise OutputExistsError(
                        f"Can't create table {t} in schema {schema}: a table or "
                        "another object with that name already exists there. "
                        f"No {entity.name} table was created or changed. Use "
                        "--overwrite to replace existing tables."
                    ) from exc

            # Arm cleanup before commit, but only once every CREATE has succeeded.
            if self._overwrite:
                self._staging_schema = schema

        n_tables = len(entity.table_order)
        mode_label = "unlogged " if self._unlogged else ""
        status(
            "Create",
            f"{n_tables} {mode_label}tables",
            f"[{time.perf_counter() - t_ddl:.2f}s]",
        )

    def write_chunk(self, tables: dict[str, pa.RecordBatch]) -> dict[str, float]:
        if self._executor is None:
            return _flush_group(
                self._adbc_conn, tables, self._schemas, self._table_names
            )

        # Multi-writer path: dispatch each group's tables to its own connection.
        futures = [
            self._executor.submit(
                _flush_group,
                conn,
                {t: tables[t] for t in group},
                self._schemas,
                self._table_names,
            )
            for conn, group in zip(self._adbc_conns, self._groups)
        ]
        # Let every group finish before raising one's error: otherwise the caller
        # could close connections other groups are still writing on.
        wait(futures)
        merged: dict[str, float] = {}
        for f in futures:
            for k, v in f.result().items():
                merged[k] = merged.get(k, 0.0) + v
        return merged

    def finalize(self, entity: EntityDef) -> None:
        """Build PK, indexes, and optional FK constraints."""
        # Shut down write executor and ADBC connections before index building
        if self._executor is not None:
            self._executor.shutdown()
            self._executor = None
        if self._adbc_conn is not None:
            self._adbc_conn.close()
            self._adbc_conn = None
        for conn in self._adbc_conns:
            conn.close()
        self._adbc_conns = []

        table_order = list(self._table_names.values())

        fk_col = entity.fk_column
        root = table_order[0]

        t0 = time.perf_counter()
        self._conn.execute(_primary_key_ddl(root))
        status(
            "Index",
            f"primary key on {entity.table_order[0]}",
            f"[{time.perf_counter() - t0:.2f}s]",
        )

        if len(table_order) > 1:
            t1 = time.perf_counter()
            if self._index_workers <= 1:
                for t in table_order[1:]:
                    self._conn.execute(_index_ddl(t, fk_col))
            else:
                _create_indexes(self._dsn, table_order[1:], fk_col, self._index_workers)

            n_idx = len(table_order) - 1
            workers_label = (
                f", {self._index_workers} workers" if self._index_workers > 1 else ""
            )
            status(
                "Index",
                f"{n_idx} indexes{workers_label}",
                f"[{time.perf_counter() - t1:.2f}s]",
            )

        if self._fk and len(table_order) > 1:
            t2 = time.perf_counter()
            for t in table_order[1:]:
                self._conn.execute(_foreign_key_ddl(t, fk_col, root))
            status(
                "Constrain",
                f"{len(table_order) - 1} foreign keys",
                f"[{time.perf_counter() - t2:.2f}s]",
            )

        self._publish(entity)

    def close(self) -> None:
        """Release all resources.

        Waits for in-flight group writes and stops the cancel thread (up to
        ``_CLOSE_TIMEOUT``) before closing the write connections, then closes
        each connection with ``_close_with_timeout`` so that ``close()`` doesn't
        block forever on an unresponsive server.
        """
        if self._executor is not None:
            self._executor.shutdown()
            self._executor = None

        # The driver frees a connection's cancel handle when it closes, so the
        # canceller must be done with every connection first. If a request
        # still waits on the server, the write connections stay open instead.
        self._closing = True
        self._cancel_requested.set()
        self._canceller.join(_CLOSE_TIMEOUT)
        if self._canceller.is_alive():
            status(
                "Close",
                f"gave up on a cancel request after {_CLOSE_TIMEOUT:.0f}s; "
                "the write connections stay open until discogskit exits",
            )
        else:
            for closeable in [self._adbc_conn, *self._adbc_conns]:
                if closeable is not None:
                    _close_with_timeout(closeable)
        self._adbc_conn = None
        self._adbc_conns = []

        _close_with_timeout(self._conn, cleanup=self._discard_staging)
