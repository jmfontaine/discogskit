"""SQLite writer: DDL generation, executemany ingest, index building.

Uses Python's built-in ``sqlite3`` module for all operations. Tables are created with PRIMARY KEY inline (unlike the PG
writer's post-load approach) because SQLite cannot add PKs after creation, and INTEGER PRIMARY KEY is an alias for rowid
with no insert penalty.

List-type Arrow columns are stored as compact JSON text, with non-ASCII characters as-is rather than ``\\uXXXX``
escapes (e.g. '["Rock","Pop"]', '["Björk","ビョーク"]'), so ``LIKE`` matches them. SQLite's built-in ``json_each()``
enables querying them::

    SELECT * FROM releases, json_each(genres) WHERE value = 'Rock';

Bulk loading uses WAL journal mode, synchronous=OFF, and one transaction per chunk for maximum throughput. Both are
temporary: ``finalize()`` switches to synchronous=FULL, checkpoints the WAL into the database file, syncs the file,
and restores the journal mode the file had before the load, since WAL mode persists in the file. ``setup()`` checks for
existing tables, drops them (with overwrite only) and creates the new ones in one transaction, so without overwrite a
table another connection just created stays, and a failing drop leaves every table in place.

With ``fk``, foreign keys are enforced, except while overwrite replaces the entity's tables: a drop would otherwise run
``ON DELETE`` actions, and some tables that reference each other can't be dropped in any order. ``setup()`` turns
enforcement back on, and verifies it, before any row is written. SQLite doesn't check existing rows then, so replacing
a table could leave rows outside the entity referencing records that are gone. So with ``fk``, ``check()`` refuses to
replace a table that one outside the entity references, whether that one has rows or not.

Connecting creates a missing database file, so the writer connects to a missing one only in ``setup()``, once the
pipeline has checked its input: a run that fails before that leaves no file behind. Until then, a probe file shows
that the directory can hold it, so an unusable path still fails before any work.
"""

from __future__ import annotations

import json
import os
import signal
import sqlite3
import string
import tempfile
import threading
import time
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from discogskit._console import status
from discogskit.writers import OutputExistsError

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from discogskit.entities import EntityDef

# ------------------------------------------------------------------------------------------------------------------------
# Arrow → SQLite DDL generation
# ------------------------------------------------------------------------------------------------------------------------

_ARROW_TO_SQLITE: dict[pa.DataType, str] = {
    pa.bool_(): "INTEGER",
    pa.int32(): "INTEGER",
    pa.int64(): "INTEGER",
    pa.utf8(): "TEXT",
}


def _arrow_to_sqlite_type(arrow_type: pa.DataType) -> str:
    if isinstance(arrow_type, pa.ListType):
        return "TEXT"  # JSON-encoded arrays
    sql = _ARROW_TO_SQLITE.get(arrow_type)
    if sql is None:
        raise ValueError(f"Unsupported Arrow type: {arrow_type}")
    return sql


def _quote(name: str) -> str:
    """Quote an SQL identifier, so names like ``join`` aren't parsed as keywords."""
    return '"' + name.replace('"', '""') + '"'


def generate_ddl(
    table_name: str,
    schema: pa.Schema,
    *,
    fk_column: str | None = None,
    fk_ref_table: str | None = None,
    pk_column: str | None = None,
) -> str:
    """Generate CREATE TABLE DDL from an Arrow schema."""
    lines = []
    for field in schema:
        sql_type = _arrow_to_sqlite_type(field.type)
        parts = [f"    {_quote(field.name):<22s} {sql_type}"]
        if field.name == pk_column:
            parts.append("PRIMARY KEY")
        elif not field.nullable:
            parts.append("NOT NULL")
        if (
            field.name == fk_column
            and fk_ref_table is not None
            and pk_column is not None
        ):
            parts.append(f"REFERENCES {_quote(fk_ref_table)}({_quote(pk_column)})")
        lines.append(" ".join(parts))
    cols = ",\n".join(lines)
    return f"CREATE TABLE {_quote(table_name)} (\n{cols}\n)"


def _index_ddl(table_name: str, column: str) -> str:
    """CREATE INDEX on a child table's link column, run after the bulk load."""
    return (
        f"CREATE INDEX {_quote(f'{table_name}_{column}_idx')}"
        f" ON {_quote(table_name)}({_quote(column)})"
    )


_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def _fold(name: str) -> str:
    """``name`` as SQLite compares it: without regard to ASCII case only. ``str.lower()`` would also match other
    letters, such as the Kelvin sign (U+212A) with ``k``, and so take a user's table for one of the entity's."""
    return name.translate(_ASCII_LOWER)


def _references_into(conn: sqlite3.Connection, tables: list[str]) -> list[str]:
    """``"<table> references <target>"`` for each foreign key from a table outside ``tables`` into an existing one of
    them. A foreign key can also name a table that doesn't exist (yet): there's nothing to drop then."""
    names = [
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    ]
    existing = {_fold(name) for name in names}
    targets = {_fold(t): t for t in tables if _fold(t) in existing}
    references = set()
    for name in names:
        if _fold(name) in targets:
            continue
        for row in conn.execute(f"PRAGMA foreign_key_list({_quote(name)})"):
            target = targets.get(_fold(row[2]))
            if target is not None:
                references.add(f"{name} references {target}")
    return sorted(references)


@contextmanager
def _interruptible(
    conn: sqlite3.Connection,
) -> Generator[Callable[[], None], None, None]:
    """On the main thread, make Ctrl+C stop the statement running on ``conn`` and raise ``KeyboardInterrupt``.

    ``sqlite3`` runs a statement with the GIL released, and Python runs a signal handler only between bytecodes on the
    main thread, so a Ctrl+C would otherwise wait for the statement to end, an index built over minutes included.
    Yields a function to call right before each statement: it raises ``KeyboardInterrupt`` after a Ctrl+C that landed
    while no statement was running, which ``Connection.interrupt()`` can't stop.
    """
    interrupted = False

    def check() -> None:
        if interrupted:
            raise KeyboardInterrupt

    if threading.current_thread() is not threading.main_thread():
        yield check  # Python delivers Ctrl+C to the main thread only.
        return

    def on_sigint(signum: int, frame: object) -> None:
        nonlocal interrupted
        interrupted = True
        conn.interrupt()

    previous = signal.signal(signal.SIGINT, on_sigint)
    # The progress handler runs Python code every 100,000 VM steps, which lets on_sigint run during a statement. Its
    # return value stops a statement that a Ctrl+C landing after check() but before the statement started left
    # interrupt() nothing to stop.
    conn.set_progress_handler(lambda: interrupted, 100_000)
    try:
        yield check
    except sqlite3.OperationalError:
        if interrupted:
            raise KeyboardInterrupt from None
        raise
    finally:
        conn.set_progress_handler(None, 0)
        signal.signal(signal.SIGINT, previous)
    check()


# ------------------------------------------------------------------------------------------------------------------------
# SQLiteWriter
# ------------------------------------------------------------------------------------------------------------------------


class SQLiteWriter:
    """Writer implementation for SQLite via the stdlib sqlite3 module."""

    def __init__(self, path: str, *, fk: bool = False, overwrite: bool = False) -> None:
        self._path = path
        # Absolute, so the file setup() creates is the one named now, whatever the working directory is by then. Not
        # normalized: collapsing "link/.." would name another file than the OS does when link is a symlink.
        self._abspath = str(Path(path).absolute())
        # pipeline.run calls write_chunk on its writer thread, while setup/finalize/
        # close run on the caller's thread. Uses never overlap: the writer thread is
        # idle whenever the caller touches the connection.
        self._conn: sqlite3.Connection | None = None
        if os.path.lexists(path):
            self._connection()
        else:
            self._probe()
        self._fk = fk
        self._overwrite = overwrite
        self._insert_sql: dict[str, str] = {}
        # The file's journal mode before setup() switched it to WAL, until finalize() restores it.
        self._journal_mode: str | None = None
        self._list_columns: dict[str, set[int]] = {}

    def _check_references(self, entity: EntityDef) -> None:
        """Raise ``sqlite3.IntegrityError`` if a table outside ``entity`` references one of its tables."""
        references = _references_into(self._connection(), entity.table_order)
        if references:
            raise sqlite3.IntegrityError(
                f"Can't replace the {entity.name} tables in {self._path}: {', '.join(references)}, and --fk "
                f"enforces foreign keys. The {entity.name} tables and those referencing them are unchanged. Remove "
                "these references, or load without --fk."
            )

    def _connection(self) -> sqlite3.Connection:
        """The connection to the database, opened (and the file created, if missing) on first use."""
        if self._conn is None:
            try:
                self._conn = sqlite3.connect(self._abspath, check_same_thread=False)
            except sqlite3.Error as exc:
                # SQLite's own message ("unable to open database file") doesn't say which file.
                raise type(exc)(
                    f"Can't open the SQLite database {self._path}: {exc}"
                ) from exc
        return self._conn

    def _enforce_foreign_keys(self) -> None:
        """Turn foreign key enforcement on, or raise ``sqlite3.OperationalError``: SQLite ignores the PRAGMA, without
        an error, inside a transaction or when built without foreign key support."""
        conn = self._connection()
        conn.execute("PRAGMA foreign_keys=ON")
        if conn.execute("PRAGMA foreign_keys").fetchone() != (1,):
            raise sqlite3.OperationalError(
                f"Couldn't turn on foreign key enforcement, which --fk needs, for {self._path}."
            )

    def _probe(self) -> None:
        """Fail now, not after decompressing, if the database's directory can't hold a new file."""
        try:
            fd, probe = tempfile.mkstemp(
                dir=os.path.dirname(self._abspath), prefix=".discogskit-probe-"
            )
        except OSError as exc:
            # strerror, not the exception: its path is the probe's, which means nothing to the user.
            raise OSError(
                f"Can't create the SQLite database {self._path}: {exc.strerror or exc}"
            ) from exc
        os.close(fd)
        os.remove(probe)

    def cancel(self) -> None:
        """Do nothing: a write to a local SQLite file can't stall the way a database server can, and ``finalize()``
        stops at Ctrl+C on its own."""

    def check(self, entity: EntityDef) -> None:
        """Raise ``OutputExistsError`` if any of ``entity``'s tables exists and overwrite is off, or
        ``sqlite3.IntegrityError`` if overwrite and ``fk`` are on and a table outside ``entity`` references one."""
        if self._conn is None and not os.path.lexists(self._abspath):
            return
        if self._overwrite:
            if self._fk:
                self._check_references(entity)
            return
        # SQLite matches table names without regard to ASCII case: setup() would drop a user's "Artists" as "artists".
        existing = {
            _fold(row[0])
            for row in self._connection().execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        conflict = existing & {_fold(t) for t in entity.table_order}
        if conflict:
            example = min(conflict)
            raise OutputExistsError(
                f"Tables already exist in {self._path} "
                f"(e.g. {example}). Use --overwrite to replace them."
            )

    def setup(self, entity: EntityDef) -> None:
        """Apply PRAGMAs, drop (with overwrite) and create tables."""
        # Left by an earlier entity. write_chunk() can't write without them, so if enforcement can't be turned back on
        # below, no row is written without it.
        self._insert_sql.clear()
        self._list_columns.clear()
        # Checked again here, before changing the file: tables and references can appear after the caller's own check().
        self.check(entity)
        conn = self._connection()
        cur = conn.cursor()
        if self._fk:
            # Before dropping anything: SQLite may not be able to enforce them.
            self._enforce_foreign_keys()

        # Performance PRAGMAs, outside the transaction: journal_mode can't change inside one.
        try:
            self._journal_mode = cur.execute("PRAGMA journal_mode").fetchone()[0]
            cur.execute("PRAGMA journal_mode=WAL")
            cur.execute("PRAGMA synchronous=OFF")
            cur.execute("PRAGMA cache_size=-64000")
            cur.execute("PRAGMA temp_store=MEMORY")
        except sqlite3.OperationalError as exc:
            # E.g. a read-only file or directory: WAL mode writes the file and creates files beside it.
            raise sqlite3.OperationalError(
                f"Can't write to the SQLite database {self._path}: {exc}"
            ) from exc

        # Drop and recreate tables in one transaction, so a failure leaves every table as it was. IMMEDIATE takes the
        # write lock now, so no other connection can create a table, or a reference to one of these, between the last
        # check and the commit.
        t_ddl = time.perf_counter()
        root = entity.table_order[0]
        fk_col = entity.fk_column
        try:
            # With --fk, off only while replacing tables: when enforced, a drop runs ON DELETE actions, and some tables
            # a user made reference each other can't be dropped in any order. Without --fk, off for the whole load;
            # SQLite can be built with it on by default (SQLITE_DEFAULT_FOREIGN_KEYS).
            if self._overwrite or not self._fk:
                cur.execute("PRAGMA foreign_keys=OFF")
            cur.execute("BEGIN IMMEDIATE")
            self.check(entity)
            if self._overwrite:
                for t in reversed(entity.table_order):
                    cur.execute(f"DROP TABLE IF EXISTS {_quote(t)}")
            for t in entity.table_order:
                ddl = generate_ddl(
                    t,
                    entity.schemas[t],
                    fk_column=fk_col if t != root and self._fk else None,
                    fk_ref_table=root if t != root and self._fk else None,
                    pk_column="id",
                )
                cur.execute(ddl)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            if self._fk:
                self._enforce_foreign_keys()

        n_tables = len(entity.table_order)
        status("Create", f"{n_tables} tables", f"[{time.perf_counter() - t_ddl:.2f}s]")

        # Precompute INSERT SQL and list column indices
        for t in entity.table_order:
            schema = entity.schemas[t]
            n_cols = len(schema)
            placeholders = ", ".join("?" * n_cols)
            self._insert_sql[t] = f"INSERT INTO {_quote(t)} VALUES ({placeholders})"

            list_cols = set()
            for i, field in enumerate(schema):
                if isinstance(field.type, pa.ListType):
                    list_cols.add(i)
            if list_cols:
                self._list_columns[t] = list_cols

    def write_chunk(self, tables: dict[str, pa.RecordBatch]) -> dict[str, float]:
        """Write one chunk; returns per-table flush time in seconds."""
        timings: dict[str, float] = {}
        conn = self._connection()
        cur = conn.cursor()

        for table_name, batch in tables.items():
            t0 = time.perf_counter()
            if batch.num_rows:
                insert_sql = self._insert_sql[table_name]
                list_cols = self._list_columns.get(table_name)

                columns = [
                    batch.column(i).to_pylist() for i in range(batch.num_columns)
                ]
                if list_cols:
                    for i in list_cols:
                        columns[i] = [
                            None
                            if v is None
                            else json.dumps(
                                v, ensure_ascii=False, separators=(",", ":")
                            )
                            for v in columns[i]
                        ]
                cur.executemany(insert_sql, zip(*columns))
            timings[table_name] = time.perf_counter() - t0

        t_commit = time.perf_counter()
        conn.commit()
        timings["_commit"] = time.perf_counter() - t_commit
        return timings

    def finalize(self, entity: EntityDef) -> None:
        """Create indexes on FK columns, then make the database durable and restore its journal mode.

        On the main thread, Ctrl+C stops the statement running and raises ``KeyboardInterrupt``.
        """
        fk_col = entity.fk_column
        conn = self._connection()

        if len(entity.table_order) > 1:
            t0 = time.perf_counter()
            # With temp_store=MEMORY, SQLite sorts all of an index's entries in one VM step, most of the build, which
            # Ctrl+C can't stop (11-12 s of a 20M-row index's 16 s here). With temporary files, it sorts a cache's
            # worth (cache_size, 64,000 KiB) at a time into each, and merges them step by step. On the 2026-10-01
            # releases dump that took the same time, with temporary files peaking at 2.1 GiB and the process at
            # 0.8 GiB of memory instead of 5.3 GiB; Ctrl+C during the largest index ended the run within 0.8 s.
            temp_store = conn.execute("PRAGMA temp_store").fetchone()[0]
            try:
                conn.execute("PRAGMA temp_store=FILE")
                with _interruptible(conn) as check:
                    cur = conn.cursor()
                    for t in entity.table_order[1:]:
                        ddl = _index_ddl(t, fk_col)
                        check()
                        cur.execute(ddl)
                    conn.commit()
            finally:
                conn.execute(f"PRAGMA temp_store={int(temp_store)}")
            n_idx = len(entity.table_order) - 1
            status("Index", f"{n_idx} indexes", f"[{time.perf_counter() - t0:.2f}s]")

        with _interruptible(conn):
            self._restore_journal_mode()

    def _restore_journal_mode(self) -> None:
        """Sync the load to disk and switch the file back to the journal mode it had before ``setup()``."""
        assert self._journal_mode is not None, "finalize() called before setup()"
        # With synchronous=FULL, the checkpoint syncs the database file after copying the WAL's frames into it. But
        # it skips that sync when no frame is left to copy, as when automatic checkpoints already copied them all,
        # with synchronous=OFF, so without syncing. Rewriting user_version unchanged adds a frame, so the checkpoint
        # always has one to copy and syncs the file. (Not os.fsync() on a second descriptor: closing it would drop
        # the connection's POSIX locks, https://www.sqlite.org/howtocorrupt.html#posix_close_bug.)
        conn = self._connection()
        conn.execute("PRAGMA synchronous=FULL")
        user_version = conn.execute("PRAGMA user_version").fetchone()[0]
        conn.execute(f"PRAGMA user_version={int(user_version)}")
        busy, log, checkpointed = conn.execute(
            "PRAGMA wal_checkpoint(TRUNCATE)"
        ).fetchone()
        if busy or log != checkpointed:
            raise sqlite3.OperationalError(
                f"Couldn't checkpoint the WAL of {self._path} ({checkpointed} of {log} frames): another "
                "connection is using the database."
            )
        # The mode came from SQLite itself, a bare keyword such as "delete" or "wal".
        mode = conn.execute(f"PRAGMA journal_mode={self._journal_mode}").fetchone()[0]
        if mode != self._journal_mode:
            raise sqlite3.OperationalError(
                f"Couldn't restore the journal mode of {self._path} to {self._journal_mode} (it's {mode}): another "
                "connection is using the database."
            )
        self._journal_mode = None

    def close(self) -> None:
        """Release resources. After a failed load, still try to restore the journal mode, without replacing the
        error that aborted it: a file left in WAL mode would otherwise keep it, even after a successful rerun.
        """
        if self._conn is None:
            return
        if self._journal_mode is not None:
            with suppress(sqlite3.Error):
                self._conn.rollback()
                self._restore_journal_mode()
        self._conn.close()
