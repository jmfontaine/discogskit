"""Check what a benchmarked load wrote: its tables, columns, row counts, default indexes and, on request, content.

Rows and columns are never assumed to come in any order: writers with several workers reorder rows. A deep inspection
adds a fingerprint per table, the sum of the rows' SHA-256 digests, which ignores row order but not duplicates.
Fingerprints compare runs of the same target only, since each target stores values its own way.

PostgreSQL connections use only the DSN they are given, and only when the server says the database is
``discogskit_benchmark``, so a mistaken DSN can't make a benchmark touch another database.
"""

from __future__ import annotations

import bz2
import gzip
import hashlib
import json
import sqlite3
import uuid
from collections.abc import Collection, Generator, Iterable, Iterator
from contextlib import closing, contextmanager
from io import BufferedReader
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from discogskit.entities import ENTITIES, EntityDef

DATABASE_NAME = "discogskit_benchmark"

_BATCH_ROWS = 10_000
_FILE_SUFFIXES = {
    "jsonl": (".jsonl", ".jsonl.bz2", ".jsonl.gz"),
    "parquet": (".parquet",),
}
_PG_TYPES = {
    pa.bool_(): "boolean",
    pa.int32(): "integer",
    pa.int64(): "bigint",
    pa.utf8(): "text",
}
# The server settings that change how fast a load runs, and the version.
_PG_SETTINGS = [
    "autovacuum",
    "checkpoint_completion_target",
    "checkpoint_timeout",
    "data_checksums",
    "effective_io_concurrency",
    "fsync",
    "full_page_writes",
    "maintenance_work_mem",
    "max_connections",
    "max_parallel_maintenance_workers",
    "max_parallel_workers",
    "max_wal_size",
    "max_worker_processes",
    "min_wal_size",
    "server_encoding",
    "server_version",
    "shared_buffers",
    "synchronous_commit",
    "track_io_timing",
    "wal_buffers",
    "wal_compression",
    "wal_level",
    "work_mem",
]


def inspect_output(
    work: Path,
    target: str,
    entity: str,
    schema: str | None,
    dsn: str | None,
    deep: bool,
) -> dict[str, Any]:
    """Inspect one run's output for ``entity`` and return its ``output_bytes`` and ``tables``.

    Each table maps to its ``rows``, sorted ``columns`` and ``fingerprint``, which is ``None`` unless ``deep``. File
    targets are read from ``work/output/<entity>/``, SQLite from ``work/output.db`` and PostgreSQL from ``schema`` of
    the database ``dsn`` names. Raises ``ValueError`` when tables, columns or default indexes aren't the expected ones.
    """
    definition = ENTITIES[entity]
    if target in _FILE_SUFFIXES:
        return _inspect_files(work / "output" / entity, target, definition, deep)
    if target == "sqlite":
        return _inspect_sqlite(work / "output.db", definition, deep)
    if target == "postgresql":
        if dsn is None or schema is None:
            raise ValueError("Inspecting PostgreSQL output needs a DSN and a schema")
        return _inspect_postgres(dsn, schema, definition, deep)
    raise ValueError(f"Unknown target {target!r}")


@contextmanager
def isolated_schema(dsn: str | None) -> Generator[str | None, None, None]:
    """Create a uniquely named schema for one run and drop it afterwards; yield ``None`` without a DSN.

    Only the schema created here and the tables in it are dropped, without ``CASCADE``: if anything outside depends on
    them, the cleanup fails and leaves them in place.
    """
    if dsn is None:
        yield None
        return
    schema = f"discogskit_bench_{uuid.uuid4().hex}"
    with _connect(dsn) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        yield schema
    finally:
        # A new connection: a server may have closed an idle one during a long run.
        _drop_schema(dsn, schema)


def postgres_environment(dsn: str) -> dict[str, Any]:
    """The server's version and load-relevant settings; nothing that identifies the server or the login."""
    with _connect(dsn) as conn:
        rows = conn.execute(
            "SELECT name, current_setting(name) FROM pg_catalog.pg_settings "
            "WHERE name = ANY(%s) ORDER BY name",
            (_PG_SETTINGS,),
        ).fetchall()
    settings = {name: value for name, value in rows}
    return {"server_version": settings.pop("server_version"), "settings": settings}


def server_counters(dsn: str, *, checkpoint: bool = False) -> dict[str, float]:
    """Database-wide deltas can include other sessions. Never reset server stats."""
    with _connect(dsn) as conn:
        if checkpoint:
            conn.execute("CHECKPOINT")
        row = conn.execute(
            "SELECT blks_read, blks_hit, temp_bytes, blk_read_time, blk_write_time "
            "FROM pg_catalog.pg_stat_database WHERE datname = current_database()"
        ).fetchone()
    if row is None:
        raise ValueError("No statistics for benchmark database")
    return dict(
        zip(
            ("blocks_read", "cache_hits", "temp_bytes", "read_ms", "write_ms"),
            row,
            strict=True,
        )
    )


def _check_columns(
    table: str, actual: list[tuple[str, object]], expected: dict[str, object]
) -> None:
    """Raise unless ``actual``'s (name, type) pairs are exactly ``expected``'s, in any order."""
    if len(actual) != len(expected) or dict(actual) != expected:
        raise ValueError(
            f"Unexpected columns in {table}: got {dict(actual)}, expected {expected}"
        )


def _check_indexes(
    table: str,
    entity: EntityDef,
    primary_key: list[str],
    indexes: list[list[str]],
) -> None:
    """Raise unless ``table`` has the index a default load builds: the root's primary key, a child's link column."""
    if table == entity.table_order[0]:
        if primary_key != ["id"]:
            raise ValueError(f"Missing primary key on {table}.id")
    elif [entity.fk_column] not in indexes:
        raise ValueError(f"Missing index on {table}.{entity.fk_column}")


def _check_tables(present: Collection[str], entity: EntityDef) -> None:
    missing = [t for t in entity.table_order if t not in present]
    if missing:
        raise ValueError(f"Missing {entity.name} tables: {', '.join(missing)}")


def _connect(dsn: str) -> psycopg.Connection:
    """Connect to the benchmark database, refusing any other."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, client_encoding="UTF8")
    except psycopg.Error as exc:
        # libpq's messages can quote the DSN, password included.
        raise ValueError(
            f"Can't connect to the benchmark database ({type(exc).__name__})"
        ) from None
    try:
        row = conn.execute("SELECT current_database()").fetchone()
        if row is None or row[0] != DATABASE_NAME:
            raise ValueError(
                f"Refusing to benchmark in a database not named {DATABASE_NAME!r}"
            )
    except BaseException:
        conn.close()
        raise
    return conn


def _drop_schema(dsn: str, schema: str) -> None:
    with _connect(dsn) as conn, conn.transaction():
        tables = conn.execute(
            "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = %s",
            (schema,),
        ).fetchall()
        if tables:
            # One statement, so foreign keys between these tables don't block it.
            conn.execute(
                sql.SQL("DROP TABLE {} RESTRICT").format(
                    sql.SQL(", ").join(sql.Identifier(schema, t) for (t,) in tables)
                )
            )
        conn.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(schema)))


def _inspect_files(
    directory: Path, target: str, entity: EntityDef, deep: bool
) -> dict[str, Any]:
    found: dict[str, Path] = {}
    for path in directory.iterdir():
        for suffix in _FILE_SUFFIXES[target]:
            if path.name.endswith(suffix):
                table = path.name.removesuffix(suffix)
                # A second file for a table is another codec's leftover.
                if table not in entity.schemas or table in found:
                    raise ValueError(f"Unexpected output file {path.name}")
                found[table] = path
    _check_tables(found, entity)
    inspect = _inspect_parquet if target == "parquet" else _inspect_jsonl
    return {
        "output_bytes": sum(path.stat().st_size for path in found.values()),
        "tables": {
            table: inspect(found[table], schema, deep)
            for table, schema in entity.schemas.items()
        },
    }


def _inspect_jsonl(path: Path, schema: pa.Schema, deep: bool) -> dict[str, Any]:
    with _open_binary(path) as file:
        rows, fingerprint = _scan(_jsonl_rows(file, path.name, set(schema.names)), deep)
    return _table(schema, rows, fingerprint)


def _inspect_parquet(path: Path, schema: pa.Schema, deep: bool) -> dict[str, Any]:
    with pq.ParquetFile(path) as file:
        _check_columns(
            path.name,
            [(field.name, field.type) for field in file.schema_arrow],
            {field.name: field.type for field in schema},
        )
        if not deep:
            return _table(schema, file.metadata.num_rows, None)
        rows, fingerprint = _scan(
            (
                row
                for batch in file.iter_batches(batch_size=_BATCH_ROWS)
                for row in batch.to_pylist()
            ),
            deep,
        )
    return _table(schema, rows, fingerprint)


def _inspect_postgres(
    dsn: str, schema: str, entity: EntityDef, deep: bool
) -> dict[str, Any]:
    with _connect(dsn) as conn:
        columns: dict[str, list[tuple[str, object]]] = {}
        for table, name, type_name in conn.execute(
            "SELECT c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
            "WHERE n.nspname = %s AND c.relkind IN ('p', 'r') "
            "AND a.attnum > 0 AND NOT a.attisdropped",
            (schema,),
        ):
            columns.setdefault(table, []).append((name, type_name))
        _check_tables(columns, entity)

        primary_keys: dict[str, list[str]] = {}
        indexes: dict[str, list[list[str]]] = {}
        for table, primary, indexed in conn.execute(
            "SELECT c.relname, i.indisprimary, array_agg(a.attname::text ORDER BY k.ord) "
            "FROM pg_catalog.pg_index i "
            "JOIN pg_catalog.pg_class c ON c.oid = i.indrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum "
            "WHERE n.nspname = %s AND i.indisvalid AND i.indpred IS NULL "
            "GROUP BY c.relname, i.indexrelid, i.indisprimary",
            (schema,),
        ):
            indexes.setdefault(table, []).append(indexed)
            if primary:
                primary_keys[table] = indexed

        tables: dict[str, Any] = {}
        for table, arrow_schema in entity.schemas.items():
            _check_columns(
                table,
                columns[table],
                {field.name: _pg_type(field.type) for field in arrow_schema},
            )
            _check_indexes(
                table, entity, primary_keys.get(table, []), indexes.get(table, [])
            )
            relation = sql.Identifier(schema, table)
            if deep:
                query = sql.SQL("SELECT {} FROM {}").format(
                    sql.SQL(", ").join(map(sql.Identifier, sorted(arrow_schema.names))),
                    relation,
                )
                # A server-side cursor, which needs a transaction, keeps the result on the server.
                with conn.transaction(), conn.cursor(name="inspect_output") as cursor:
                    cursor.itersize = _BATCH_ROWS
                    cursor.execute(query)
                    rows, fingerprint = _scan(cursor, deep)
            else:
                query = sql.SQL("SELECT count(*) FROM {}").format(relation)
                row = conn.execute(query).fetchone()
                assert row is not None, "count(*) returns a row"
                rows, fingerprint = row[0], None
            tables[table] = _table(arrow_schema, rows, fingerprint)

        size = conn.execute(
            "SELECT sum(pg_catalog.pg_total_relation_size(c.oid))::bigint "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname = ANY(%s)",
            (schema, entity.table_order),
        ).fetchone()
        assert size is not None, "sum() returns a row"
    return {"output_bytes": size[0], "tables": tables}


def _inspect_sqlite(path: Path, entity: EntityDef, deep: bool) -> dict[str, Any]:
    # Read-only, so a missing database fails instead of being created empty.
    uri = f"{path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        present = {
            name
            for (name,) in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        _check_tables(present, entity)
        tables: dict[str, Any] = {}
        for table, schema in entity.schemas.items():
            info = conn.execute(f"PRAGMA table_info({_quote(table)})").fetchall()
            _check_columns(
                table,
                [(row[1], row[2]) for row in info],
                {field.name: _sqlite_type(field.type) for field in schema},
            )
            indexes = [
                [
                    column[2]
                    for column in conn.execute(f"PRAGMA index_info({_quote(index[1])})")
                ]
                for index in conn.execute(f"PRAGMA index_list({_quote(table)})")
                if not index[4]  # A partial index doesn't serve every lookup.
            ]
            # An INTEGER PRIMARY KEY is the rowid: table_info shows it, index_list doesn't.
            _check_indexes(table, entity, [r[1] for r in info if r[5]], indexes)
            if deep:
                names = ", ".join(map(_quote, sorted(schema.names)))
                rows, fingerprint = _scan(
                    conn.execute(f"SELECT {names} FROM {_quote(table)}"), deep
                )
            else:
                rows = conn.execute(f"SELECT count(*) FROM {_quote(table)}").fetchone()[
                    0
                ]
                fingerprint = None
            tables[table] = _table(schema, rows, fingerprint)
    sidecars = (path, Path(f"{path}-journal"), Path(f"{path}-wal"))
    return {
        "output_bytes": sum(p.stat().st_size for p in sidecars if p.exists()),
        "tables": tables,
    }


def _jsonl_rows(
    lines: Iterable[bytes], filename: str, columns: set[str]
) -> Iterator[dict[str, Any]]:
    for number, line in enumerate(lines, 1):
        row = json.loads(line)
        if not isinstance(row, dict) or row.keys() != columns:
            raise ValueError(f"Unexpected columns in {filename}, line {number}")
        yield row


def _open_binary(path: Path) -> BufferedReader | bz2.BZ2File | gzip.GzipFile:
    if path.suffix == ".bz2":
        return bz2.BZ2File(path)
    if path.suffix == ".gz":
        return gzip.GzipFile(path)
    return path.open("rb")


def _pg_type(arrow_type: pa.DataType) -> str:
    if isinstance(arrow_type, pa.ListType):
        return f"{_PG_TYPES[arrow_type.value_type]}[]"
    return _PG_TYPES[arrow_type]


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _scan(rows: Iterable[object], deep: bool) -> tuple[int, str | None]:
    """Count ``rows`` and, if ``deep``, fingerprint them without holding them in memory."""
    count = 0
    total = 0
    for row in rows:
        count += 1
        if deep:
            encoded = json.dumps(
                row, ensure_ascii=False, separators=(",", ":"), sort_keys=True
            ).encode()
            digest = int.from_bytes(hashlib.sha256(encoded).digest())
            total = (total + digest) % 2**256
    return count, f"{total:064x}" if deep else None


def _sqlite_type(arrow_type: pa.DataType) -> str:
    # Lists are stored as JSON text.
    if pa.types.is_list(arrow_type) or pa.types.is_string(arrow_type):
        return "TEXT"
    return "INTEGER"


def _table(schema: pa.Schema, rows: int, fingerprint: str | None) -> dict[str, Any]:
    return {
        "columns": sorted(schema.names),
        "fingerprint": fingerprint,
        "rows": rows,
    }
