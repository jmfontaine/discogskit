"""Tests for benchmarks/harness/validation.py: what it accepts as a run's output, and which database it will touch."""

import sqlite3
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from benchmarks.harness import validation
from discogskit.entities import ENTITIES
from discogskit.writers.jsonl import JSONLWriter
from discogskit.writers.parquet import ParquetWriter
from discogskit.writers.sqlite import SQLiteWriter

ENTITY = ENTITIES["labels"]
PASSWORD = "s3cr3t"
DSN = f"postgresql://postgres:{PASSWORD}@localhost:5432/discogskit_benchmark"


def _label(label_id: int, name: str) -> dict[str, Any]:
    row = dict.fromkeys(ENTITY.schemas["labels"].names)
    return row | {"id": label_id, "name": name, "urls": ["a", "b"]}


def _write(
    writer: JSONLWriter | ParquetWriter | SQLiteWriter,
    sublabels: list[str] | None = None,
) -> None:
    """Load one label, then its ``sublabels`` in the order given, one chunk per row, through ``writer``."""
    rows = [("labels", _label(1, "Björk"))]
    rows += [
        ("label_sublabels", {"label_id": 1, "sublabel_id": 2, "name": name})
        for name in sublabels or []
    ]
    try:
        writer.setup(ENTITY)
        for filled, row in rows:
            writer.write_chunk(
                {
                    table: pa.RecordBatch.from_pylist(
                        [row] if table == filled else [], schema=schema
                    )
                    for table, schema in ENTITY.schemas.items()
                }
            )
        writer.finalize(ENTITY)
    finally:
        writer.close()


def _inspect(work: Path, target: str, *, deep: bool = True) -> dict[str, Any]:
    return validation.inspect_output(work, target, "labels", None, None, deep)


@pytest.mark.parametrize("target", ["jsonl", "parquet", "sqlite"])
def test_fingerprint_ignores_row_order_but_counts_duplicates(
    tmp_path: Path, target: str
) -> None:
    runs = {
        "reference": ["A", "A", "B"],
        "reordered": ["B", "A", "A"],
        # Same row count and same set of distinct rows as the reference.
        "other_duplicate": ["A", "B", "B"],
    }
    tables = {}
    for run, sublabels in runs.items():
        work = tmp_path / run
        work.mkdir()
        if target == "sqlite":
            _write(SQLiteWriter(str(work / "output.db")), sublabels)
        elif target == "jsonl":
            _write(JSONLWriter(work / "output", compression="gzip"), sublabels)
        else:
            _write(ParquetWriter(work / "output"), sublabels)
        tables[run] = _inspect(work, target)["tables"]["label_sublabels"]

    assert tables["reference"] == tables["reordered"]
    assert tables["reference"]["rows"] == 3
    assert (
        tables["reference"]["fingerprint"] != tables["other_duplicate"]["fingerprint"]
    )


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        ("DROP INDEX label_sublabels_label_id_idx", "Missing index"),
        ("DROP TABLE label_sublabels", "Missing labels tables"),
        ("ALTER TABLE labels DROP COLUMN profile", "Unexpected columns"),
    ],
)
def test_incomplete_sqlite_output_is_rejected(
    tmp_path: Path, statement: str, message: str
) -> None:
    _write(SQLiteWriter(str(tmp_path / "output.db")))
    conn = sqlite3.connect(tmp_path / "output.db")
    conn.execute(statement)
    conn.close()

    with pytest.raises(ValueError, match=message):
        _inspect(tmp_path, "sqlite", deep=False)


def test_jsonl_row_missing_a_column_is_rejected_without_deep(tmp_path: Path) -> None:
    _write(JSONLWriter(tmp_path / "output"))
    with (tmp_path / "output" / "labels" / "labels.jsonl").open("a") as file:
        file.write('{"id":2}\n')

    with pytest.raises(ValueError, match="line 2"):
        _inspect(tmp_path, "jsonl", deep=False)


def test_leftover_file_of_another_codec_is_rejected(tmp_path: Path) -> None:
    _write(JSONLWriter(tmp_path / "output"))
    (tmp_path / "output" / "labels" / "labels.jsonl.gz").touch()

    with pytest.raises(ValueError, match="Unexpected output file"):
        _inspect(tmp_path, "jsonl")


def test_parquet_column_of_another_type_is_rejected(tmp_path: Path) -> None:
    _write(ParquetWriter(tmp_path / "output"))
    path = tmp_path / "output" / "labels" / "label_sublabels.parquet"
    schema = ENTITY.schemas["label_sublabels"]
    index = schema.get_field_index("sublabel_id")
    pq.write_table(
        schema.set(index, pa.field("sublabel_id", pa.int64())).empty_table(), path
    )

    with pytest.raises(ValueError, match="Unexpected columns"):
        _inspect(tmp_path, "parquet", deep=False)


class _OtherDatabase:
    """A connection to a database that isn't the benchmark one."""

    def __init__(self) -> None:
        self.closed = False
        self.statements: list[str] = []

    def execute(self, query: str) -> "_OtherDatabase":
        self.statements.append(query)
        return self

    def fetchone(self) -> tuple[str]:
        return ("production",)

    def close(self) -> None:
        self.closed = True


def test_no_schema_is_created_outside_the_benchmark_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The DSN names the benchmark database; only the server's answer counts.
    conn = _OtherDatabase()
    monkeypatch.setattr(psycopg, "connect", lambda *args, **kwargs: conn)

    with (
        pytest.raises(ValueError, match="Refusing"),
        validation.isolated_schema(DSN),
    ):
        pytest.fail("the body must not run")

    assert conn.statements == ["SELECT current_database()"]
    assert conn.closed


def test_connection_errors_do_not_quote_the_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(dsn: str, **kwargs: object) -> None:
        raise psycopg.OperationalError(f"connection to {dsn} failed")

    monkeypatch.setattr(psycopg, "connect", fail)

    with pytest.raises(ValueError) as error:
        validation.postgres_environment(DSN)

    assert PASSWORD not in str(error.value)
    # A traceback must not show the original error either.
    assert error.value.__suppress_context__
