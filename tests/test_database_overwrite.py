"""A load publishes one complete entity at a time, even with multiple write connections."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import psycopg
import pytest
from typer.testing import CliRunner

from discogskit.cli import app
from discogskit.writers import get_writer, postgresql, sqlite
from tests.conftest import ipc_to_record_batches, unstyle, write_dump


def _snapshot(dsn):
    """What a new connection sees, including objects a failed load could leave behind."""
    if dsn.startswith("sqlite:///"):
        conn = sqlite3.connect(dsn.removeprefix("sqlite:///"))
        catalog = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
    else:
        conn = psycopg.connect(dsn)
        catalog = (
            "SELECT relkind::text, relname, NULL FROM pg_class WHERE relnamespace = current_schema()::regnamespace "
            "UNION ALL SELECT 'index', indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() "
            "UNION ALL SELECT 'constraint', conname, pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE connamespace = current_schema()::regnamespace ORDER BY 1, 2"
        )
    with closing(conn):
        return (
            conn.execute("SELECT * FROM artists ORDER BY id").fetchall(),
            conn.execute("SELECT * FROM artist_aliases ORDER BY artist_id").fetchall(),
            conn.execute("SELECT * FROM notes").fetchall(),
            conn.execute(catalog).fetchall(),
        )


@pytest.mark.parametrize(
    "workers",
    [
        pytest.param(0, id="sqlite"),
        pytest.param(1, id="postgres", marks=pytest.mark.integration),
        pytest.param(2, id="postgres-parallel", marks=pytest.mark.integration),
    ],
)
@pytest.mark.parametrize("failure", ["parse", "strict", "write", "index", "interrupt"])
def test_failed_replacement_can_be_retried(
    entity, failure, ipc_dict, monkeypatch, request, tmp_path, workers
):
    if workers:
        dsn = request.getfixturevalue("dsn")
        conn = psycopg.connect(dsn)
        backend = postgresql
    else:
        dsn = f"sqlite:///{tmp_path / 'test.db'}"
        conn = sqlite3.connect(tmp_path / "test.db")
        backend = sqlite
    with closing(conn):
        conn.execute("CREATE TABLE notes (n INTEGER)")
        conn.execute("INSERT INTO notes VALUES (42)")
        conn.commit()
    with closing(get_writer(dsn, fk=True)) as writer:
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.finalize(entity)
    before = _snapshot(dsn)

    # One record per chunk. With a budget of two chunks the first write
    # must finish before the parser can reach the broken third record.
    def artist(i, extra=""):
        return (
            f"<artist><id>{i}</id><name>New {i}</name><!--{'x' * 1024**2}-->"
            f'<aliases><name id="7">Alias {i}</name></aliases>{extra}</artist>\n'
        )

    args = [
        "--dsn",
        dsn,
        "--fk",
        "--overwrite",
        "--strict",
        "--no-progress",
        "--chunk-mb",
        "1",
        "--parse-workers",
        "1",
        "--write-queue",
        "1",
    ]
    if workers:
        args += ["--pg-write-workers", str(workers)]
    first = artist(11) + artist(12)
    bad = {"strict": "<unexpected/>", "parse": "<profile>broken</profil>"}.get(
        failure, ""
    )
    path = write_dump(
        tmp_path / "discogs_20260301_artists.xml.gz", "artists", first + artist(13, bad)
    )
    writes = []
    write = type(writer).write_chunk

    def observe(self, tables):
        result = write(self, tables)
        writes.append(_snapshot(dsn))
        if failure == "write":
            raise RuntimeError("write failed")
        return result

    def fail_index(*args):
        if failure == "interrupt":
            raise KeyboardInterrupt
        raise RuntimeError("index failed")

    with monkeypatch.context() as patch:
        patch.setattr(type(writer), "write_chunk", observe)
        if failure in ("index", "interrupt"):
            patch.setattr(backend, "_index_ddl", fail_index)
        result = CliRunner().invoke(app, ["load", str(path), *args])
    output = " ".join(unstyle(result.output).split())
    assert result.exit_code == (130 if failure == "interrupt" else 1), output
    assert writes
    if failure == "parse":
        assert "Opening and ending tag mismatch" in output
    if failure == "strict":
        assert len(writes) == 3
        assert "unexpected" in output
    if failure in ("write", "index"):
        assert f"{failure} failed" in output
    for snapshot in writes:
        assert snapshot[:3] == before[:3]
        assert set(before[3]) <= set(snapshot[3])
    assert _snapshot(dsn) == before

    retry = write_dump(
        tmp_path / "discogs_20260401_artists.xml.gz", "artists", first + artist(13)
    )
    result = CliRunner().invoke(app, ["load", str(retry), *args])
    assert result.exit_code == 0, result.output
    artists, aliases, notes, catalog = _snapshot(dsn)
    assert [row[0] for row in artists] == [11, 12, 13]
    assert [row[0] for row in aliases] == [11, 12, 13]
    assert (notes, catalog) == before[2:]
