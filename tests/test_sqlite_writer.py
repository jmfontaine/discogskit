"""Tests for SQLiteWriter full lifecycle."""

from __future__ import annotations

import json
import os
import signal
import sqlite3
import threading
import time
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest

from discogskit.entities import ENTITIES
from discogskit.writers import sqlite
from discogskit.writers.sqlite import SQLiteWriter
from tests.conftest import (
    ARTISTS_XML,
    LABELS_XML,
    MASTERS_XML,
    RELEASES_XML,
    empty_ipc,
    ipc_to_record_batches,
    ipc_to_tables,
    needs_permissions,
    parse_file,
)

if TYPE_CHECKING:
    from pathlib import Path

    from discogskit.entities import EntityDef


@pytest.mark.parametrize("fk", [False, True], ids=["no-fk", "fk"])
@pytest.mark.parametrize(
    "entity_name, xml",
    [
        ("artists", ARTISTS_XML),
        ("labels", LABELS_XML),
        ("masters", MASTERS_XML),
        ("releases", RELEASES_XML),
    ],
    ids=["artists", "labels", "masters", "releases"],
)
def test_every_entity_loads(tmp_path, entity_name, xml, fk):
    """Every table round-trips, including columns named after SQL keywords like `join` (#56)."""
    entity = ENTITIES[entity_name]
    f = tmp_path / f"{entity_name}.xml"
    f.write_text(xml)
    ipc_dict = parse_file(f, entity_name)
    expected = {
        name: table.num_rows
        for name, table in ipc_to_tables(ipc_dict, entity.schemas).items()
    }

    db_path = str(tmp_path / "test.db")
    writer = SQLiteWriter(db_path, fk=fk)
    try:
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.finalize(entity)
    finally:
        writer.close()

    conn = sqlite3.connect(db_path)
    actual = {
        name: conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
        for name in entity.table_order
    }
    conn.close()
    assert actual == expected
    assert any(expected[name] for name in entity.table_order[1:])


class TestSQLiteWriter:
    def test_full_lifecycle(self, tmp_path, entity, ipc_dict):
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        # Verify tables exist
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        for t in entity.table_order:
            assert t in tables

        # Verify row counts
        assert conn.execute("SELECT COUNT(*) FROM artists").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM artist_aliases").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM artist_groups").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM artist_members").fetchone()[0] == 2

        # Verify JSON-encoded list columns
        row = conn.execute(
            "SELECT namevariations, urls FROM artists WHERE id = 1"
        ).fetchone()
        assert json.loads(row[0]) == ["DJ T", "Test"]
        assert json.loads(row[1]) == ["https://example.com"]
        # An absent list is NULL, not "[]" (#21)
        row = conn.execute(
            "SELECT namevariations, urls FROM artists WHERE id = 2"
        ).fetchone()
        assert row == (None, None)

        # Verify FK indexes created
        indexes = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
        }
        assert "artist_aliases_artist_id_idx" in indexes
        assert "artist_groups_artist_id_idx" in indexes
        assert "artist_members_artist_id_idx" in indexes

        conn.close()

    def test_multiple_chunks_accumulate(self, tmp_path, entity):
        """Two chunks with different IDs accumulate correctly."""
        # Create two distinct XML files with different artist IDs
        xml1 = "<artist><id>1</id><name>A</name><data_quality>Correct</data_quality></artist>\n"
        xml2 = "<artist><id>3</id><name>B</name><data_quality>Correct</data_quality></artist>\n"
        f1 = tmp_path / "chunk1.xml"
        f1.write_text(xml1)
        f2 = tmp_path / "chunk2.xml"
        f2.write_text(xml2)

        ipc1 = parse_file(f1, "artists")
        ipc2 = parse_file(f2, "artists")

        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc1))
            writer.write_chunk(ipc_to_record_batches(ipc2))
            writer.finalize(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT COUNT(*) FROM artists").fetchone()[0] == 2
        conn.close()

    def test_empty_chunk_no_error(self, tmp_path, entity):
        """Writing a chunk with zero rows should not error."""
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(empty_ipc("artists")))
            writer.finalize(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT COUNT(*) FROM artists").fetchone()[0] == 0
        conn.close()

    def test_write_chunk_records_table_timings(self, tmp_path, entity, ipc_dict):
        """write_chunk returns per-table flush timing, plus ``_commit``."""
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            timings = writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        assert "artists" in timings
        assert "_commit" in timings
        assert all(v >= 0 for v in timings.values())

    def test_empty_batch_records_table_timings(self, tmp_path, entity):
        """Empty batches still get a timing entry."""
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            timings = writer.write_chunk(ipc_to_record_batches(empty_ipc("artists")))
            writer.finalize(entity)
        finally:
            writer.close()

        assert "artists" in timings

    def test_fk_mode(self, tmp_path, entity, ipc_dict):
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path, fk=True)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        # Verify FK constraints exist on child tables
        for t in entity.table_order[1:]:
            fk_list = conn.execute(f"PRAGMA foreign_key_list({t})").fetchall()
            assert len(fk_list) > 0, f"No FK on {t}"
            assert fk_list[0][2] == entity.table_order[0]  # references root table
        conn.close()

    @pytest.mark.parametrize("fk", [False, True], ids=["no-fk", "fk"])
    def test_fk_rejects_orphan_child_row(self, tmp_path, entity, fk):
        """--fk enforces the keys, not just declares them: SQLite ignores REFERENCES without
        ``PRAGMA foreign_keys=ON``, and ``PRAGMA foreign_key_list`` lists them either way."""
        tables = ipc_to_record_batches(empty_ipc("artists"))
        tables["artist_aliases"] = pa.RecordBatch.from_pylist(
            [{"alias_id": 1, "artist_id": 999, "name": "Orphan"}],
            schema=entity.schemas["artist_aliases"],
        )
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path, fk=fk)
        try:
            writer.setup(entity)
            if fk:
                with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                    writer.write_chunk(tables)
                return
            writer.write_chunk(tables)
            writer.finalize(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT artist_id FROM artist_aliases").fetchall() == [
            (999,)
        ]
        conn.close()

    def test_failed_run_leaves_a_concurrent_run_its_database(
        self, tmp_path, entity, ipc_dict
    ):
        """One run failing before setup() must not take the new database file from another run loading into it."""
        db_path = str(tmp_path / "test.db")
        failing = SQLiteWriter(db_path)
        loading = SQLiteWriter(db_path)
        failing.close()
        try:
            loading.setup(entity)
            loading.write_chunk(ipc_to_record_batches(ipc_dict))
            loading.finalize(entity)
        finally:
            loading.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT count(*) FROM artists").fetchone() == (2,)
        conn.close()

    def test_missing_directory_fails_before_creating_anything(self, tmp_path):
        db_path = tmp_path / "missing" / "test.db"
        with pytest.raises(
            OSError,
            match=f"Can't create the SQLite database {db_path}: No such file or directory",
        ):
            SQLiteWriter(str(db_path))
        assert list(tmp_path.iterdir()) == []

    def test_no_file_until_setup(self, tmp_path, entity):
        """Connecting would create the file, so a run that fails before setup() leaves none."""
        db_path = tmp_path / "test.db"
        writer = SQLiteWriter(str(db_path))
        writer.check(entity)
        writer.close()
        assert list(tmp_path.iterdir()) == []

    def test_path_through_symlink_and_dotdot(self, monkeypatch, tmp_path, entity):
        """``link/../x.db`` is the file the OS names, beside the link's target, not ``x.db`` beside the link."""
        (tmp_path / "data" / "sub").mkdir(parents=True)
        (tmp_path / "work").mkdir()
        (tmp_path / "work" / "link").symlink_to(tmp_path / "data" / "sub")
        monkeypatch.chdir(tmp_path / "work")
        writer = SQLiteWriter(os.path.join("link", "..", "test.db"))
        try:
            writer.setup(entity)
        finally:
            writer.close()
        assert (tmp_path / "data" / "test.db").exists()
        assert not (tmp_path / "work" / "test.db").exists()

    @pytest.mark.parametrize(
        "name, example",
        [
            ("Artists", "artists"),
            ("ARTISTS", "artists"),
            ("Artist_Aliases", "artist_aliases"),
        ],
    )
    def test_overwrite_matches_table_names_without_case(
        self, tmp_path, entity, ipc_dict, name, example
    ):
        """SQLite resolves table names without regard to ASCII case, so setup() would drop and replace a table named
        ``Artists`` as ``artists`` (#217)."""
        from discogskit.writers import OutputExistsError

        db_path = str(tmp_path / "test.db")
        conn = sqlite3.connect(db_path)
        conn.execute(f'CREATE TABLE "{name}"(x INTEGER)')
        conn.execute(f'INSERT INTO "{name}" VALUES (1)')
        conn.commit()
        conn.close()

        writer = SQLiteWriter(db_path)
        try:
            message = rf"\(e\.g\. {example}\)\. Use --overwrite to replace them\.$"
            with pytest.raises(OutputExistsError, match=message):
                writer.check(entity)
            with pytest.raises(OutputExistsError, match=message):
                writer.setup(entity)
        finally:
            writer.close()
        conn = sqlite3.connect(db_path)
        assert conn.execute(f'SELECT x FROM "{name}"').fetchall() == [(1,)]
        conn.close()

        self._load(db_path, entity, ipc_dict, overwrite=True)
        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT count(*) FROM artists").fetchone() == (2,)
        conn.close()

    def test_competing_creation_cannot_replace_the_tables(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, entity: EntityDef
    ) -> None:
        """While setup() holds the write lock, and after it commits, another connection can't create a table (#320)."""
        db_path = str(tmp_path / "test.db")
        generate_ddl = sqlite.generate_ddl
        root = entity.table_order[0]
        competitor = sqlite3.connect(db_path, timeout=0)
        blocked = []

        def compete_then_generate(table_name: str, *args: Any, **kwargs: Any) -> str:
            # Before the first CREATE TABLE, so the lock setup() takes up front is what stops the competitor.
            if table_name == root:
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    competitor.execute(f"CREATE TABLE {root} (x INTEGER)")
                blocked.append(root)
            return generate_ddl(table_name, *args, **kwargs)

        monkeypatch.setattr(sqlite, "generate_ddl", compete_then_generate)
        writer = SQLiteWriter(db_path)
        try:
            writer.setup(entity)
            assert blocked == [root]
            with pytest.raises(sqlite3.OperationalError, match="already exists"):
                competitor.execute(f"CREATE TABLE {root} (x INTEGER)")
            columns = competitor.execute(f"SELECT * FROM {root}").description
        finally:
            competitor.close()
            writer.close()
        assert [c[0] for c in columns] == entity.schemas[root].names

    @pytest.mark.parametrize("position", [0, -1], ids=["first", "last"])
    def test_table_created_after_the_check_survives(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        position: int,
    ) -> None:
        """Another connection's table, committed before setup() locks the database, stops setup() (#320)."""
        from discogskit.writers import OutputExistsError

        db_path = str(tmp_path / "test.db")
        table = entity.table_order[position]
        writer = SQLiteWriter(db_path)
        check = writer.check
        checks = []

        def check_then_lose_the_race(entity: EntityDef) -> None:
            check(entity)
            if not checks:
                conn = sqlite3.connect(db_path)
                conn.execute(f"CREATE TABLE {table} (x INTEGER)")
                conn.execute(f"INSERT INTO {table} VALUES (42)")
                conn.commit()
                conn.close()
            checks.append(entity.name)

        monkeypatch.setattr(writer, "check", check_then_lose_the_race)
        try:
            with pytest.raises(OutputExistsError, match=rf"\(e\.g\. {table}\)"):
                writer.setup(entity)
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        tables = conn.execute("SELECT name FROM sqlite_master").fetchall()
        rows = conn.execute(f"SELECT * FROM {table}").fetchall()
        journal_mode = conn.execute("PRAGMA journal_mode").fetchone()
        conn.close()
        assert tables == [(table,)]
        assert rows == [(42,)]
        assert journal_mode == ("delete",)

    def test_overwrite_raises_when_tables_exist(self, tmp_path, entity, ipc_dict):
        """setup() raises OutputExistsError when tables exist and overwrite=False."""
        from discogskit.writers import OutputExistsError

        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path, overwrite=True)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        writer2 = SQLiteWriter(db_path)
        with pytest.raises(OutputExistsError, match="--overwrite"):
            writer2.setup(entity)
        writer2.close()

    def test_overwrite_succeeds_when_enabled(self, tmp_path, entity, ipc_dict):
        """setup() succeeds when tables exist and overwrite=True."""
        db_path = str(tmp_path / "test.db")
        writer = SQLiteWriter(db_path, overwrite=True)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        writer2 = SQLiteWriter(db_path, overwrite=True)
        try:
            writer2.setup(entity)
            writer2.write_chunk(ipc_to_record_batches(ipc_dict))
            writer2.finalize(entity)
        finally:
            writer2.close()

    @staticmethod
    def _load(db_path, entity, ipc_dict, **kwargs):
        writer = SQLiteWriter(db_path, **kwargs)
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

    # Only WAL persists in the file; any other mode reads back as "delete" on a new connection.
    @pytest.mark.parametrize("journal_mode", ["delete", "wal"])
    def test_load_restores_journal_mode(self, tmp_path, entity, ipc_dict, journal_mode):
        """The bulk load's WAL mode is a persistent file property, so the load restores the file's own."""
        db_path = tmp_path / "test.db"
        conn = sqlite3.connect(db_path)
        conn.execute(f"PRAGMA journal_mode={journal_mode}")
        conn.close()

        self._load(str(db_path), entity, ipc_dict)

        conn = sqlite3.connect(db_path)
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == journal_mode
        conn.close()

    def test_failed_load_restores_journal_mode(self, tmp_path, entity, ipc_dict):
        """A load that stops before finalize() doesn't leave WAL behind, which a rerun would then keep."""
        db_path = tmp_path / "test.db"
        writer = SQLiteWriter(str(db_path))
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
        finally:
            writer.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert conn.execute("SELECT COUNT(*) FROM artists").fetchone()[0] == 2
        conn.close()

    def test_finalize_fails_while_another_connection_reads(
        self, tmp_path, entity, ipc_dict
    ):
        """A reader holding a transaction blocks the WAL checkpoint: finalize() fails instead of reporting success,
        and close()'s retry fails quietly, leaving the file in WAL mode for a rerun to inherit.
        """
        db_path = tmp_path / "test.db"
        writer = SQLiteWriter(str(db_path))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        # The checkpoint waits for the reader in finalize() and again in close(): 5 s each with the default timeout.
        writer._connection().execute("PRAGMA busy_timeout=100")
        reader = sqlite3.connect(db_path)
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM artists").fetchone()
        try:
            with pytest.raises(
                sqlite3.OperationalError,
                match="another connection is using the database",
            ):
                writer.finalize(entity)
        finally:
            writer.close()
            reader.close()

        conn = sqlite3.connect(db_path)
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        conn.close()

    @needs_permissions
    def test_loaded_database_opens_from_read_only_dir(self, tmp_path, entity, ipc_dict):
        """A new file ends in rollback-journal mode, with no -wal/-shm files, so it opens read-only."""
        out = tmp_path / "out"
        out.mkdir()
        db_path = out / "test.db"
        self._load(str(db_path), entity, ipc_dict)

        assert [p.name for p in out.iterdir()] == ["test.db"]
        out.chmod(0o500)
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
                assert conn.execute("SELECT COUNT(*) FROM artists").fetchone()[0] == 2
            finally:
                conn.close()
        finally:
            out.chmod(0o700)

    def test_directory_in_place_of_the_file(self, tmp_path):
        db_path = tmp_path / "test.db"
        db_path.mkdir()
        with pytest.raises(sqlite3.OperationalError) as excinfo:
            SQLiteWriter(str(db_path))
        assert str(excinfo.value) == (
            f"Can't open the SQLite database {db_path}: unable to open database file"
        )

    @needs_permissions
    def test_read_only_directory_names_the_database(self, tmp_path, entity, ipc_dict):
        """WAL mode needs new files beside the database, which a read-only directory refuses."""
        out = tmp_path / "out"
        out.mkdir()
        db_path = out / "test.db"
        self._load(str(db_path), entity, ipc_dict)
        out.chmod(0o500)
        try:
            writer = SQLiteWriter(str(db_path), overwrite=True)
            try:
                with pytest.raises(sqlite3.Error) as excinfo:
                    writer.setup(entity)
            finally:
                writer.close()
        finally:
            out.chmod(0o700)
        assert str(excinfo.value).startswith(
            f"Can't write to the SQLite database {db_path}: "
        )

    def test_failing_drop_keeps_every_table(self, tmp_path, entity, ipc_dict):
        """With --fk, a user table referencing artists blocks the drop; setup() rolls back every drop and names it."""
        db_path = str(tmp_path / "test.db")
        self._load(db_path, entity, ipc_dict, fk=True)
        conn = sqlite3.connect(db_path)
        conn.execute(
            "CREATE TABLE my_notes (artist_id INTEGER REFERENCES artists(id), note TEXT)"
        )
        conn.execute("INSERT INTO my_notes VALUES (1, 'keep me')")
        conn.execute("CREATE TABLE my_tags (tag TEXT PRIMARY KEY)")
        conn.commit()
        before = {
            t: conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
            for t in [*entity.table_order, "my_notes", "my_tags"]
        }
        conn.close()

        writer = SQLiteWriter(db_path, fk=True, overwrite=True)
        try:
            with pytest.raises(sqlite3.IntegrityError) as excinfo:
                writer.setup(entity)
        finally:
            writer.close()

        assert str(excinfo.value) == (
            f"Can't replace the artists tables in {db_path}: my_notes references artists, and --fk enforces "
            "foreign keys (FOREIGN KEY constraint failed). Every table is unchanged."
        )

        conn = sqlite3.connect(db_path)
        after = {
            t: conn.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] for t in before
        }
        conn.close()
        assert after == before

    def test_lists_are_stored_as_unescaped_compact_json(self, tmp_path, entity):
        xml = (
            "<artist><id>1</id><name>Björk</name><data_quality>Correct</data_quality>"
            "<namevariations><name>Björk</name><name>ビョーク</name></namevariations></artist>\n"
        )
        f = tmp_path / "artists.xml"
        f.write_text(xml, encoding="utf-8")
        ipc_dict = parse_file(f, "artists")
        db_path = str(tmp_path / "test.db")
        self._load(db_path, entity, ipc_dict)

        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT namevariations FROM artists").fetchone()[0] == (
            '["Björk","ビョーク"]'
        )
        assert conn.execute(
            "SELECT id FROM artists WHERE namevariations LIKE '%ö%'"
        ).fetchall() == [(1,)]
        assert conn.execute(
            "SELECT value FROM artists, json_each(namevariations)"
        ).fetchall() == [("Björk",), ("ビョーク",)]
        conn.close()


# Enough rows for an index on them to take a few seconds to build here, about half of it sorting when SQLite sorts in
# memory.
_MANY_ROWS = 4_000_000


def _set_up_with_many_rows(db_path, table):
    """An artists writer after ``setup()``, with ``_MANY_ROWS`` rows in ``table``, their artist ids in random order."""
    writer = SQLiteWriter(str(db_path))
    writer.setup(ENTITIES["artists"])
    conn = sqlite3.connect(db_path)
    conn.execute(
        f"WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {_MANY_ROWS})"
        f' INSERT INTO "{table}" (artist_id) SELECT abs(random()) % 2000000000 FROM n'
    )
    conn.commit()
    conn.close()
    return writer


def _indexes(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
    finally:
        conn.close()


class TestSQLiteWriterCtrlC:
    """#224: Ctrl+C stops ``finalize()`` at once. ``sqlite3`` runs each statement with the GIL released, and without a
    progress handler running Python code, Python runs a signal handler only once the statement returns."""

    def test_finalize_on_another_thread(self, tmp_path, entity, ipc_dict):
        """Only the main thread can install a signal handler; elsewhere finalize() runs as it is."""
        db_path = str(tmp_path / "test.db")
        errors = []

        def load():
            try:
                TestSQLiteWriter._load(db_path, entity, ipc_dict)
            except BaseException as exc:  # noqa: BLE001 - checked on the test thread
                errors.append(exc)

        thread = threading.Thread(target=load)
        thread.start()
        thread.join()

        assert errors == []
        assert "artist_members_artist_id_idx" in _indexes(db_path)

    def test_finalize_without_ctrl_c_keeps_the_sigint_handler(
        self, tmp_path, entity, ipc_dict
    ):
        def handler(signum, frame):
            raise AssertionError("no SIGINT was sent")

        db_path = str(tmp_path / "test.db")
        previous = signal.signal(signal.SIGINT, handler)
        try:
            TestSQLiteWriter._load(db_path, entity, ipc_dict)
            assert signal.getsignal(signal.SIGINT) is handler
        finally:
            signal.signal(signal.SIGINT, previous)
        assert {
            "artist_aliases_artist_id_idx",
            "artist_groups_artist_id_idx",
            "artist_members_artist_id_idx",
        } <= _indexes(db_path)

    def test_sigint_between_statements_stops_the_next_one(self, monkeypatch, tmp_path):
        """A Ctrl+C that lands while no statement runs, when ``Connection.interrupt()`` has nothing to stop. The next
        statement doesn't run, however short."""
        from discogskit.writers import sqlite as sqlite_writer

        index_ddl = sqlite_writer._index_ddl

        def interrupting_index_ddl(table, column):
            if table == "artist_groups":
                os.kill(os.getpid(), signal.SIGINT)
            return index_ddl(table, column)

        db_path = tmp_path / "test.db"
        writer = SQLiteWriter(str(db_path))
        writer.setup(ENTITIES["artists"])
        monkeypatch.setattr(sqlite_writer, "_index_ddl", interrupting_index_ddl)
        handler = signal.getsignal(signal.SIGINT)
        try:
            with pytest.raises(KeyboardInterrupt):
                writer.finalize(ENTITIES["artists"])
        finally:
            writer.close()

        indexes = _indexes(db_path)
        assert "artist_aliases_artist_id_idx" in indexes
        assert "artist_groups_artist_id_idx" not in indexes
        assert "artist_members_artist_id_idx" not in indexes
        assert signal.getsignal(signal.SIGINT) is handler

    def test_sigint_during_an_index_build_stops_it(self, tmp_path):
        db_path = tmp_path / "test.db"
        # finalize() starts with this table's index.
        writer = _set_up_with_many_rows(db_path, "artist_aliases")
        # Sorted runs of 2 MB rather than the writer's 64 MB, so that the index, sorted in one run otherwise, sorts in
        # several, as one on a real dump does. In memory, SQLite sorts it in one step, whatever the cache size.
        writer._connection().execute("PRAGMA cache_size=-2000")
        handler = signal.getsignal(signal.SIGINT)
        sent = []

        def interrupt():
            sent.append(time.monotonic())
            os.kill(os.getpid(), signal.SIGINT)

        timer = threading.Timer(0.5, interrupt)
        try:
            timer.start()
            with pytest.raises(KeyboardInterrupt):
                writer.finalize(ENTITIES["artists"])
            latency = time.monotonic() - sent[0]
            temp_store = writer._connection().execute("PRAGMA temp_store").fetchone()[0]
        finally:
            timer.cancel()
            writer.close()

        assert latency < 0.5
        assert "artist_aliases_artist_id_idx" not in _indexes(db_path)
        assert signal.getsignal(signal.SIGINT) is handler
        assert temp_store == 2  # MEMORY, as setup() set it
