"""Tests for CLI error handling and option validation."""

from __future__ import annotations

import gzip
import json
import os
import random
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextvars import Token
from importlib.metadata import version
from pathlib import Path
from typing import BinaryIO, ClassVar
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner, Result

from discogskit import cli, pipeline
from discogskit.cli import app
from discogskit.decompress import DecompressError, XmlLease
from discogskit.entities import ENTITIES
from discogskit.entities._def import ChunkArgs, EntityDef
from discogskit.entities._worker import extract_chunk_to_ipc
from discogskit.writers import OutputExistsError, _staging
from discogskit.writers.jsonl import JSONLWriter
from discogskit.writers.parquet import ParquetWriter
from tests.conftest import (
    ARTISTS_XML,
    LABELS_XML,
    UNICODE_ARTISTS_ROWS,
    UNICODE_ARTISTS_XML,
    fail_after_first_move,
    needs_permissions,
    refuse_hard_links,
    unstyle,
    uses_hard_links,
    write_dump,
)

runner = CliRunner()

# (min, max) --compression-level pyarrow's Codec accepts for each Parquet codec under test — read from
# pyarrow itself, not hard-coded: zstd's range (-131072 to 22) is nothing like gzip's (1 to 9).
_PARQUET_LEVEL_RANGE = {
    codec: (
        pa.Codec.minimum_compression_level(codec),
        pa.Codec.maximum_compression_level(codec),
    )
    for codec in ("brotli", "gzip", "zstd")
}

# Each Parquet codec's own default --compression-level, likewise read from pyarrow rather than hard-coded —
# zstd's Arrow default (1) differs from libzstd's own default (3), and either could change with pyarrow.
_PARQUET_LEVEL_DEFAULT = {
    codec: pa.Codec.default_compression_level(codec)
    for codec in ("brotli", "gzip", "zstd")
}

# A valid-looking .xml.gz filename so detect_entity() succeeds.
_ENTITY_FILE = "discogs_20260301_artists.xml.gz"

# entity -> (a record with an id, one without, one with an empty id)
_RECORDS_WITHOUT_ID = {
    "artists": (
        "<artist><id>1</id></artist>",
        "<artist><name>A</name></artist>",
        "<artist><id/></artist>",
    ),
    "labels": (
        "<label><id>1</id></label>",
        "<label><name>A</name></label>",
        "<label><id/></label>",
    ),
    "masters": (
        '<master id="1"/>',
        "<master><title>A</title></master>",
        '<master id=""/>',
    ),
    "releases": (
        '<release id="1" status="Accepted"/>',
        '<release status="Accepted"/>',
        '<release id="" status="Accepted"/>',
    ),
}


def _make_gz(tmp_path: Path) -> Path:
    """Create a dummy .xml.gz file so path validation passes."""
    gz = tmp_path / _ENTITY_FILE
    gz.write_bytes(b"not a real gz")
    return gz


_COMPRESSIBLE_WORDS = [
    "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "iota", "kappa",
]  # fmt: skip


def _compressible_artists_gz(tmp_path: Path, n: int = 3000) -> Path:
    """A real .xml.gz with enough varied, repetitive text for --compression-level to produce
    measurably different output sizes once converted."""
    rng = random.Random(42)
    gz = tmp_path / _ENTITY_FILE
    records = []
    for i in range(1, n + 1):
        profile = " ".join(rng.choices(_COMPRESSIBLE_WORDS, k=30))
        records.append(
            f"<artist><id>{i}</id><name>Artist {i}</name>"
            f"<profile>{profile}</profile></artist>\n"
        )
    write_dump(gz, "artists", "".join(records))
    return gz


def _widen_console(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stop Rich wrapping a long path mid-name, so assertions can match it whole.

    The shared console reads ``COLUMNS`` each time it prints; ``tests/__init__.py`` drops an inherited one, which it
    would keep instead.
    """
    monkeypatch.setenv("COLUMNS", "1000")


_WRITER_CLOSE_FAILURES = [
    (KeyboardInterrupt(), 130, "Interrupted"),
    (OutputExistsError("x"), 1, "Error: x"),
    (
        DecompressError(Path("discogs_20260301_artists.xml.gz")),
        1,
        "Error: failed to decompress",
    ),
    (RuntimeError("x"), 1, "Error: x"),
]
_WRITER_CLOSE_FAILURE_IDS = [
    "KeyboardInterrupt",
    "OutputExistsError",
    "DecompressError",
    "RuntimeError",
]


class TestNoTracebacks:
    """Every unhandled exception from the pipeline must produce a clean error message."""

    @pytest.mark.parametrize("command", ["convert", "load"])
    @pytest.mark.parametrize(
        ("exc", "message"),
        [
            (AssertionError(), "AssertionError"),
            (MemoryError(), "MemoryError"),
            (RuntimeError("boom"), "boom"),
        ],
        ids=["AssertionError", "MemoryError", "RuntimeError"],
    )
    def test_pipeline_error_without_message_names_its_type(
        self, tmp_path: Path, command: str, exc: Exception, message: str
    ) -> None:
        """An exception whose str() is empty printed a bare ``Error: `` (#209)."""
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run", side_effect=exc),
            patch("discogskit.cli.get_writer"),
        ):
            result = runner.invoke(app, [command, str(gz)])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert type(result.exception) is SystemExit, repr(result.exception)
        assert f"Error: {message}\n" in output

    @pytest.mark.parametrize("command", ["convert", "load"])
    @pytest.mark.parametrize(
        "exc",
        [
            RuntimeError("something broke"),
            TypeError("bad type"),
            ValueError("bad value"),
        ],
        ids=["RuntimeError", "TypeError", "ValueError"],
    )
    def test_unexpected_exception(
        self, tmp_path: Path, command: str, exc: Exception
    ) -> None:
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run", side_effect=exc),
            patch("discogskit.cli.get_writer"),
        ):
            result = runner.invoke(app, [command, str(gz)])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        # CliRunner turns an escaped exception into result.exception with empty output, so
        # SystemExit (from typer.Exit) is what proves the handler caught it.
        assert type(result.exception) is SystemExit, repr(result.exception)
        assert f"Error: {exc}" in output
        assert "Traceback" not in output

    def test_writer_construction_error_without_message_names_its_type(
        self, tmp_path: Path
    ) -> None:
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run") as run,
            patch("discogskit.cli.get_writer", side_effect=MemoryError()),
        ):
            result = runner.invoke(app, ["load", str(gz)])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert type(result.exception) is SystemExit, repr(result.exception)
        assert "Error: MemoryError\n" in output
        run.assert_not_called()


class TestRecordErrorOutput:
    def test_record_error_reaches_output_intact(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """A record error keeps its file, chunk and line through the parse worker process and Rich (#93).

        The id looks like Rich markup, which Rich would otherwise swallow.
        """
        _widen_console(monkeypatch)
        gz = tmp_path / _ENTITY_FILE
        write_dump(
            gz,
            "artists",
            "<artist>\n  <id>1</id>\n</artist>\n<artist>\n  <id>[b]</id>\n</artist>\n",
        )
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "--format",
                "jsonl",
                "--keep-xml",
                "--no-progress",
                "--output",
                str(tmp_path / "out"),
                "--parse-workers",
                "2",
            ],
        )

        # The same chunk parsed in this process gives the message the CLI must print unchanged.
        xml = str(gz.with_suffix(""))
        [(start, end)] = ENTITIES["artists"].find_split_points(xml, 1 << 20)
        with pytest.raises(ValueError) as info:
            extract_chunk_to_ipc(
                ChunkArgs(end=end, entity="artists", file_path=xml, start=start)
            )
        message = str(info.value)
        assert message.startswith(
            f"Invalid <artist> record in {xml} at chunk line 4 (chunk bytes {start}-{end}, id='[b]'): "
        )
        assert result.exit_code == 1
        assert f"Error: {message}" in unstyle(result.output).splitlines()

    @pytest.mark.parametrize("variant", ["empty", "missing"])
    @pytest.mark.parametrize("entity", sorted(_RECORDS_WITHOUT_ID))
    def test_record_without_id_fails(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, entity: str, variant: str
    ) -> None:
        """A record without an id stops `convert` with its line instead of vanishing (#94)."""
        _widen_console(monkeypatch)
        good, missing, empty = _RECORDS_WITHOUT_ID[entity]
        gz = tmp_path / f"discogs_20260301_{entity}.xml.gz"
        write_dump(
            gz,
            entity,
            f"{good}\n{missing if variant == 'missing' else empty}\n",
        )
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "--format",
                "jsonl",
                "--no-progress",
                "--output",
                str(tmp_path / "out"),
                "--parse-workers",
                "1",
            ],
        )
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert re.search(
            rf"^Error: Invalid <{entity[:-1]}> record in .* at chunk line 2 .*: missing or empty id$",
            output,
            re.MULTILINE,
        ), output


class TestWriterAlwaysClosed:
    """writer.close() must run on every exit path: success, user error, or crash."""

    @pytest.mark.parametrize(
        "exc, expected_exit_code, expected_message",
        _WRITER_CLOSE_FAILURES,
        ids=_WRITER_CLOSE_FAILURE_IDS,
    )
    def test_convert_closes_writer_once(
        self,
        tmp_path: Path,
        exc: BaseException,
        expected_exit_code: int,
        expected_message: str,
    ) -> None:
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run", side_effect=exc),
            patch("discogskit.writers.parquet.ParquetWriter.close") as close,
        ):
            result = runner.invoke(app, ["convert", str(gz), "-f", "parquet"])
        assert result.exit_code == expected_exit_code
        assert expected_message in unstyle(result.output)
        close.assert_called_once()

    def test_convert_closes_writer_once_on_success(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        pipeline_result = pipeline.PipelineResult(None, 0.0, 0.0, 0.0, 0.0, 0)
        with (
            patch("discogskit.cli.pipeline.run", return_value=pipeline_result),
            patch("discogskit.writers.parquet.ParquetWriter.close") as close,
        ):
            result = runner.invoke(app, ["convert", str(gz), "-f", "parquet"])
        assert result.exit_code == 0
        assert "0 artists converted" in unstyle(result.output)
        close.assert_called_once()

    @pytest.mark.parametrize(
        "exc, expected_exit_code, expected_message",
        _WRITER_CLOSE_FAILURES,
        ids=_WRITER_CLOSE_FAILURE_IDS,
    )
    def test_load_closes_writer_once(
        self,
        tmp_path: Path,
        exc: BaseException,
        expected_exit_code: int,
        expected_message: str,
    ) -> None:
        gz = _make_gz(tmp_path)
        mock_writer = MagicMock()
        with (
            patch("discogskit.cli.pipeline.run", side_effect=exc),
            patch("discogskit.cli.get_writer", return_value=mock_writer),
        ):
            result = runner.invoke(app, ["load", str(gz)])
        assert result.exit_code == expected_exit_code
        assert expected_message in unstyle(result.output)
        mock_writer.close.assert_called_once()

    def test_load_closes_writer_once_on_success(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        mock_writer = MagicMock()
        pipeline_result = pipeline.PipelineResult(None, 0.0, 0.0, 0.0, 0.0, 0)
        with (
            patch("discogskit.cli.pipeline.run", return_value=pipeline_result),
            patch("discogskit.cli.get_writer", return_value=mock_writer),
        ):
            result = runner.invoke(app, ["load", str(gz)])
        assert result.exit_code == 0
        assert "0 artists loaded" in unstyle(result.output)
        mock_writer.close.assert_called_once()


class TestUncompressedXmlInput:
    @pytest.mark.parametrize("command", ["convert", "load"])
    def test_rejected_before_any_work(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, command: str
    ) -> None:
        """`.xml` used to be accepted, then failed decompression (issue #15)."""
        gz = _make_gz(tmp_path)
        xml = tmp_path / "discogs_20260301_labels.xml"
        xml.write_bytes(b"<labels></labels>")
        _widen_console(monkeypatch)
        with (
            patch("discogskit.cli.pipeline.run") as run,
            patch("discogskit.cli.get_writer"),
        ):
            result = runner.invoke(app, [command, str(gz), str(xml)])
        assert result.exit_code == 1
        assert "uncompressed .xml input is not supported" in unstyle(result.output)
        run.assert_not_called()
        assert xml.read_bytes() == b"<labels></labels>"


class TestUnrecognizedFileExtension:
    def test_directory_still_only_globs_xml_gz(self, tmp_path: Path) -> None:
        """Directory arguments keep globbing *.xml.gz; other files there are ignored."""
        gz = _make_gz(tmp_path)
        (tmp_path / "discogs_20260301_labels.xml.bz2").write_bytes(b"not xml")
        with patch("discogskit.cli.pipeline.run") as run:
            runner.invoke(app, ["convert", str(tmp_path), "-f", "parquet"])
        run.assert_called_once()
        [(config, _writer)] = [call.args for call in run.call_args_list]
        assert config.gz_path == gz

    @pytest.mark.parametrize("command", ["convert", "load"])
    def test_rejected_before_any_work(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, command: str
    ) -> None:
        """A typo'd or unsupported extension (e.g. .bz2) used to be silently skipped."""
        gz = _make_gz(tmp_path)
        # Spaces in the name: the message must reproduce the path exactly, not just unwrapped.
        other = tmp_path / "discogs  20260301 labels.xml.bz2"
        other.write_bytes(b"not xml")
        _widen_console(monkeypatch)
        with (
            patch("discogskit.cli.pipeline.run") as run,
            patch("discogskit.cli.get_writer"),
        ):
            result = runner.invoke(app, [command, str(gz), str(other)])
        assert result.exit_code == 1
        assert f"{other}: not a .xml.gz dump" in unstyle(result.output)
        run.assert_not_called()


def _dump_gz(directory: Path, entity: str, xml: str, date: str = "20260301") -> Path:
    """A real ``discogs_<date>_<entity>.xml.gz`` holding ``xml`` (records without their envelope)."""
    return write_dump(directory / f"discogs_{date}_{entity}.xml.gz", entity, xml)


def _two_months(tmp_path: Path) -> tuple[list[Path], str]:
    dumps = tmp_path / "dumps"
    dumps.mkdir()
    older = _dump_gz(dumps, "artists", ARTISTS_XML, date="20260201")
    newer = _dump_gz(dumps, "artists", ARTISTS_XML)
    return [dumps], f"two inputs for artists: {older} and {newer}"


def _directory_and_its_file(tmp_path: Path) -> tuple[list[Path], str]:
    dumps = tmp_path / "dumps"
    dumps.mkdir()
    gz = _dump_gz(dumps, "artists", ARTISTS_XML)
    return [dumps, gz], f"two inputs for artists: {gz} and {gz}"


def _file_twice(tmp_path: Path) -> tuple[list[Path], str]:
    gz = _dump_gz(tmp_path, "artists", ARTISTS_XML)
    return [gz, gz], f"two inputs for artists: {gz} and {gz}"


def _file_by_another_path(tmp_path: Path) -> tuple[list[Path], str]:
    dumps = tmp_path / "dumps"
    dumps.mkdir()
    gz = _dump_gz(dumps, "artists", ARTISTS_XML)
    other = tmp_path / "dumps" / ".." / "dumps" / gz.name
    return [gz, other], f"two inputs for artists: {gz} and {other}"


def _file_under_another_name(tmp_path: Path) -> tuple[list[Path], str]:
    """A symlink named for another entity still points at the same dump."""
    gz = _dump_gz(tmp_path, "artists", ARTISTS_XML)
    link = tmp_path / "discogs_20260301_labels.xml.gz"
    link.symlink_to(gz)
    return [gz, link], f"same file given twice: {gz} and {link}"


class TestDuplicateInputs:
    """Two inputs for one entity, or one file given twice, fail before any job runs (#102)."""

    @pytest.mark.parametrize("command", ["convert", "load"])
    @pytest.mark.parametrize(
        "case",
        [
            _two_months,
            _directory_and_its_file,
            _file_twice,
            _file_by_another_path,
            _file_under_another_name,
        ],
        ids=lambda case: case.__name__.lstrip("_"),
    )
    def test_rejected_before_any_work(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        command: str,
        case: Callable[[Path], tuple[list[Path], str]],
    ) -> None:
        paths, message = case(tmp_path)
        db = tmp_path / "out.db"
        extra = (
            ["--dsn", str(db)]
            if command == "load"
            else ["--output", str(tmp_path / "out")]
        )
        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, [command, *map(str, paths), *extra])
        assert result.exit_code == 1, unstyle(result.output)
        assert f"Error: {message}\n" in unstyle(result.output)
        run.assert_not_called()
        assert not db.exists()
        assert not (tmp_path / "out").exists()


class TestExistingOutputCheckedUpFront:
    """Existing output for any job fails the run before the first job starts (#102)."""

    @staticmethod
    def _args(target: str, tmp_path: Path) -> list[str]:
        if target == "sqlite":
            return ["load", "--dsn", str(tmp_path / "out.db")]
        return ["convert", "-f", target, "--output", str(tmp_path / "out")]

    @staticmethod
    def _run(args: list[str], *paths: Path) -> Result:
        return runner.invoke(
            app, [*args, *map(str, paths), "--parse-workers", "1", "--no-progress"]
        )

    @pytest.mark.parametrize("target", ["jsonl", "parquet", "sqlite"])
    def test_existing_second_entity_fails_before_first_job(
        self, monkeypatch: pytest.MonkeyPatch, target: str, tmp_path: Path
    ) -> None:
        args = self._args(target, tmp_path)
        artists = _dump_gz(tmp_path, "artists", ARTISTS_XML)
        labels = _dump_gz(tmp_path, "labels", LABELS_XML)
        first = self._run(args, labels)
        assert first.exit_code == 0, unstyle(first.output)

        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = self._run(args, artists, labels)
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        [message] = [line for line in output.splitlines() if line.strip()]
        assert message.startswith("Error: ")
        assert message.endswith("Use --overwrite to replace them.")
        # Every labels table name starts with "label"; none of the artists tables' does.
        assert "(e.g. label" in message
        run.assert_not_called()

    def test_jsonl_output_stops_a_gzip_run(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Uncompressed JSONL counts as existing output for a gzip run too (#248)."""
        args = self._args("jsonl", tmp_path)
        labels = _dump_gz(tmp_path, "labels", LABELS_XML)
        first = self._run(args, labels)
        assert first.exit_code == 0, unstyle(first.output)
        out = tmp_path / "out"
        before = {p: p.read_bytes() for p in out.rglob("*") if p.is_file()}

        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = self._run([*args, "--compression", "gzip"], labels)

        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert "Use --overwrite to replace them." in output
        run.assert_not_called()
        assert {p: p.read_bytes() for p in out.rglob("*") if p.is_file()} == before

    @pytest.mark.parametrize("target", ["jsonl", "parquet", "sqlite"])
    def test_overwrite_replaces_existing_output(
        self, target: str, tmp_path: Path
    ) -> None:
        args = self._args(target, tmp_path)
        artists = _dump_gz(tmp_path, "artists", ARTISTS_XML)
        labels = _dump_gz(tmp_path, "labels", LABELS_XML)
        first = self._run(args, labels)
        assert first.exit_code == 0, unstyle(first.output)

        result = self._run([*args, "--overwrite"], artists, labels)
        output = unstyle(result.output)
        assert result.exit_code == 0, output
        assert "artists converted" in output or "artists loaded" in output
        assert "labels converted" in output or "labels loaded" in output

    def test_overwrite_with_gzip_replaces_jsonl_output(self, tmp_path: Path) -> None:
        """Only the gzip files remain, next to a file discogskit didn't write (#248)."""
        args = self._args("jsonl", tmp_path)
        labels = _dump_gz(tmp_path, "labels", LABELS_XML)
        first = self._run(args, labels)
        assert first.exit_code == 0, unstyle(first.output)
        labels_dir = tmp_path / "out" / "labels"
        (labels_dir / "notes.txt").write_text("keep me")

        result = self._run([*args, "--compression", "gzip", "--overwrite"], labels)

        assert result.exit_code == 0, unstyle(result.output)
        tables = ENTITIES["labels"].table_order
        assert sorted(p.name for p in labels_dir.iterdir()) == sorted(
            [*(f"{table}.jsonl.gz" for table in tables), "notes.txt"]
        )
        assert (labels_dir / "notes.txt").read_text() == "keep me"


class TestOutputAppearingDuringTheRun:
    """Without --overwrite, a file that appears after staging is never replaced (#320)."""

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    def test_file_at_a_destination_path_survives(
        self, fmt: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        gz = _dump_gz(tmp_path, "artists", ARTISTS_XML)
        out = tmp_path / "out"
        entity_dir = out / "artists"
        root, conflict, *rest = [
            f"{table}.{fmt}" for table in ENTITIES["artists"].table_order
        ]
        writer_class = {"jsonl": JSONLWriter, "parquet": ParquetWriter}[fmt]
        finalize = writer_class.finalize

        def lose_the_race_then_finalize(
            self: JSONLWriter | ParquetWriter, entity: EntityDef
        ) -> None:
            entity_dir.mkdir()
            (entity_dir / conflict).write_bytes(b"sentinel\0")
            finalize(self, entity)

        monkeypatch.setattr(writer_class, "finalize", lose_the_race_then_finalize)
        _widen_console(monkeypatch)
        args = ["convert", str(gz), "-f", fmt, "--output", str(out)]
        result = runner.invoke(app, [*args, "--parse-workers", "1", "--no-progress"])

        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert (entity_dir / conflict).read_bytes() == b"sentinel\0"
        assert sorted(p.name for p in entity_dir.iterdir()) == sorted([root, conflict])
        (staging,) = [p for p in out.iterdir() if p != entity_dir]
        assert sorted(p.name for p in staging.iterdir()) == sorted([conflict, *rest])
        assert (
            f"Error: Output file {entity_dir / conflict} already exists: it appeared during the run and was left "
            f"unchanged. 1 of {len(rest) + 2} files were moved into {entity_dir}; the completed files not moved yet "
            f"are in {staging}. Move them by hand, or run again with --overwrite.\n"
        ) in output


class TestInterruptedPublication:
    """Ctrl+C while the files are moved into place leaves complete output, or keeps and names the rest (#327)."""

    # Shares no id with ARTISTS_XML, so a mix of the two runs shows.
    _NEW_XML = """\
<artist><id>3</id><name>B</name><aliases><name id="21">C</name></aliases></artist>
<artist><id>4</id><name>D</name></artist>
"""

    # The options of the earlier run, those of the interrupted one, and the new files' extension.
    _RUNS = pytest.mark.parametrize(
        ("before", "after", "ext"),
        [
            (["-f", "jsonl"], ["-f", "jsonl"], ".jsonl"),
            (
                ["-f", "jsonl"],
                ["-f", "jsonl", "--compression", "gzip"],
                ".jsonl.gz",
            ),
            (["-f", "parquet"], ["-f", "parquet"], ".parquet"),
        ],
        ids=["jsonl", "jsonl-codec-change", "parquet"],
    )

    _TABLES = ENTITIES["artists"].table_order

    @staticmethod
    def _convert(tmp_path: Path, xml: str, *args: str) -> Result:
        gz = _dump_gz(tmp_path, "artists", xml)
        out = str(tmp_path / "out")
        options = ["--output", out, "--parse-workers", "1", "--no-progress"]
        return runner.invoke(app, ["convert", str(gz), *options, *args])

    @staticmethod
    def _ids(path: Path, column: str) -> list[int]:
        if path.suffix == ".parquet":
            return pq.read_table(str(path)).column(column).to_pylist()
        data = path.read_bytes()
        if path.suffix == ".gz":
            data = gzip.decompress(data)
        return [json.loads(line)[column] for line in data.splitlines()]

    @staticmethod
    def _interrupt_after_moves(
        monkeypatch: pytest.MonkeyPatch, interrupt: Callable[[], object]
    ) -> None:
        """Call ``interrupt`` right after each file moved into place, before the commit can count it."""
        move = _staging._move

        def interrupted_move(
            source: Path,
            target: Path,
            *,
            overwrite: bool,
            **probe: Callable[[], object],
        ) -> None:
            move(source, target, overwrite=overwrite, **probe)
            # Only the probes before the run pass on_created.
            if not probe:
                interrupt()

        monkeypatch.setattr(_staging, "_move", interrupted_move)

    def _overwrite(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        before: list[str],
        after: list[str],
        interrupt: Callable[[pytest.MonkeyPatch], None],
    ) -> str:
        """Convert ``ARTISTS_XML``, then ``_NEW_XML`` over it with ``interrupt`` set up. Returns the output, once
        checked for exit code 130."""
        first = self._convert(tmp_path, ARTISTS_XML, *before)
        assert first.exit_code == 0, unstyle(first.output)
        _widen_console(monkeypatch)
        interrupt(monkeypatch)
        handler = signal.getsignal(signal.SIGINT)
        result = self._convert(tmp_path, self._NEW_XML, *after, "--overwrite")
        output = unstyle(result.output)
        assert result.exit_code == 130, output
        assert signal.getsignal(signal.SIGINT) is handler
        return output

    @_RUNS
    @pytest.mark.parametrize("held", [False, True], ids=["raised", "signal"])
    def test_ctrl_c_after_a_move_completes_the_output(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        before: list[str],
        after: list[str],
        ext: str,
        held: bool,
    ) -> None:
        """The move that Ctrl+C lands in counts as done once the file is in place."""

        def interrupt() -> None:
            if not held:
                raise KeyboardInterrupt
            signal.raise_signal(signal.SIGINT)

        output = self._overwrite(
            monkeypatch,
            tmp_path,
            before,
            after,
            lambda patcher: self._interrupt_after_moves(patcher, interrupt),
        )

        entity_dir = tmp_path / "out" / "artists"
        assert list((tmp_path / "out").iterdir()) == [entity_dir]
        assert {p.name for p in entity_dir.iterdir()} == {
            f"{table}{ext}" for table in self._TABLES
        }
        assert self._ids(entity_dir / f"artists{ext}", "id") == [3, 4]
        aliases = entity_dir / f"artist_aliases{ext}"
        assert self._ids(aliases, "artist_id") == [3]
        assert self._ids(aliases, "alias_id") == [21]
        assert (
            f"Interrupted. All {len(self._TABLES)} files are in {entity_dir}, and the output there is complete.\n"
        ) in output

    def test_ctrl_c_before_a_failed_move_names_the_rest(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """A move that fails after Ctrl+C was held back still exits 130, and its message isn't lost."""
        fail_after_first_move(monkeypatch)
        self._interrupt_after_moves(
            monkeypatch, lambda: signal.raise_signal(signal.SIGINT)
        )
        _widen_console(monkeypatch)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert result.exit_code == 130, output
        entity_dir = tmp_path / "out" / "artists"
        (staging,) = [p for p in (tmp_path / "out").iterdir() if p != entity_dir]
        assert len(list(staging.iterdir())) == len(self._TABLES) - 1
        assert f"Interrupted. Moving the output into {entity_dir} failed after 1" in (
            output
        )
        assert f"not moved yet are in {staging}." in output

    @pytest.mark.parametrize("existing", [False, True])
    @pytest.mark.parametrize("during", ["mkdir", "move"])
    def test_ctrl_c_before_the_first_move_changes_nothing(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        during: str,
        existing: bool,
    ) -> None:
        out = tmp_path / "out"
        if existing:
            first = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")
            assert first.exit_code == 0, unstyle(first.output)
        before = {p: p.read_bytes() for p in out.rglob("*") if p.is_file()}
        mkdir = Path.mkdir
        move = _staging._move

        def interrupted_mkdir(path: Path, mode: int = 0o777, **kwargs: bool) -> None:
            if path == out / "artists" and during == "mkdir":
                signal.raise_signal(signal.SIGINT)
            mkdir(path, mode, **kwargs)

        def interrupted_move(
            source: Path,
            target: Path,
            *,
            overwrite: bool,
            **probe: Callable[[], object],
        ) -> None:
            if not probe and during == "move":
                signal.raise_signal(signal.SIGINT)
            move(source, target, overwrite=overwrite, **probe)

        monkeypatch.setattr(Path, "mkdir", interrupted_mkdir)
        monkeypatch.setattr(_staging, "_move", interrupted_move)
        result = self._convert(tmp_path, self._NEW_XML, "-f", "parquet", "--overwrite")

        assert result.exit_code == 130, unstyle(result.output)
        assert "Interrupted — cleaning up" in unstyle(result.output)
        assert {p: p.read_bytes() for p in out.rglob("*") if p.is_file()} == before
        assert out.exists() == existing
        if existing:
            assert [p.name for p in out.iterdir()] == ["artists"]

    @uses_hard_links
    def test_ctrl_c_between_copies_starts_no_other(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        refuse_hard_links(monkeypatch)
        self._interrupt_after_moves(
            monkeypatch, lambda: signal.raise_signal(signal.SIGINT)
        )
        _widen_console(monkeypatch)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert result.exit_code == 130, output
        entity_dir = tmp_path / "out" / "artists"
        assert [p.name for p in entity_dir.iterdir()] == ["artists.parquet"]
        assert f"stopped after 1 of {len(self._TABLES)} files. The completed" in output

    @uses_hard_links
    def test_ctrl_c_between_link_and_unlink_completes_the_output(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Without --overwrite, a move links the file into place, then deletes the staged one."""
        link = os.link
        probe = tmp_path / "probe"
        probe.touch()
        try:
            link(probe, tmp_path / "linked")
        except OSError as exc:
            pytest.skip(f"needs hard links: {exc}")

        def interrupted_link(source: Path, target: Path) -> None:
            link(source, target)
            signal.raise_signal(signal.SIGINT)

        monkeypatch.setattr(os, "link", interrupted_link)
        _widen_console(monkeypatch)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert result.exit_code == 130, output
        entity_dir = tmp_path / "out" / "artists"
        assert list((tmp_path / "out").iterdir()) == [entity_dir]
        assert {p.name for p in entity_dir.iterdir()} == {
            f"{table}.parquet" for table in self._TABLES
        }
        assert f"files are in {entity_dir}, and the output there is complete." in output

    @uses_hard_links
    @pytest.mark.parametrize("copied", [0, 1])
    @pytest.mark.parametrize("close_fails", [False, True])
    def test_ctrl_c_stops_a_copy_and_names_it(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        close_fails: bool,
        copied: int,
    ) -> None:
        """Without hard links, Ctrl+C doesn't wait for a copy, which can take minutes. Closing the copy can then fail,
        as on a full disk."""
        refuse_hard_links(monkeypatch)
        copy = shutil.copyfileobj
        copies: list[object] = []

        def interrupted_copy(source: BinaryIO, target: BinaryIO, length: int) -> None:
            if len(copies) == copied:
                target.write(source.read(10))
                if close_fails:
                    os.close(target.fileno())
                signal.raise_signal(signal.SIGINT)
                raise AssertionError("Ctrl+C didn't stop the copy")
            copies.append(target)
            copy(source, target, length)

        monkeypatch.setattr(shutil, "copyfileobj", interrupted_copy)
        _widen_console(monkeypatch)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert result.exit_code == 130, output
        entity_dir = tmp_path / "out" / "artists"
        (staging,) = [p for p in (tmp_path / "out").iterdir() if p != entity_dir]
        names = [f"{table}.parquet" for table in self._TABLES]
        assert {p.name for p in staging.iterdir()} == set(names[copied:])
        assert {p.name for p in entity_dir.iterdir()} == set(names[: copied + 1])
        assert pq.read_table(str(staging / names[copied])).num_rows
        assert "Interrupted. " in output
        assert f"after {copied} of {len(names)} files" in output
        assert f"incomplete copy at {entity_dir / names[copied]}. " in output
        assert f"The completed files not moved yet are in {staging}." in output

    def test_ctrl_c_twice_after_publication_keeps_the_message(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """The first Ctrl+C lands once every file is in place, just before it's no longer held back, the second as the
        message prints."""
        held_sigint = _staging._held_sigint

        class InterruptedVar:
            get = held_sigint.get
            set = held_sigint.set

            @staticmethod
            def reset(token: Token[_staging._HeldSigint | None]) -> None:
                held_sigint.reset(token)
                signal.raise_signal(signal.SIGINT)

        print_interrupted = cli._print_interrupted

        def interrupted_print(message: str) -> None:
            signal.raise_signal(signal.SIGINT)
            print_interrupted(message)

        monkeypatch.setattr(_staging, "_held_sigint", InterruptedVar)
        monkeypatch.setattr(cli, "_print_interrupted", interrupted_print)
        _widen_console(monkeypatch)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert result.exit_code == 130, output
        entity_dir = tmp_path / "out" / "artists"
        assert list((tmp_path / "out").iterdir()) == [entity_dir]
        assert f"files are in {entity_dir}, and the output there is complete." in output

    @uses_hard_links
    @pytest.mark.parametrize("failure", ["move", "copy"])
    @pytest.mark.parametrize("during", ["unwinding", "printing", "closing"])
    def test_ctrl_c_while_a_run_ends_keeps_the_message(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, during: str, failure: str
    ) -> None:
        """Ctrl+C after a failed move, or a second one after a stopped copy, hides neither the directory with the
        finished files nor the incomplete copy."""
        if failure == "move":
            fail_after_first_move(monkeypatch)
        else:
            refuse_hard_links(monkeypatch)

            def interrupted_copy(
                source: BinaryIO, target: BinaryIO, length: int
            ) -> None:
                target.write(source.read(10))
                signal.raise_signal(signal.SIGINT)

            monkeypatch.setattr(shutil, "copyfileobj", interrupted_copy)
        ended: list[str] = []
        interrupts: list[str] = []

        def interrupted_call(function: Callable[..., object]) -> Callable[..., object]:
            def call(*args: object, **kwargs: object) -> object:
                staged = list((tmp_path / "out").glob("artists.partial-*/artist_*"))
                if staged and (tmp_path / "out" / "artists").exists():
                    interrupts.append(during)
                    signal.raise_signal(signal.SIGINT)
                result = function(*args, **kwargs)
                ended.append(during)
                return result

            return call

        owner, name = {
            "closing": (ParquetWriter, "close"),
            "printing": (cli, "print_text" if failure == "copy" else "error"),
            "unwinding": (XmlLease, "release"),
        }[during]
        monkeypatch.setattr(owner, name, interrupted_call(getattr(owner, name)))
        _widen_console(monkeypatch)
        handler = signal.getsignal(signal.SIGINT)
        result = self._convert(tmp_path, ARTISTS_XML, "-f", "parquet")

        output = unstyle(result.output)
        assert interrupts
        assert ended
        assert result.exit_code == 130, output
        assert signal.getsignal(signal.SIGINT) is handler
        entity_dir = tmp_path / "out" / "artists"
        (staging,) = [p for p in (tmp_path / "out").iterdir() if p != entity_dir]
        assert f"The completed files not moved yet are in {staging}." in output
        if failure == "copy":
            copy = entity_dir / "artists.parquet"
            assert f"There may be an incomplete copy at {copy}." in output

    def test_ctrl_c_while_removing_other_codecs_removes_them_all(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        def interrupt(patcher: pytest.MonkeyPatch) -> None:
            unlink = Path.unlink

            def interrupted_unlink(path: Path, missing_ok: bool = False) -> None:
                unlink(path, missing_ok=missing_ok)
                if path.name == "artists.jsonl":
                    signal.raise_signal(signal.SIGINT)

            patcher.setattr(Path, "unlink", interrupted_unlink)

        jsonl = ["-f", "jsonl"]
        gzipped = [*jsonl, "--compression", "gzip"]
        output = self._overwrite(monkeypatch, tmp_path, jsonl, gzipped, interrupt)

        assert {p.name for p in (tmp_path / "out" / "artists").iterdir()} == {
            f"{table}.jsonl.gz" for table in self._TABLES
        }
        assert "the output there is complete" in output

    @_RUNS
    def test_interrupted_move_keeps_and_names_the_rest(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        before: list[str],
        after: list[str],
        ext: str,
    ) -> None:
        """A ``KeyboardInterrupt`` that wasn't held back, raised before the second file moves."""
        second = f"{self._TABLES[1]}{ext}"

        def interrupt(patcher: pytest.MonkeyPatch) -> None:
            move = _staging._move

            def interrupted_move(
                source: Path,
                target: Path,
                *,
                overwrite: bool,
                **probe: Callable[[], object],
            ) -> None:
                if target.name == second:
                    raise KeyboardInterrupt
                move(source, target, overwrite=overwrite, **probe)

            patcher.setattr(_staging, "_move", interrupted_move)

        output = self._overwrite(monkeypatch, tmp_path, before, after, interrupt)

        entity_dir = tmp_path / "out" / "artists"
        (staging,) = [p for p in (tmp_path / "out").iterdir() if p != entity_dir]
        assert {p.name for p in staging.iterdir()} == {
            f"{table}{ext}" for table in self._TABLES[1:]
        }
        assert self._ids(entity_dir / f"artists{ext}", "id") == [3, 4]
        assert self._ids(staging / f"artist_aliases{ext}", "alias_id") == [21]
        assert (
            f"Interrupted. Moving the output into {entity_dir} stopped after 1 of {len(self._TABLES)} files. The "
            f"completed files not moved yet are in {staging}. Move them by hand, or run again with --overwrite.\n"
        ) in output


class TestSigintHandler:
    """Commands run off the main thread, where no signal handler can be set, and leave the caller's handler as it was."""

    @staticmethod
    def _args(command: str, tmp_path: Path) -> list[str]:
        gz = _dump_gz(tmp_path, "artists", ARTISTS_XML)
        target = (
            ["-f", "parquet", "--output", str(tmp_path / "out")]
            if command == "convert"
            else ["--dsn", str(tmp_path / "out.db")]
        )
        options = ["--parse-workers", "1", "--no-progress"]
        return [command, str(gz), *target, *options]

    @staticmethod
    def _run_in_thread(args: list[str]) -> Result:
        with ThreadPoolExecutor(max_workers=1) as executor:
            return executor.submit(runner.invoke, app, args).result(timeout=60)

    def test_failed_move_off_the_main_thread_names_the_rest(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        fail_after_first_move(monkeypatch)
        _widen_console(monkeypatch)
        result = self._run_in_thread(self._args("convert", tmp_path))

        output = unstyle(result.output)
        assert result.exit_code == 1, output
        (staging,) = (tmp_path / "out").glob("artists.partial-*")
        assert "Error: Moving the output into " in output
        assert f"not moved yet are in {staging}." in output

    @pytest.mark.parametrize("command", ["convert", "load"])
    @pytest.mark.parametrize("custom", [False, True], ids=["default", "custom"])
    @pytest.mark.parametrize("off_main", [False, True], ids=["main", "thread"])
    def test_handler_is_unchanged_after_a_run(
        self, tmp_path: Path, off_main: bool, custom: bool, command: str
    ) -> None:
        def handler(signum: int, frame: object) -> None:
            """Stands for the caller's own."""

        wanted = handler if custom else signal.default_int_handler
        args = self._args(command, tmp_path)
        previous = signal.signal(signal.SIGINT, wanted)
        try:
            result = self._run_in_thread(args) if off_main else runner.invoke(app, args)
            assert signal.getsignal(signal.SIGINT) is wanted
        finally:
            signal.signal(signal.SIGINT, previous)

        assert result.exit_code == 0, unstyle(result.output)


class TestUnwritableOutputCheckedUpFront:
    """convert fails on an output directory it can't write into before decompressing anything (#214)."""

    @staticmethod
    def _convert(fmt: str, out: Path, tmp_path: Path) -> tuple[Result, Path]:
        dumps = tmp_path / "dumps"
        dumps.mkdir()
        gz = _dump_gz(dumps, "artists", ARTISTS_XML)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                fmt,
                "--output",
                str(out),
                "--parse-workers",
                "1",
                "--no-progress",
            ],
        )
        return result, gz

    def _assert_fails_before_decompressing(
        self, fmt: str, out: Path, named: Path, tmp_path: Path
    ) -> None:
        result, gz = self._convert(fmt, out, tmp_path)
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert "Decompress" not in output
        [message] = [line for line in output.splitlines() if line.strip()]
        assert message.startswith(f"Error: Can't write output files into {named}: ")
        assert list(gz.parent.iterdir()) == [gz]

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    def test_output_under_a_regular_file(
        self, monkeypatch: pytest.MonkeyPatch, fmt: str, tmp_path: Path
    ) -> None:
        _widen_console(monkeypatch)
        blocker = tmp_path / "blocker"
        blocker.write_text("")
        out = blocker / "out"
        self._assert_fails_before_decompressing(fmt, out, out, tmp_path)

    @needs_permissions
    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    @pytest.mark.parametrize("mode", [0o500, 0o100], ids=["readable", "unreadable"])
    def test_unwritable_entity_dir(
        self, mode: int, monkeypatch: pytest.MonkeyPatch, fmt: str, tmp_path: Path
    ) -> None:
        """A writable output directory isn't enough when the existing ``<output>/<entity>/`` isn't writable."""
        _widen_console(monkeypatch)
        out = tmp_path / "out"
        entity_dir = out / "artists"
        entity_dir.mkdir(parents=True)
        entity_dir.chmod(mode)
        try:
            self._assert_fails_before_decompressing(fmt, out, entity_dir, tmp_path)
        finally:
            entity_dir.chmod(0o700)
        assert list(out.iterdir()) == [entity_dir]
        assert list(entity_dir.iterdir()) == []

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    @pytest.mark.parametrize("existing", [False, True], ids=["missing", "existing"])
    def test_usable_output_converts_and_leaves_no_probe(
        self, existing: bool, fmt: str, tmp_path: Path
    ) -> None:
        """A missing output directory with missing parents, or an existing empty entity directory, converts."""
        out = tmp_path / "parent" / "out"
        if existing:
            (out / "artists").mkdir(parents=True)
        result, _ = self._convert(fmt, out, tmp_path)
        assert result.exit_code == 0, unstyle(result.output)
        assert [p.name for p in (tmp_path / "parent").iterdir()] == ["out"]
        assert [p.name for p in out.iterdir()] == ["artists"]
        assert sorted(p.name for p in (out / "artists").iterdir()) == sorted(
            f"{table}.{fmt}" for table in ENTITIES["artists"].table_order
        )


# Discogs text is full of BBCode-style tags that Rich reads as markup: an unmatched closer
# raised MarkupError inside the error handler, and matched tags or a bracketed word vanished.
# Rich also turns emoji codes into emoji, and markup.escape() doubles a trailing backslash.
_MARKUP_TEXT = (
    "[b]Bold[/b] [url=https://example.com]link[/url] stray [/b] in [backup] :cd: C:\\"
)


class TestLiteralText:
    """Exception and path text prints verbatim, never as Rich markup (#103)."""

    @staticmethod
    def _assert_clean_error(result: Result, message: str) -> None:
        """Exit 1 through typer.Exit with ``message`` intact, not a MarkupError from the handler."""
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert type(result.exception) is SystemExit, repr(result.exception)
        assert f"Error: {message}\n" in output

    @pytest.mark.parametrize("command", ["convert", "load"])
    @pytest.mark.parametrize("exc_type", [OutputExistsError, RuntimeError])
    def test_pipeline_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        command: str,
        exc_type: type[Exception],
    ) -> None:
        gz = _make_gz(tmp_path)
        _widen_console(monkeypatch)
        with (
            patch("discogskit.cli.pipeline.run", side_effect=exc_type(_MARKUP_TEXT)),
            patch("discogskit.cli.get_writer"),
        ):
            result = runner.invoke(app, [command, str(gz)])
        self._assert_clean_error(result, _MARKUP_TEXT)

    def test_writer_construction_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        gz = _make_gz(tmp_path)
        _widen_console(monkeypatch)
        with (
            patch("discogskit.cli.pipeline.run") as run,
            patch("discogskit.cli.get_writer", side_effect=RuntimeError(_MARKUP_TEXT)),
        ):
            result = runner.invoke(app, ["load", str(gz)])
        self._assert_clean_error(result, _MARKUP_TEXT)
        run.assert_not_called()

    def test_undetectable_entity_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        gz = tmp_path / "discogs_20260301_[backup].xml.gz"
        gz.write_bytes(b"not a real gz")
        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["convert", str(gz)])
        self._assert_clean_error(
            result,
            f"Cannot detect entity from '{gz.name}'. Expected format: "
            "discogs_YYYYMMDD_ENTITY.xml.gz (known entities: artists, labels, masters, releases)",
        )
        run.assert_not_called()

    @pytest.mark.parametrize(
        "name, kind, message",
        [
            ("", "dir", "no .xml.gz files found in {p}"),
            ("discogs_20260301_artists.xml.gz", "missing", "file not found: {p}"),
            (
                "discogs_20260301_artists.xml",
                "file",
                "{p}: uncompressed .xml input is not supported; pass the original .xml.gz dump",
            ),
            ("discogs_20260301_artists.xml.bz2", "file", "{p}: not a .xml.gz dump"),
        ],
        ids=["empty-dir", "missing-file", "uncompressed-xml", "not-xml-gz"],
    )
    def test_path_in_input_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        name: str,
        kind: str,
        message: str,
    ) -> None:
        parent = tmp_path / "dumps [backup]"
        parent.mkdir()
        p = parent / name
        if kind == "file":
            p.write_bytes(b"not xml")
        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["convert", str(p)])
        self._assert_clean_error(result, message.format(p=p))
        run.assert_not_called()

    def test_path_in_status_output(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        parent = tmp_path / "dumps [backup]"
        parent.mkdir()
        gz = parent / "discogs_20260301 [backup]_artists.xml.gz"
        write_dump(gz, "artists", ARTISTS_XML)
        _widen_console(monkeypatch)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                "jsonl",
                "--output",
                str(tmp_path / "out"),
                "--parse-workers",
                "1",
                "--no-progress",
            ],
        )
        output = unstyle(result.output)
        assert result.exit_code == 0, output
        lines = output.splitlines()
        assert f"Artists  {gz.name}" in lines
        assert f"  {'Source':<14s} {gz}" in lines


class TestPreflight:
    @pytest.mark.parametrize(
        "name, kind, extra, message",
        [
            ("", "dir", [], "no .xml.gz files found in {p}"),
            (_ENTITY_FILE, "missing", [], "file not found: {p}"),
            (
                "discogs_20260301_unknown.xml.gz",
                "file",
                [],
                (
                    "Cannot detect entity from 'discogs_20260301_unknown.xml.gz'. Expected format: "
                    "discogs_YYYYMMDD_ENTITY.xml.gz (known entities: artists, labels, masters, releases)"
                ),
            ),
            (
                _ENTITY_FILE,
                "file",
                ["--pg-create-schema"],
                "--pg-create-schema requires --pg-schema.",
            ),
        ],
        ids=[
            "empty-dir",
            "missing-file",
            "unknown-entity",
            "create-schema-without-schema",
        ],
    )
    def test_load_rejects_bad_input_before_opening_the_database(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        name: str,
        kind: str,
        extra: list[str],
        message: str,
    ) -> None:
        """Bad input fails with exit 1 before the writer is built, so no SQLite file is left behind."""
        inputs = tmp_path / "in"
        inputs.mkdir()
        p = inputs / name
        if kind == "file":
            p.write_bytes(b"not a real gz")
        db = tmp_path / "out.db"
        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["load", str(p), "--dsn", str(db), *extra])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert type(result.exception) is SystemExit, repr(result.exception)
        assert f"Error: {message.format(p=p)}\n" in output
        run.assert_not_called()
        assert not db.exists()

    def test_version(self) -> None:
        result = runner.invoke(app, ["--version"])
        assert result.exit_code == 0, result.output
        assert unstyle(result.output) == f"discogskit {version('discogskit')}\n"


class TestFormatAndCompressionOptions:
    @pytest.mark.parametrize(
        "fmt, compression",
        [
            ("jsonl", "brotli"),
            ("jsonl", "snappy"),
            ("jsonl", "zstd"),
            ("parquet", "bzip2"),
            ("jsonl", "lz4"),
            ("jsonl", "GZIP"),
            ("parquet", "bogus"),
            ("parquet", "ZSTD"),
        ],
        ids=[
            "jsonl-brotli",
            "jsonl-snappy",
            "jsonl-zstd",
            "parquet-bzip2",
            "jsonl-unknown",
            "jsonl-wrong-case",
            "parquet-unknown",
            "parquet-wrong-case",
        ],
    )
    def test_compression_not_valid_for_format_is_rejected(
        self, tmp_path: Path, fmt: str, compression: str
    ) -> None:
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(
                app, ["convert", str(gz), "-f", fmt, "--compression", compression]
            )
        assert result.exit_code == 1
        output = unstyle(result.output)
        assert f"unsupported compression '{compression}' for {fmt}" in output
        run.assert_not_called()

    def test_compression_value_is_passed_through_to_writer(
        self, tmp_path: Path
    ) -> None:
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run"),
            patch("discogskit.writers.parquet.ParquetWriter") as writer_cls,
        ):
            runner.invoke(
                app, ["convert", str(gz), "-f", "parquet", "--compression", "gzip"]
            )
        assert writer_cls.call_args.kwargs["compression"] == "gzip"

    def test_format_is_case_insensitive(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        with (
            patch("discogskit.cli.pipeline.run"),
            patch("discogskit.writers.parquet.ParquetWriter") as parquet_cls,
            patch("discogskit.writers.jsonl.JSONLWriter") as jsonl_cls,
        ):
            runner.invoke(app, ["convert", str(gz), "-f", "PARQUET"])
        parquet_cls.assert_called_once()
        jsonl_cls.assert_not_called()

    def test_invalid_format_is_a_usage_error(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["convert", str(gz), "-f", "bogus"])
        assert result.exit_code == 2
        output = unstyle(result.output)
        assert "'bogus'" in output
        assert "'parquet'" in output
        assert "'jsonl'" in output
        run.assert_not_called()

    def test_level_without_compression_names_the_jsonl_default(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Not "none does not support a compression level": the user never passed none (#248)."""
        gz = _make_gz(tmp_path)
        _widen_console(monkeypatch)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(
                app, ["convert", str(gz), "-f", "jsonl", "--compression-level", "5"]
            )
        assert result.exit_code == 1
        assert unstyle(result.output) == (
            "Error: JSONL output is uncompressed by default; --compression-level needs --compression gzip or bzip2.\n"
        )
        run.assert_not_called()


_COUNT_OPTIONS = {
    "convert": ["--chunk-mb", "--parse-workers", "--write-queue"],
    "load": [
        "--chunk-mb",
        "--parse-workers",
        "--pg-index-workers",
        "--pg-write-workers",
        "--write-queue",
    ],
}


class TestOptionMinimums:
    @pytest.mark.parametrize(
        "command, option, value",
        [
            (command, option, value)
            for command, options in _COUNT_OPTIONS.items()
            for option in options
            for value in ("0", "-1")
        ],
    )
    def test_below_one_is_a_usage_error(
        self, tmp_path: Path, command: str, option: str, value: str
    ) -> None:
        """Rejected before any work: a negative --chunk-mb used to loop forever."""
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, [command, str(gz), option, value])
        assert result.exit_code == 2
        output = unstyle(result.output)
        # Typer colors the error panel when it detects CI (GITHUB_ACTIONS). The reason's
        # wording depends on the Typer version (Click's range check before 0.29, Pydantic's after).
        assert f"Invalid value for '{option}'" in output
        run.assert_not_called()

    @pytest.mark.parametrize(
        "option", ["--pg-fk", "--write-workers", "--index-workers"]
    )
    def test_renamed_options_are_no_such_option(
        self, tmp_path: Path, option: str
    ) -> None:
        """Clean cutover (#38): the old pre-rename flag names are gone, not aliased."""
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["load", str(gz), option, "1"])
        assert result.exit_code == 2
        assert "No such option" in unstyle(result.output)
        run.assert_not_called()


class TestFkOption:
    def test_external_reference_stops_the_run_before_the_first_entity(
        self, tmp_path: Path
    ) -> None:
        """With --fk --overwrite, a user table referencing the second entity's tables stops the run before the first
        entity's tables are replaced (#321)."""
        artists = tmp_path / "discogs_20260301_artists.xml.gz"
        labels = tmp_path / "discogs_20260301_labels.xml.gz"
        write_dump(artists, "artists", ARTISTS_XML)
        write_dump(labels, "labels", LABELS_XML)
        db = tmp_path / "out.db"
        args = ["load", str(artists), str(labels), "--dsn", str(db), "--fk"]
        args += ["--parse-workers", "1", "--no-progress"]
        result = runner.invoke(app, args)
        assert result.exit_code == 0, unstyle(result.output)

        conn = sqlite3.connect(db)
        conn.execute("UPDATE artists SET name = 'not replaced'")
        conn.execute(
            "CREATE TABLE my_notes (label_id REFERENCES labels(id) ON DELETE CASCADE)"
        )
        conn.execute("INSERT INTO my_notes SELECT id FROM labels")
        conn.commit()
        before = list(conn.iterdump())
        conn.close()

        result = runner.invoke(app, [*args, "--overwrite"])
        assert result.exit_code == 1
        assert "my_notes references labels" in " ".join(unstyle(result.output).split())
        conn = sqlite3.connect(db)
        after = list(conn.iterdump())
        conn.close()
        assert after == before

    def test_fk_declared_in_sqlite(self, tmp_path: Path) -> None:
        """--fk (renamed from --pg-fk, #38) reaches SQLite: the child tables declare their keys.

        Enforcement is per connection, so it can't be checked once the CLI has closed the database;
        ``test_sqlite_writer.py``'s ``test_fk_rejects_orphan_child_row`` covers it.
        """
        gz = tmp_path / "discogs_20260301_artists.xml.gz"
        write_dump(gz, "artists", ARTISTS_XML)

        db = tmp_path / "out.db"
        result = runner.invoke(
            app,
            [
                "load",
                str(gz),
                "--dsn",
                str(db),
                "--fk",
                "--parse-workers",
                "1",
                "--no-progress",
            ],
        )
        assert result.exit_code == 0, unstyle(result.output)

        conn = sqlite3.connect(db)
        fks = conn.execute("PRAGMA foreign_key_list(artist_aliases)").fetchall()
        conn.close()
        assert len(fks) > 0


class TestProfile:
    """--profile lists a commit row only for writers that time a commit (#118)."""

    @staticmethod
    def _flush_table_rows(output: str) -> list[str]:
        """First cell of each row in the "Per-table flush" table."""
        lines = unstyle(output).splitlines()
        start = next(i for i, line in enumerate(lines) if "Per-table flush" in line)
        # Skip the title, the header row and the rule under it; the table ends at the first blank line.
        rows = []
        for line in lines[start + 3 :]:
            if not line.strip():
                break
            rows.append(line.split()[0])
        return rows

    @staticmethod
    def _artists_gz(tmp_path: Path) -> Path:
        gz = tmp_path / _ENTITY_FILE
        write_dump(gz, "artists", ARTISTS_XML)
        return gz

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    def test_convert_has_no_commit_row(
        self, fmt: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        gz = self._artists_gz(tmp_path)
        _widen_console(monkeypatch)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                fmt,
                "--output",
                str(tmp_path / "out"),
                "--parse-workers",
                "1",
                "--profile",
                "--no-progress",
            ],
        )
        assert result.exit_code == 0, unstyle(result.output)
        assert self._flush_table_rows(result.output) == ENTITIES["artists"].table_order

    def test_sqlite_load_has_commit_row(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        gz = self._artists_gz(tmp_path)
        _widen_console(monkeypatch)
        result = runner.invoke(
            app,
            [
                "load",
                str(gz),
                "--dsn",
                str(tmp_path / "out.db"),
                "--parse-workers",
                "1",
                "--profile",
                "--no-progress",
            ],
        )
        assert result.exit_code == 0, unstyle(result.output)
        assert self._flush_table_rows(result.output) == [
            *ENTITIES["artists"].table_order,
            "commit",
        ]


class TestStrict:
    """--strict fails the run once it has reported every unhandled element, before any output is published (#179)."""

    _TARGETS: ClassVar[list[str]] = ["jsonl", "parquet", "sqlite"]
    _UNHANDLED: ClassVar[str] = (
        '<artist foo="x"><id>99</id><name>X</name>TAIL<new_tag/></artist>\n'
    )

    @staticmethod
    def _args(target: str, gz: Path, tmp_path: Path) -> list[str]:
        if target == "sqlite":
            args = ["load", str(gz), "--dsn", str(tmp_path / "out.db")]
        else:
            args = ["convert", str(gz), "-f", target, "--output", str(tmp_path / "out")]
        return [*args, "--parse-workers", "1", "--no-progress"]

    @staticmethod
    def _artists_gz(tmp_path: Path, *, unhandled: bool) -> Path:
        gz = tmp_path / _ENTITY_FILE
        write_dump(
            gz, "artists", ARTISTS_XML + (TestStrict._UNHANDLED if unhandled else "")
        )
        return gz

    @staticmethod
    def _published(target: str, tmp_path: Path) -> bool:
        """Whether the run published its output: the SQLite indexes ``finalize()`` builds, or the entity's directory
        of files."""
        if target != "sqlite":
            return (tmp_path / "out" / "artists").exists()
        conn = sqlite3.connect(tmp_path / "out.db")
        try:
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        finally:
            conn.close()
        return bool(rows)

    @pytest.mark.parametrize("target", _TARGETS)
    def test_clean_input_with_strict_succeeds(
        self, target: str, tmp_path: Path
    ) -> None:
        gz = self._artists_gz(tmp_path, unhandled=False)
        result = runner.invoke(app, [*self._args(target, gz, tmp_path), "--strict"])
        output = unstyle(result.output)
        assert result.exit_code == 0, output
        assert "Strict" not in output
        assert self._published(target, tmp_path)

    @pytest.mark.parametrize("strict", [True, False])
    def test_records_in_a_nested_container_are_not_loaded(
        self, monkeypatch: pytest.MonkeyPatch, strict: bool, tmp_path: Path
    ) -> None:
        """A strict load committed the nested records as rows before it failed; one with a real record's id failed any
        run as a duplicate (#324)."""
        _widen_console(monkeypatch)
        gz = write_dump(
            tmp_path / _ENTITY_FILE,
            "artists",
            "<artist><id>1</id><artists><artist><id>2</id></artist><artist><id>3</id></artist></artists></artist>\n"
            "<artist><id>2</id></artist>\n",
        )
        args = self._args("sqlite", gz, tmp_path)
        result = runner.invoke(app, [*args, "--strict"] if strict else args)
        output = unstyle(result.output)
        assert result.exit_code == (1 if strict else 0), output
        assert ("unhandled XML element <artists> in <artist>" in output) is strict, (
            output
        )
        conn = sqlite3.connect(tmp_path / "out.db")
        try:
            rows = conn.execute("SELECT id FROM artists ORDER BY id").fetchall()
        finally:
            conn.close()
        assert rows == [(1,), (2,)]

    @pytest.mark.parametrize("target", _TARGETS)
    def test_unhandled_elements_fail_the_run_before_publishing(
        self, monkeypatch: pytest.MonkeyPatch, target: str, tmp_path: Path
    ) -> None:
        _widen_console(monkeypatch)
        gz = self._artists_gz(tmp_path, unhandled=True)
        result = runner.invoke(app, [*self._args(target, gz, tmp_path), "--strict"])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert type(result.exception) is SystemExit, repr(result.exception)
        lines = [line.strip() for line in output.splitlines()]
        reported = [line for line in lines if line.startswith(("Strict", "Error"))]
        assert reported == [
            "Strict         unhandled XML attribute <@foo> in <artist>",
            "Strict         unhandled XML element <new_tag> in <artist>",
            "Strict         unhandled XML text <text()> in <artist>",
            "Error: --strict: 3 unhandled XML paths in <artist>; see the Strict lines above",
        ]
        assert not self._published(target, tmp_path)

    @pytest.mark.parametrize("target", _TARGETS)
    def test_unhandled_elements_without_strict_succeed(
        self, target: str, tmp_path: Path
    ) -> None:
        gz = self._artists_gz(tmp_path, unhandled=True)
        result = runner.invoke(app, self._args(target, gz, tmp_path))
        output = unstyle(result.output)
        assert result.exit_code == 0, output
        assert "Strict" not in output
        assert self._published(target, tmp_path)


class TestMalformedXmlAfterTheLastRecord:
    """A run published output from a dump with a malformed comment at its end, which no parse worker reads, and a load
    with --overwrite dropped the existing tables before it failed on a second document (#328)."""

    @pytest.mark.parametrize(
        "closer, tail, error",
        [
            (
                b"</artists>",
                b"<!-- \0 -->",
                "Malformed XML after the last <artist> record at byte 52: ",
            ),
            *(
                (
                    closer,
                    b"<artists><artist><id>8</id></artist><!-- c --><artist/></artists>",
                    "Unexpected markup at byte 36, before the <artist> record at byte ",
                )
                for closer in (
                    b"</artists>",
                    b"</wrong>",
                    b"</artists\xff>",
                    b"<!-- cut",
                )
            ),
        ],
        ids=[
            "nul-in-comment",
            "second-document",
            "second-document-after-wrong-closer",
            "second-document-after-invalid-utf8-closer",
            "second-document-after-cut-comment",
        ],
    )
    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.parametrize("target", TestStrict._TARGETS)
    def test_fails_before_touching_the_output(
        self,
        monkeypatch: pytest.MonkeyPatch,
        closer: bytes,
        error: str,
        strict: bool,
        tail: bytes,
        target: str,
        tmp_path: Path,
    ) -> None:
        _widen_console(monkeypatch)
        good_dir, bad_dir = tmp_path / "good", tmp_path / "bad"
        good_dir.mkdir()
        bad_dir.mkdir()
        good = write_dump(good_dir / _ENTITY_FILE, "artists", ARTISTS_XML)
        records = b"<artists><artist><id>9</id></artist>"
        bad = bad_dir / _ENTITY_FILE
        bad.write_bytes(gzip.compress(records + closer + b"\n" + tail + b"\n"))
        output = tmp_path / ("out.db" if target == "sqlite" else "out")

        def output_bytes() -> dict[Path, bytes]:
            paths = [output, *output.rglob("*")]
            return {path: path.read_bytes() for path in paths if path.is_file()}

        def run_bad(*options: str) -> None:
            args = [*TestStrict._args(target, bad, tmp_path), *options]
            result = runner.invoke(app, [*args, "--strict"] if strict else args)
            message = unstyle(result.output)
            assert result.exit_code == 1, message
            assert f"{bad.with_suffix('')}: {error}" in message

        run_bad()
        assert not output.exists()

        result = runner.invoke(app, TestStrict._args(target, good, tmp_path))
        assert result.exit_code == 0, unstyle(result.output)
        before = output_bytes()
        assert before
        run_bad("--overwrite")
        assert output_bytes() == before


class TestFailedRunLeavesNoNewOutput:
    """A failed run removes the database file or output directory it created and left empty (#194), never one that
    existed before."""

    @staticmethod
    def _existing_db(db: Path, existing: str) -> bytes | None:
        """Create ``db`` as ``existing`` says (``"none"``, ``"empty"`` or ``"database"``); return its bytes."""
        if existing == "empty":
            db.touch()
        elif existing == "database":
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE mine (x)")
            conn.commit()
            conn.close()
        return db.read_bytes() if db.exists() else None

    @staticmethod
    def _truncated_gz(tmp_path: Path) -> Path:
        records = "".join(
            f"<artist><id>{i}</id><name>Artist {i}</name></artist>\n"
            for i in range(1, 5001)
        )
        data = gzip.compress(f"<artists>\n{records}</artists>".encode())
        gz = tmp_path / _ENTITY_FILE
        gz.write_bytes(data[: len(data) // 2])
        return gz

    @pytest.mark.parametrize("existing", ["none", "empty", "database"])
    def test_ctrl_c_before_load(self, tmp_path: Path, existing: str) -> None:
        db = tmp_path / "out.db"
        before = self._existing_db(db, existing)
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run", side_effect=KeyboardInterrupt):
            result = runner.invoke(app, ["load", str(gz), "--dsn", str(db)])
        assert result.exit_code == 130, unstyle(result.output)
        assert (db.read_bytes() if db.exists() else None) == before

    @pytest.mark.parametrize("output_format", ["jsonl", "parquet"])
    @pytest.mark.parametrize("existing", [False, True])
    def test_failed_convert(
        self, tmp_path: Path, existing: bool, output_format: str
    ) -> None:
        """A run failing after setup() created ``<output>`` (and its missing parents) leaves none of them."""
        out = tmp_path / "parent" / "out"
        if existing:
            out.mkdir(parents=True)
        gz = TestStrict._artists_gz(tmp_path, unhandled=True)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                output_format,
                "--no-progress",
                "--output",
                str(out),
                "--parse-workers",
                "1",
                "--strict",
            ],
        )
        assert result.exit_code == 1, unstyle(result.output)
        if existing:
            assert list(out.iterdir()) == []
        else:
            assert not (tmp_path / "parent").exists()

    @pytest.mark.parametrize("existing", ["none", "empty", "database"])
    def test_truncated_gz(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, existing: str
    ) -> None:
        _widen_console(monkeypatch)
        db = tmp_path / "out.db"
        before = self._existing_db(db, existing)
        gz = self._truncated_gz(tmp_path)
        result = runner.invoke(
            app, ["load", str(gz), "--dsn", str(db), "--no-progress"]
        )
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert f"Error: failed to decompress {gz.name}" in output
        assert (db.read_bytes() if db.exists() else None) == before


class TestSizesInMiB:
    def test_status_lines_report_mib(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Sizes are computed in units of 1,048,576 bytes, so they're labeled MiB (#195)."""
        _widen_console(monkeypatch)
        records = "".join(
            f"<artist><id>{i}</id><name>Artist number {i}</name></artist>\n"
            for i in range(1, 50001)
        )
        xml = f"<artists>\n{records}</artists>".encode()
        gz = tmp_path / _ENTITY_FILE
        gz.write_bytes(gzip.compress(xml))
        out = tmp_path / "out"
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                "jsonl",
                "--output",
                str(out),
                "--no-progress",
                "--chunk-mb",
                "1",
            ],
        )
        output = unstyle(result.output)
        assert result.exit_code == 0, output
        output_bytes = sum(p.stat().st_size for p in (out / "artists").iterdir())
        lines = [line.strip() for line in output.splitlines()]
        assert "Chunk size     1 MiB" in lines
        # A second "Decompress" line reports the time spent decompressing, among the timings.
        expected = f"Decompress     {len(xml) / 2**20:,.1f} MiB ["
        assert any(line.startswith(expected) for line in lines), output
        assert (
            f"Output         {len(ENTITIES['artists'].table_order)} files, "
            f"{output_bytes / 2**20:,.1f} MiB total"
        ) in lines


class TestUnicodeConvert:
    def test_gzip_jsonl_round_trips_unicode_text(self, tmp_path: Path) -> None:
        """Non-ASCII text, entity references and CDATA reach gzip-compressed JSONL intact."""
        gz = tmp_path / _ENTITY_FILE
        write_dump(gz, "artists", UNICODE_ARTISTS_XML)
        out = tmp_path / "out"

        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "--compression",
                "gzip",
                "-f",
                "jsonl",
                "--no-progress",
                "--output",
                str(out),
                "--parse-workers",
                "1",
            ],
        )

        assert result.exit_code == 0, unstyle(result.output)
        for table_name in ENTITIES["artists"].table_order:
            with gzip.open(
                out / "artists" / f"{table_name}.jsonl.gz", "rt", encoding="utf-8"
            ) as f:
                rows = [json.loads(line) for line in f]
            assert rows == UNICODE_ARTISTS_ROWS.get(table_name, []), table_name


class TestCompressionLevel:
    """--compression-level (#32): the level must actually reach the codec through the real CLI."""

    _OUT_PATH: ClassVar[dict[tuple[str, str], str]] = {
        ("jsonl", "bzip2"): "artists/artists.jsonl.bz2",
        ("jsonl", "gzip"): "artists/artists.jsonl.gz",
        ("parquet", "brotli"): "artists/artists.parquet",
        ("parquet", "gzip"): "artists/artists.parquet",
        ("parquet", "zstd"): "artists/artists.parquet",
    }

    def _convert(self, gz: Path, out: Path, *extra_args: str) -> None:
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "--output",
                str(out),
                "--parse-workers",
                "1",
                "--no-progress",
                *extra_args,
            ],
        )
        assert result.exit_code == 0, unstyle(result.output)

    @pytest.mark.parametrize(
        "fmt, compression, low, high",
        [
            ("jsonl", "gzip", 0, 9),
            ("jsonl", "bzip2", 1, 9),
            ("parquet", "brotli", *_PARQUET_LEVEL_RANGE["brotli"]),
            ("parquet", "gzip", *_PARQUET_LEVEL_RANGE["gzip"]),
            ("parquet", "zstd", *_PARQUET_LEVEL_RANGE["zstd"]),
        ],
        ids=[
            "jsonl-gzip",
            "jsonl-bzip2",
            "parquet-brotli",
            "parquet-gzip",
            "parquet-zstd",
        ],
    )
    def test_level_reaches_the_codec(
        self, tmp_path: Path, fmt: str, compression: str, low: int, high: int
    ) -> None:
        """Both boundary levels are accepted, and they produce different output: the level isn't
        accepted and then silently dropped before reaching the real writer."""
        gz = _compressible_artists_gz(tmp_path)
        sizes = {}
        for level in (low, high):
            out = tmp_path / f"out-{level}"
            self._convert(
                gz,
                out,
                "-f",
                fmt,
                "--compression",
                compression,
                "--compression-level",
                str(level),
            )
            sizes[level] = (out / self._OUT_PATH[(fmt, compression)]).stat().st_size
        assert sizes[low] != sizes[high]

    def test_default_jsonl_gzip_is_level_6(self, tmp_path: Path) -> None:
        """Omitting --compression-level keeps #32's gzip-6 default, not the library's level 9."""
        gz = _compressible_artists_gz(tmp_path)
        out_default = tmp_path / "out-default"
        out_level6 = tmp_path / "out-level6"
        self._convert(gz, out_default, "-f", "jsonl", "--compression", "gzip")
        self._convert(
            gz,
            out_level6,
            "-f",
            "jsonl",
            "--compression",
            "gzip",
            "--compression-level",
            "6",
        )
        default_size = (out_default / self._OUT_PATH[("jsonl", "gzip")]).stat().st_size
        level6_size = (out_level6 / self._OUT_PATH[("jsonl", "gzip")]).stat().st_size
        assert default_size == level6_size

    @pytest.mark.parametrize(
        "fmt, compression, library_default",
        [
            ("jsonl", "bzip2", 9),
            ("parquet", "brotli", _PARQUET_LEVEL_DEFAULT["brotli"]),
            ("parquet", "gzip", _PARQUET_LEVEL_DEFAULT["gzip"]),
            ("parquet", "zstd", _PARQUET_LEVEL_DEFAULT["zstd"]),
        ],
        ids=["jsonl-bzip2", "parquet-brotli", "parquet-gzip", "parquet-zstd"],
    )
    def test_default_other_codecs_match_their_own_library_default(
        self, tmp_path: Path, fmt: str, compression: str, library_default: int
    ) -> None:
        """Omitting --compression-level leaves every codec but JSONL gzip at its own library default."""
        gz = _compressible_artists_gz(tmp_path)
        out_default = tmp_path / "out-default"
        out_explicit = tmp_path / "out-explicit"
        self._convert(gz, out_default, "-f", fmt, "--compression", compression)
        self._convert(
            gz,
            out_explicit,
            "-f",
            fmt,
            "--compression",
            compression,
            "--compression-level",
            str(library_default),
        )
        default_size = (out_default / self._OUT_PATH[(fmt, compression)]).stat().st_size
        explicit_size = (
            (out_explicit / self._OUT_PATH[(fmt, compression)]).stat().st_size
        )
        assert default_size == explicit_size

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    def test_rejects_level_for_none(self, tmp_path: Path, fmt: str) -> None:
        gz = _make_gz(tmp_path)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                fmt,
                "--compression",
                "none",
                "--compression-level",
                "5",
            ],
        )
        assert result.exit_code == 1
        output = unstyle(result.output)
        assert "none does not support a compression level." in output

    def test_rejects_level_for_snappy(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                "parquet",
                "--compression",
                "snappy",
                "--compression-level",
                "5",
            ],
        )
        assert result.exit_code == 1
        output = unstyle(result.output)
        assert "snappy does not support a compression level." in output

    @pytest.mark.parametrize(
        "fmt, compression, level",
        [
            ("jsonl", "gzip", -1),
            ("jsonl", "gzip", 10),
            ("jsonl", "bzip2", 0),
            ("jsonl", "bzip2", 10),
            ("parquet", "brotli", _PARQUET_LEVEL_RANGE["brotli"][0] - 1),
            ("parquet", "brotli", _PARQUET_LEVEL_RANGE["brotli"][1] + 1),
            ("parquet", "gzip", _PARQUET_LEVEL_RANGE["gzip"][0] - 1),
            ("parquet", "gzip", _PARQUET_LEVEL_RANGE["gzip"][1] + 1),
            ("parquet", "zstd", _PARQUET_LEVEL_RANGE["zstd"][0] - 1),
            ("parquet", "zstd", _PARQUET_LEVEL_RANGE["zstd"][1] + 1),
        ],
        ids=[
            "jsonl-gzip-low",
            "jsonl-gzip-high",
            "jsonl-bzip2-low",
            "jsonl-bzip2-high",
            "parquet-brotli-low",
            "parquet-brotli-high",
            "parquet-gzip-low",
            "parquet-gzip-high",
            "parquet-zstd-low",
            "parquet-zstd-high",
        ],
    )
    def test_rejects_out_of_range_level(
        self, tmp_path: Path, fmt: str, compression: str, level: int
    ) -> None:
        gz = _make_gz(tmp_path)
        result = runner.invoke(
            app,
            [
                "convert",
                str(gz),
                "-f",
                fmt,
                "--compression",
                compression,
                "--compression-level",
                str(level),
            ],
        )
        assert result.exit_code == 1
        assert "is out of range for" in unstyle(result.output)

    def test_format_compression_mismatch_error_still_wins(self, tmp_path: Path) -> None:
        """An invalid format/compression pairing is rejected before --compression-level is even looked at."""
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(
                app,
                [
                    "convert",
                    str(gz),
                    "-f",
                    "jsonl",
                    "--compression",
                    "zstd",
                    "--compression-level",
                    "5",
                ],
            )
        assert result.exit_code == 1
        output = unstyle(result.output)
        assert "unsupported compression 'zstd' for jsonl" in output
        assert "compression-level" not in output
        run.assert_not_called()


class TestLoadRejectsPostgreSqlOnlyOptionsForSqlite:
    """get_writer()'s SQLite rejection must track the CLI's actual flag names, not copied literals."""

    def test_defaults_do_not_trigger_rejection(self, tmp_path: Path) -> None:
        gz = _make_gz(tmp_path)
        db = tmp_path / "out.db"
        pipeline_result = pipeline.PipelineResult(None, 0.0, 0.0, 0.0, 0.0, 0)
        with patch("discogskit.cli.pipeline.run", return_value=pipeline_result):
            result = runner.invoke(app, ["load", str(gz), "--dsn", str(db)])
        assert result.exit_code == 0, unstyle(result.output)

    @pytest.mark.parametrize(
        "flag, value",
        [
            ("--pg-create-schema", None),
            ("--pg-index-workers", "4"),
            ("--pg-schema", "custom"),
            ("--pg-unlogged", None),
            ("--pg-write-workers", "3"),
        ],
        ids=["create-schema", "index-workers", "schema", "unlogged", "write-workers"],
    )
    def test_rejects_each_postgresql_only_flag(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        flag: str,
        value: str | None,
    ) -> None:
        _widen_console(monkeypatch)
        gz = _make_gz(tmp_path)
        db = tmp_path / "out.db"
        args = ["load", str(gz), "--dsn", str(db), flag]
        if value is not None:
            args.append(value)
        if flag == "--pg-create-schema":
            # --pg-create-schema requires --pg-schema; add it so the rejection under test
            # (not the --pg-create-schema/--pg-schema pairing check) is the one that fires.
            args += ["--pg-schema", "custom"]
        pipeline_result = pipeline.PipelineResult(None, 0.0, 0.0, 0.0, 0.0, 0)
        with patch("discogskit.cli.pipeline.run", return_value=pipeline_result):
            result = runner.invoke(app, args)
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert flag in output
        assert "can only be used with PostgreSQL, not a SQLite DSN." in output

    def test_unknown_flag_is_a_typer_error_not_a_rejection(
        self, tmp_path: Path
    ) -> None:
        """A made-up flag must fail via Typer's own parsing (exit 2), not look like our exit-1 rejection."""
        gz = _make_gz(tmp_path)
        db = tmp_path / "out.db"
        result = runner.invoke(
            app, ["load", str(gz), "--dsn", str(db), "--pg-bogus-option"]
        )
        output = unstyle(result.output)
        assert result.exit_code == 2, output
        assert "No such option" in output


class TestLoadRejectsInMemorySqlite:
    @pytest.mark.parametrize(
        "dsn",
        [
            "sqlite:///:memory:",
            "sqlite:///:MEMORY:",
            "sqlite:///file::memory:",
            "sqlite:///file::memory:%00.db",
            "file::memory:#discogs.db",
        ],
    )
    def test_fails_before_decompressing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dsn: str
    ) -> None:
        """The whole load would go into a private database and be discarded when the process exits."""
        _widen_console(monkeypatch)
        monkeypatch.chdir(tmp_path)
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["load", str(gz), "--dsn", dsn])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert f"Invalid SQLite DSN: {dsn!r} names an in-memory database" in output
        run.assert_not_called()
        assert list(tmp_path.iterdir()) == [gz]


class TestLoadHidesPasswordInMalformedPostgreSqlDsn:
    @pytest.mark.parametrize(
        "dsn, shown",
        [
            (
                "postgresql://user:s3%zzcr3t@localhost/discogs",
                "postgresql://user:***@localhost/discogs",
            ),
            (
                "postgresql://user:s3cr3t@[::1]x/discogs",
                "postgresql://user:***@[::1]x/discogs",
            ),
            (
                "postgresql://us#er:s3cr3t@[::1]x/discogs",
                "postgresql://us#er:***@[::1]x/discogs",
            ),
        ],
    )
    def test_fails_without_printing_the_password(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dsn: str, shown: str
    ) -> None:
        """libpq quotes the token it can't parse, or the whole URI, in its error (#207)."""
        _widen_console(monkeypatch)
        gz = _make_gz(tmp_path)
        with patch("discogskit.cli.pipeline.run") as run:
            result = runner.invoke(app, ["load", str(gz), "--dsn", dsn])
        output = unstyle(result.output)
        assert result.exit_code == 1, output
        assert f"Invalid PostgreSQL DSN: {shown!r}." in output
        assert "s3" not in output
        assert "cr3t" not in output
        run.assert_not_called()


class TestConsoleScriptEntryPoint:
    def test_loads_in_a_fresh_interpreter(self) -> None:
        """Tools that load console scripts through importlib.metadata must get the Typer app.

        A fresh interpreter, because importing ``discogskit.cli`` here (as this module does) sets the
        package's ``cli`` attribute and hides a ``discogskit:cli.app`` entry point that fails elsewhere.
        """
        code = (
            "from importlib.metadata import entry_points\n"
            "import typer\n"
            "app = entry_points(group='console_scripts')['discogskit'].load()\n"
            "assert isinstance(app, typer.Typer), app\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, check=False, text=True
        )
        assert result.returncode == 0, result.stderr


# The real CLI in a fresh interpreter whose stdout is a pipe, with every chunk write slowed down.
_SLOW_WRITE_CLI = """\
import sys
import time

from discogskit.cli import app
from discogskit.writers.jsonl import JSONLWriter

real_write_chunk = JSONLWriter.write_chunk


def slow_write_chunk(self, tables):
    time.sleep(0.5)
    return real_write_chunk(self, tables)


JSONLWriter.write_chunk = slow_write_chunk
app(sys.argv[1:], prog_name="discogskit")
"""


class TestPipedOutput:
    def test_chunk_lines_arrive_as_each_chunk_is_written(self, tmp_path: Path) -> None:
        """Off a terminal, the default run prints per-chunk lines, each as its chunk is written, not all at exit
        (#105)."""
        gz = tmp_path / _ENTITY_FILE
        records = b"".join(
            b"<artist><id>%d</id><name>Artist %d</name></artist>\n" % (i, i)
            for i in range(1, 50_001)
        )
        write_dump(gz, "artists", records, compresslevel=1)
        args = ["convert", str(gz), "-f", "jsonl", "--output", str(tmp_path / "out")]
        args += ["--chunk-mb", "1", "--parse-workers", "1"]

        arrivals = []
        with subprocess.Popen(
            [sys.executable, "-c", _SLOW_WRITE_CLI, *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as proc:
            assert proc.stdout is not None
            output = []
            for line in proc.stdout:
                output.append(line)
                if line.startswith("  chunk "):
                    arrivals.append((time.monotonic(), proc.poll()))
        assert proc.returncode == 0, "".join(output)

        # Each chunk write takes 0.5 s, so lines that arrive as written are spread out, the first while the run
        # is still going.
        assert len(arrivals) >= 3, "".join(output)
        assert arrivals[0][1] is None
        assert arrivals[-1][0] - arrivals[0][0] >= 0.4 * (len(arrivals) - 1)
