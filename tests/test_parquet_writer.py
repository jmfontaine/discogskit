"""Tests for ParquetWriter full lifecycle."""

from __future__ import annotations

import errno
import os
import re
import shutil
import signal
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

import pyarrow.parquet as pq
import pytest

from discogskit.writers import OutputExistsError, _staging
from discogskit.writers._staging import StagedFiles
from discogskit.writers.parquet import ParquetWriter
from tests.conftest import (
    empty_ipc,
    fail_after_first_move,
    ipc_to_record_batches,
    needs_permissions,
    refuse_hard_links,
    uses_hard_links,
)

if TYPE_CHECKING:
    import pyarrow as pa

    from discogskit.entities import EntityDef


class TestParquetWriter:
    def test_full_lifecycle(self, tmp_path, entity, ipc_dict):
        writer = ParquetWriter(str(tmp_path))
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        entity_dir = tmp_path / "artists"
        for table_name in entity.table_order:
            path = entity_dir / f"{table_name}.parquet"
            assert path.exists()

        # Read back and verify content
        artists_table = pq.read_table(str(entity_dir / "artists.parquet"))
        assert artists_table.num_rows == 2
        assert artists_table.column("id").to_pylist() == [1, 2]
        assert artists_table.column("name").to_pylist() == ["DJ Test", "Minimal Artist"]

        # Every table's schema, nullability included, round-trips
        for table_name in entity.table_order:
            read_table = pq.read_table(str(entity_dir / f"{table_name}.parquet"))
            assert read_table.schema.equals(entity.schemas[table_name]), table_name

    def test_write_chunk_records_table_timings(self, tmp_path, entity, ipc_dict):
        """write_chunk returns per-table flush timing."""
        writer = ParquetWriter(str(tmp_path))
        try:
            writer.setup(entity)
            timings = writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        assert "artists" in timings
        assert all(v >= 0 for v in timings.values())

    def test_empty_batch_records_table_timings(self, tmp_path, entity):
        """Empty batches still get a timing entry."""
        writer = ParquetWriter(str(tmp_path))
        try:
            writer.setup(entity)
            timings = writer.write_chunk(ipc_to_record_batches(empty_ipc("artists")))
            writer.finalize(entity)
        finally:
            writer.close()

        assert "artists" in timings

    def test_close_without_finalize_leaves_no_output(self, tmp_path, entity, ipc_dict):
        """A run that fails before finalize() leaves no final-named or staged files, nor the directory it created."""
        out = tmp_path / "out"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.close()

        assert not out.exists()

    def test_close_after_chdir_removes_only_the_directory_it_created(
        self, monkeypatch, tmp_path, entity
    ):
        """A relative output is removed where it was created, not under the new working directory."""
        (tmp_path / "a").mkdir()
        (tmp_path / "b" / "out").mkdir(parents=True)
        monkeypatch.chdir(tmp_path / "a")
        writer = ParquetWriter("out")
        writer.setup(entity)
        monkeypatch.chdir(tmp_path / "b")
        writer.close()

        assert list((tmp_path / "a").iterdir()) == []
        assert (tmp_path / "b" / "out").is_dir()

    def test_close_removes_only_directories_it_made(self, tmp_path, entity):
        """``missing/../existing`` names a directory that existed before: only ``missing`` was created."""
        (tmp_path / "existing").mkdir()
        writer = ParquetWriter(str(tmp_path / "missing" / ".." / "existing"))
        writer.setup(entity)
        writer.close()

        assert [p.name for p in tmp_path.iterdir() if p.is_dir()] == ["existing"]
        assert list((tmp_path / "existing").iterdir()) == []

    def test_setup_survives_another_run_removing_the_output_dir(
        self, monkeypatch, tmp_path, entity, ipc_dict
    ):
        """Another run that fails can remove the empty output directory between its creation and the staging one's."""
        out = tmp_path / "out"
        mkdtemp = tempfile.mkdtemp
        removed = []

        def remove_then_mkdtemp(*args, **kwargs):
            if not removed:
                out.rmdir()
                removed.append(True)
            return mkdtemp(*args, **kwargs)

        monkeypatch.setattr(tempfile, "mkdtemp", remove_then_mkdtemp)
        writer = ParquetWriter(str(out))
        try:
            writer.setup(entity)
            writer.write_chunk(ipc_to_record_batches(ipc_dict))
            writer.finalize(entity)
        finally:
            writer.close()

        assert removed
        assert pq.read_table(str(out / "artists" / "artists.parquet")).num_rows == 2

    def test_setup_survives_another_run_removing_a_parent_dir(
        self, monkeypatch, tmp_path, entity
    ):
        """Another run that fails can remove an empty parent between its creation and the output directory's."""
        parent = tmp_path / "parent"
        out = parent / "out"
        mkdir = Path.mkdir
        removed = []

        def remove_parent_then_mkdir(self, *args, **kwargs):
            if self == out and not removed:
                parent.rmdir()
                removed.append(True)
            return mkdir(self, *args, **kwargs)

        monkeypatch.setattr(Path, "mkdir", remove_parent_then_mkdir)
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        monkeypatch.undo()
        writer.close()

        assert removed
        assert list(tmp_path.iterdir()) == []

    def test_setup_gives_up_when_the_output_dir_keeps_vanishing(
        self, monkeypatch, tmp_path
    ):
        """Staging retries a bounded number of times, then fails instead of retrying forever."""
        attempts = []

        def vanishing_mkdtemp(*args, **kwargs):
            attempts.append(True)
            raise FileNotFoundError(
                errno.ENOENT, os.strerror(errno.ENOENT), str(tmp_path / "out")
            )

        monkeypatch.setattr(tempfile, "mkdtemp", vanishing_mkdtemp)
        with pytest.raises(OSError, match="Can't write output files into"):
            StagedFiles(
                tmp_path / "out", "artists", ["artists.parquet"], overwrite=False
            )

        assert len(attempts) == _staging._STAGING_ATTEMPTS
        assert list(tmp_path.iterdir()) == []

    def test_setup_uses_an_output_dir_another_run_just_created(
        self, monkeypatch, tmp_path
    ):
        """A directory another run creates between the check and the mkdir() is used, and isn't this run's to remove."""
        out = tmp_path / "out"
        mkdir = Path.mkdir

        def mkdir_lost_to_another_run(self, *args, **kwargs):
            mkdir(self, *args, **kwargs)
            if self == out:
                raise FileExistsError(
                    errno.EEXIST, os.strerror(errno.EEXIST), str(self)
                )

        monkeypatch.setattr(Path, "mkdir", mkdir_lost_to_another_run)
        staged = StagedFiles(out, "artists", ["artists.parquet"], overwrite=False)
        monkeypatch.undo()
        assert staged.staging_dir.parent == out
        staged.discard()

        assert out.is_dir()
        assert list(out.iterdir()) == []

    def test_discard_skips_a_created_dir_another_run_already_removed(self, tmp_path):
        """Cleanup goes on to the parents when another run that failed removed a directory first."""
        out = tmp_path / "parent" / "out"
        staged = StagedFiles(out, "artists", ["artists.parquet"], overwrite=False)
        staged.staging_dir.rmdir()
        out.rmdir()
        staged.discard()

        assert list(tmp_path.iterdir()) == []

    def test_close_after_interrupted_commit_removes_the_dirs_it_created(
        self, monkeypatch, tmp_path, entity, ipc_dict
    ):
        """Ctrl+C before the first file moves leaves neither ``<output>`` nor ``<output>/<entity>``."""
        out = tmp_path / "out"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))

        def interrupt(source: Path, target: Path, *, overwrite: bool) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(_staging, "_move", interrupt)
        try:
            with pytest.raises(KeyboardInterrupt):
                writer.finalize(entity)
        finally:
            writer.close()

        assert not out.exists()

    def test_commit_interrupted_as_it_fails_still_names_the_kept_files(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Ctrl+C landing as soon as its handler is back doesn't replace the message, nor touch another run's file."""
        staged = StagedFiles(tmp_path, "artists", ["a", "b"], overwrite=False)
        for name in staged.filenames:
            staged.path(name).write_bytes(b"new")
        staged.final_dir.mkdir()
        (staged.final_dir / "b").write_bytes(b"theirs")
        set_handler = signal.signal
        handler = signal.getsignal(signal.SIGINT)

        def interrupted_set_handler(signum: int, wanted: signal.Handlers) -> object:
            previous = set_handler(signum, wanted)
            if wanted is handler:
                signal.raise_signal(signal.SIGINT)
            return previous

        monkeypatch.setattr(signal, "signal", interrupted_set_handler)
        with pytest.raises(KeyboardInterrupt, match=re.escape(str(staged.staging_dir))):
            staged.commit()
        staged.discard()

        assert (staged.final_dir / "a").read_bytes() == b"new"
        assert (staged.final_dir / "b").read_bytes() == b"theirs"
        assert staged.path("b").read_bytes() == b"new"

    @pytest.mark.parametrize("ignored", [False, True], ids=["handled", "ignored"])
    def test_commit_respects_the_callers_sigint_handling(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, ignored: bool
    ) -> None:
        """A handler that doesn't raise gets the Ctrl+C once the files are in place; an ignored one stays ignored."""
        staged = StagedFiles(tmp_path, "artists", ["a", "b", "c"], overwrite=True)
        for name in staged.filenames:
            staged.path(name).write_bytes(b"new")
        move = _staging._move

        def interrupted_move(source: Path, target: Path, *, overwrite: bool) -> None:
            move(source, target, overwrite=overwrite)
            if target.name == "b":
                signal.raise_signal(signal.SIGINT)

        monkeypatch.setattr(_staging, "_move", interrupted_move)
        seen: list[list[str]] = []

        def handler(signum: int, frame: object) -> None:
            seen.append(sorted(p.name for p in staged.final_dir.iterdir()))

        wanted = signal.SIG_IGN if ignored else handler
        previous = signal.signal(signal.SIGINT, wanted)
        try:
            assert staged.commit() == 9
            assert signal.getsignal(signal.SIGINT) == wanted
        finally:
            signal.signal(signal.SIGINT, previous)

        assert seen == ([] if ignored else [["a", "b", "c"]])

    def test_failed_staging_setup_removes_the_dirs_it_created(
        self, monkeypatch, tmp_path, entity
    ):
        """setup() failing after creating ``<output>`` leaves no writer state to clean up, so it removes it itself."""
        out = tmp_path / "parent" / "out"

        def no_space(*args, **kwargs):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(tempfile, "mkdtemp", no_space)
        writer = ParquetWriter(str(out))
        with pytest.raises(OSError, match="No space left"):
            writer.setup(entity)
        writer.close()

        assert not (tmp_path / "parent").exists()

    @needs_permissions
    @pytest.mark.parametrize("existing", [False, True], ids=["fresh", "existing"])
    def test_unwritable_output_dir_is_named(self, tmp_path, entity, existing):
        """Like the check on an existing entity directory, the error names the output directory, not a temp path."""
        locked = tmp_path / "locked"
        out = locked / "out" if not existing else locked
        locked.mkdir()
        locked.chmod(0o500)
        writer = ParquetWriter(str(out))
        try:
            with pytest.raises(OSError) as excinfo:
                writer.setup(entity)
        finally:
            writer.close()
            locked.chmod(0o700)
        assert str(excinfo.value) == (
            f"Can't write output files into {out}: Permission denied"
        )
        assert list(locked.iterdir()) == []

    @needs_permissions
    def test_unwritable_entity_dir_fails_in_setup(self, tmp_path, entity):
        """commit() couldn't move files into it, so setup() fails, before any parsing."""
        out = tmp_path / "out"
        entity_dir = out / "artists"
        entity_dir.mkdir(parents=True)
        entity_dir.chmod(0o500)
        writer = ParquetWriter(str(out))
        try:
            with pytest.raises(OSError, match=re.escape(str(entity_dir))):
                writer.setup(entity)
        finally:
            writer.close()
            entity_dir.chmod(0o700)
        assert [p.name for p in out.iterdir()] == ["artists"]
        assert list(entity_dir.iterdir()) == []

    def test_failed_commit_keeps_staged_files(
        self, monkeypatch, tmp_path, entity, ipc_dict
    ):
        """A move failing after setup() keeps the finished files and names their directory."""
        out = tmp_path / "out"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        fail_after_first_move(monkeypatch)
        try:
            with pytest.raises(OSError, match="completed files") as excinfo:
                writer.finalize(entity)
        finally:
            writer.close()

        root, *children = [f"{t}.parquet" for t in entity.table_order]
        assert [p.name for p in (out / "artists").iterdir()] == [root]
        (staging,) = [p for p in out.iterdir() if p.name != "artists"]
        assert str(staging) in str(excinfo.value)
        assert sorted(p.name for p in staging.iterdir()) == sorted(children)
        aliases = pq.read_table(str(staging / "artist_aliases.parquet"))
        assert aliases.column("alias_id").to_pylist() == [10]

    def test_failed_first_move_removes_the_entity_dir_it_created(
        self, monkeypatch, tmp_path, entity, ipc_dict
    ):
        """No file reached ``<output>/<entity>/``, so it goes; the staged files stay, outside it."""
        out = tmp_path / "out"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))

        def fail(source: Path, target: Path, *, overwrite: bool) -> None:
            raise OSError(18, "Invalid cross-device link")

        monkeypatch.setattr(_staging, "_move", fail)
        try:
            with pytest.raises(OSError, match="after 0 of"):
                writer.finalize(entity)
        finally:
            writer.close()

        (staging,) = out.iterdir()
        assert staging.name.startswith("artists.partial-")

    def test_dangling_symlink_at_a_destination_path_survives(
        self, tmp_path: Path
    ) -> None:
        """A symlink to a missing file is output too: moving a file there would replace the link (#320)."""
        out = tmp_path / "out"
        staged = StagedFiles(out, "artists", ["artists.parquet"], overwrite=False)
        staged.path("artists.parquet").write_bytes(b"new")
        link = out / "artists" / "artists.parquet"
        link.parent.mkdir()
        link.symlink_to(tmp_path / "missing")
        with pytest.raises(OutputExistsError):
            staged.commit()
        staged.discard()

        assert link.readlink() == tmp_path / "missing"
        assert staged.path("artists.parquet").read_bytes() == b"new"

    @uses_hard_links
    def test_failed_copy_never_deletes_what_is_at_its_path(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        ipc_dict: dict[str, pa.Buffer],
    ) -> None:
        """On a filesystem without hard links, a file that replaced the copy before it failed survives (#320)."""
        refuse_hard_links(monkeypatch)
        out = tmp_path / "out"
        published = out / "artists" / "artists.parquet"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))

        def run_out_of_space(source: BinaryIO, target: BinaryIO, length: int) -> None:
            target.write(source.read(10))
            other = tmp_path / "other"
            other.write_bytes(b"sentinel\0")
            os.replace(other, published)
            # Closing the copy then fails too, as it does on a full disk.
            os.close(target.fileno())
            raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))

        monkeypatch.setattr(shutil, "copyfileobj", run_out_of_space)
        try:
            with pytest.raises(
                OSError, match=re.escape(f"an incomplete copy at {published}. ")
            ):
                writer.finalize(entity)
        finally:
            writer.close()

        assert published.read_bytes() == b"sentinel\0"
        (staging,) = [p for p in out.iterdir() if p != published.parent]
        assert sorted(p.name for p in staging.iterdir()) == sorted(
            f"{t}.parquet" for t in entity.table_order
        )
        assert pq.read_table(str(staging / "artists.parquet")).num_rows == 2

    @uses_hard_links
    @pytest.mark.parametrize("code", [errno.ENOSPC, errno.EBADF], ids=["copy", "close"])
    def test_failed_probe_copy_leaves_nothing_behind(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        code: int,
    ) -> None:
        """check() removes its probe from the entity directory even if copying it there, or closing the file copied,
        fails (#320)."""
        refuse_hard_links(monkeypatch)
        entity_dir = tmp_path / "out" / "artists"
        entity_dir.mkdir(parents=True)

        def fail(source: BinaryIO, target: BinaryIO, length: int) -> None:
            if code == errno.EBADF:
                os.close(source.fileno())  # Closing source then fails with EBADF.
            else:
                raise OSError(code, os.strerror(code))

        monkeypatch.setattr(shutil, "copyfileobj", fail)
        writer = ParquetWriter(str(tmp_path / "out"))
        with pytest.raises(OSError) as excinfo:
            writer.check(entity)
        writer.close()

        assert str(excinfo.value) == (
            f"Can't write output files into {entity_dir}: {os.strerror(code)}"
        )
        assert [p.name for p in (tmp_path / "out").iterdir()] == ["artists"]
        assert list(entity_dir.iterdir()) == []

    @uses_hard_links
    def test_file_already_at_the_probe_path_survives(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, entity: EntityDef
    ) -> None:
        """check() fails without deleting a file that already has its probe's name (#320)."""
        entity_dir = tmp_path / "out" / "artists"
        entity_dir.mkdir(parents=True)
        link = os.link

        def link_after_losing_the_race(src: Path, dst: Path) -> None:
            dst.write_bytes(b"sentinel\0")
            link(src, dst)

        monkeypatch.setattr(os, "link", link_after_losing_the_race)
        writer = ParquetWriter(str(tmp_path / "out"))
        with pytest.raises(OSError, match="Can't write output files into"):
            writer.check(entity)
        writer.close()

        assert [p.read_bytes() for p in entity_dir.iterdir()] == [b"sentinel\0"]
        assert [p.name for p in (tmp_path / "out").iterdir()] == ["artists"]

    @uses_hard_links
    @pytest.mark.parametrize("error", [KeyboardInterrupt, MemoryError])
    def test_interrupted_probe_copy_leaves_nothing_behind(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        error: type[BaseException],
    ) -> None:
        """check() removes its probe from the entity directory after errors other than ``OSError`` too (#320)."""
        refuse_hard_links(monkeypatch)
        entity_dir = tmp_path / "out" / "artists"
        entity_dir.mkdir(parents=True)

        def fail(source: BinaryIO, target: BinaryIO, length: int) -> None:
            raise error

        monkeypatch.setattr(shutil, "copyfileobj", fail)
        writer = ParquetWriter(str(tmp_path / "out"))
        with pytest.raises(error):
            writer.check(entity)
        writer.close()

        assert [p.name for p in (tmp_path / "out").iterdir()] == ["artists"]
        assert list(entity_dir.iterdir()) == []

    @uses_hard_links
    @pytest.mark.parametrize(
        "code, operation, overwrite",
        [
            (errno.EEXIST, "link", False),
            (errno.EIO, "link", False),
            (errno.EXDEV, "link", False),
            (errno.EXDEV, "replace", True),
        ],
        ids=["link-EEXIST", "link-EIO", "link-EXDEV", "replace-EXDEV"],
    )
    def test_file_at_the_probe_path_survives_a_failed_move(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        code: int,
        operation: str,
        overwrite: bool,
    ) -> None:
        """check() deletes only what it created: a move that failed before creating its target created nothing (#320)."""
        entity_dir = tmp_path / "out" / "artists"
        entity_dir.mkdir(parents=True)

        def fail(src: Path, dst: Path) -> None:
            dst.write_bytes(b"sentinel\0")
            raise OSError(code, os.strerror(code), str(src))

        monkeypatch.setattr(os, operation, fail)
        writer = ParquetWriter(str(tmp_path / "out"), overwrite=overwrite)
        with pytest.raises(OSError) as excinfo:
            writer.check(entity)
        writer.close()

        assert str(excinfo.value) == (
            f"Can't write output files into {entity_dir}: {os.strerror(code)}"
        )
        assert [p.read_bytes() for p in entity_dir.iterdir()] == [b"sentinel\0"]
        assert [p.name for p in (tmp_path / "out").iterdir()] == ["artists"]

    @uses_hard_links
    def test_filesystem_without_hard_links(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        entity: EntityDef,
        ipc_dict: dict[str, pa.Buffer],
    ) -> None:
        """Files are copied into place, still without replacing one that appeared after staging (#320)."""
        refuse_hard_links(monkeypatch)
        out = tmp_path / "out"
        entity_dir = out / "artists"
        entity_dir.mkdir(parents=True)
        root, conflict, *rest = [f"{t}.parquet" for t in entity.table_order]

        writer = ParquetWriter(str(out))
        writer.setup(entity)
        assert list(entity_dir.iterdir()) == []
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        (entity_dir / conflict).write_bytes(b"sentinel\0")
        try:
            with pytest.raises(OutputExistsError, match=re.escape(conflict)):
                writer.finalize(entity)
        finally:
            writer.close()

        assert (entity_dir / conflict).read_bytes() == b"sentinel\0"
        assert pq.read_table(str(entity_dir / root)).num_rows == 2
        (staging,) = [p for p in out.iterdir() if p != entity_dir]
        assert sorted(p.name for p in staging.iterdir()) == sorted([conflict, *rest])

    @uses_hard_links
    def test_probe_that_cannot_be_unlinked_leaves_the_entity_dir_clean(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """The link made in the entity directory goes even if the probe it was made from can't be removed (#320)."""
        out = tmp_path / "out"
        entity_dir = out / "artists"
        entity_dir.mkdir(parents=True)
        unlink = os.unlink

        def fail_outside_entity_dir(path: Path) -> None:
            if Path(path).parent != entity_dir:
                raise OSError(errno.EIO, os.strerror(errno.EIO), str(path))
            unlink(path)

        monkeypatch.setattr(os, "unlink", fail_outside_entity_dir)
        with pytest.raises(OSError) as excinfo:
            _staging._probe(entity_dir, out, entity_dir, overwrite=False)
        monkeypatch.undo()

        assert str(excinfo.value) == (
            f"Can't write output files into {entity_dir}: {os.strerror(errno.EIO)}"
        )
        assert list(entity_dir.iterdir()) == []

    def test_failed_run_does_not_disturb_concurrent_run(
        self, tmp_path, entity, ipc_dict
    ):
        """Two runs stage into one output dir: one failing before finalize() keeps the other's files."""
        out = tmp_path / "out"
        failing = ParquetWriter(str(out))
        succeeding = ParquetWriter(str(out))
        failing.setup(entity)
        succeeding.setup(entity)
        succeeding.write_chunk(ipc_to_record_batches(ipc_dict))
        failing.close()
        succeeding.finalize(entity)
        succeeding.close()

        assert pq.read_table(str(out / "artists" / "artists.parquet")).num_rows == 2
        assert [p.name for p in out.iterdir()] == ["artists"]

    def test_failed_overwrite_keeps_previous_output(self, tmp_path, entity, ipc_dict):
        """With overwrite=True, a run that fails before finalize() keeps the old files."""
        out = tmp_path / "out"
        writer = ParquetWriter(str(out))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.finalize(entity)
        entity_dir = out / "artists"
        before = {p.name: p.read_bytes() for p in entity_dir.iterdir()}

        writer2 = ParquetWriter(str(out), overwrite=True)
        writer2.setup(entity)
        writer2.close()

        assert {p.name: p.read_bytes() for p in entity_dir.iterdir()} == before
        assert [p.name for p in out.iterdir()] == ["artists"]

    def test_overwrite_raises_when_output_exists(self, tmp_path, entity, ipc_dict):
        """setup() raises OutputExistsError when files exist and overwrite=False."""
        from discogskit.writers import OutputExistsError

        writer = ParquetWriter(str(tmp_path))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.finalize(entity)

        writer2 = ParquetWriter(str(tmp_path))
        with pytest.raises(OutputExistsError, match="--overwrite"):
            writer2.setup(entity)

    def test_overwrite_succeeds_when_enabled(self, tmp_path, entity, ipc_dict):
        """setup() succeeds when files exist and overwrite=True."""
        writer = ParquetWriter(str(tmp_path))
        writer.setup(entity)
        writer.write_chunk(ipc_to_record_batches(ipc_dict))
        writer.finalize(entity)

        writer2 = ParquetWriter(str(tmp_path), overwrite=True)
        writer2.setup(entity)
        writer2.write_chunk(ipc_to_record_batches(ipc_dict))
        writer2.finalize(entity)
