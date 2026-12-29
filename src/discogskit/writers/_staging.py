"""Stage file outputs so a run that fails before commit leaves no complete-looking files.

Files are written under their final names into a fresh ``<output>/<entity>.partial-XXXXXXXX/`` directory, so
staging never collides with existing files or another run's staging directory. ``commit()`` then moves them
into ``<output>/<entity>/`` one file at a time. That is not atomic as a set: a failure part-way through, or two
runs committing to the same directory, can leave a mix of files. Without overwrite, a move never replaces a file, not
even one that appeared since the last check: ``commit()`` stops there with ``OutputExistsError``.

Moving the files can fail after hours of parsing, e.g. when ``<output>/<entity>/`` isn't writable or is on another
filesystem. So the constructor makes the same move with a probe file first, and a failed ``commit()`` keeps the
staging directory, which then holds the finished files, and names it in its error. ``check_output_dir()`` makes the
same probes before the run, when the staging directory doesn't exist yet, so an unusable output fails before the
input is decompressed.

Ctrl+C part-way through the moves would leave the same mix, so ``commit()`` holds it back until the set is complete: a
move only renames a file or gives it a second name, which is nearly instant. Only copying a file, the fallback without
hard links, can take minutes, so Ctrl+C stops that, and the staging directory is kept and named as for a failed move.

A run that fails removes the directories it created (``<output>``, its missing parents, ``<output>/<entity>/``) if
they're empty, so no empty directory looks like output. Directories that existed before the run stay.
"""

from __future__ import annotations

import errno
import os
import shutil
import signal
import sys
import tempfile
import threading
from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Self

from discogskit.writers import OutputExistsError

if TYPE_CHECKING:
    from types import FrameType, TracebackType


class _HeldSigint:
    """Decides when a ``with`` block on the main thread sees Ctrl+C: at once after ``release()``, else once it ends.

    A Ctrl+C goes to the handler that was set before. If one held back ends the run, by ``KeyboardInterrupt`` as with
    Python's own handler, the exception's message says what the block left on disk: the error the block failed with, else
    ``outcome``. Off the main thread, where Python never runs a signal handler, or when SIGINT is ignored or has no
    Python handler, no handler is set.
    """

    def __enter__(self) -> Self:
        previous = signal.getsignal(signal.SIGINT)
        if threading.current_thread() is threading.main_thread() and callable(previous):
            self._previous = previous
            signal.signal(signal.SIGINT, self._on_sigint)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        message = (str(exc) if exc else "") or self.outcome
        try:
            if self._previous is not None:
                signal.signal(signal.SIGINT, self._previous)
            self.deliver()
        except KeyboardInterrupt:
            # Also one landing as soon as the handler is back: it mustn't replace an error that names the files kept.
            self.interrupted = True
            raise KeyboardInterrupt(message) from exc

    def __init__(self) -> None:
        # The file being copied into place, or whose copy was stopped.
        self.copy_target: Path | None = None
        # Whether a KeyboardInterrupt was raised in the block, which deliver() then raises again.
        self.interrupted = False
        self.outcome = ""
        self._pending = False
        self._previous: Callable[[int, FrameType | None], object] | None = None
        self._released = False

    @contextmanager
    def copying(self, target: Path) -> Generator[None, None, None]:
        """Let Ctrl+C stop the block, which copies a file to ``target``, already created."""
        self.copy_target = target
        try:
            self.release()
            yield
        finally:
            self.hold()
        self.copy_target = None

    def deliver(self) -> None:
        """Hand over a Ctrl+C held back so far, if any, or raise again the ``KeyboardInterrupt`` the block caught."""
        if self.interrupted:
            raise KeyboardInterrupt
        if self._pending and self._previous is not None:
            self._pending = False
            released = self._released
            # If the handler raises, any further Ctrl+C is held back: it mustn't cut the cleanup short.
            self._released = False
            try:
                self._previous(signal.SIGINT, None)
            except KeyboardInterrupt:
                self.interrupted = True
                raise
            self._released = released

    def hold(self) -> None:
        self._released = False

    def release(self) -> None:
        """Let Ctrl+C through until ``hold()``, starting with one held back so far."""
        self._released = True
        self.deliver()

    def _on_sigint(self, signum: int, frame: object) -> None:
        self._pending = True
        if self._released:
            self.deliver()


# The commit() in progress, which lets Ctrl+C stop _copy_new().
_held_sigint: ContextVar[_HeldSigint | None] = ContextVar(
    "discogskit_held_sigint", default=None
)


class StagedFiles:
    """One entity's output files, staged until the run completes."""

    def __init__(
        self,
        output_dir: Path,
        entity_name: str,
        filenames: Iterable[str],
        *,
        overwrite: bool,
    ) -> None:
        self.filenames = list(filenames)
        self._overwrite = overwrite
        # Absolute, so cleanup acts on these directories even if the working directory changes during the run.
        output_dir = output_dir.absolute()
        self.final_dir = output_dir / entity_name
        # The latest commit()'s, None before.
        self._held: _HeldSigint | None = None
        self._failed = False
        # The directories this run created, deepest first: discard() removes the ones still empty.
        self._created_dirs: list[Path] = []
        try:
            self.staging_dir = _make_staging_dir(
                output_dir, entity_name, self._created_dirs
            )
        except BaseException as exc:
            # No writer holds this object yet to discard() it.
            _remove_if_empty(self._created_dirs)
            if isinstance(exc, OSError):
                # strerror, not the exception: its path may be a parent's or the staging directory's.
                raise OSError(
                    f"Can't write output files into {output_dir}: {exc.strerror or exc}"
                ) from exc
            raise
        self._kept = False
        if self.final_dir.exists():
            try:
                _probe(
                    self.final_dir,
                    self.staging_dir,
                    self.final_dir,
                    overwrite=overwrite,
                )
            except OSError:
                self.discard()
                raise

    def commit(self, obsolete: Iterable[str] = ()) -> int:
        """Move every staged file into the final directory, then delete the files named ``obsolete`` there. Returns the
        moved files' total size in bytes.

        If a move fails, the staging directory is kept, ``discard()`` no longer deletes it, and the error names it:
        ``OutputExistsError`` if a file is in the way and overwrite is off, ``OSError`` otherwise.
        A final directory this call created is removed again if no file reached it, also when ``discard()`` follows
        another failure, such as Ctrl+C.

        Ctrl+C before a file is in place stops the call there. A later one waits for the rest, then raises
        ``KeyboardInterrupt`` with a message saying that the output is complete, or what failed. If it stops a copy, the
        staging directory is kept and the message names it.
        """
        with _HeldSigint() as held:
            self._held = held
            token = _held_sigint.set(held)
            try:
                total_bytes = self._move_all(held)
                self._delete(obsolete)
                held.outcome = f"All {len(self.filenames)} files are in {self.final_dir}, and the output there is complete."
                held.deliver()
            except BaseException:
                # Before the block ends, while Ctrl+C is still held back.
                self._failed = True
                raise
            finally:
                _held_sigint.reset(token)
        return total_bytes

    def discard(self) -> None:
        """Delete the staging directory, unless a failed ``commit()`` left finished files in it, then the directories
        this run created, if they're empty; existing final files stay untouched.
        """
        if self._kept:
            return
        # Errors are ignored so cleanup never replaces the error that aborted the run.
        shutil.rmtree(self.staging_dir, ignore_errors=True)
        _remove_if_empty(self._created_dirs)

    def path(self, name: str) -> Path:
        return self.staging_dir / name

    @property
    def settled(self) -> bool:
        """Whether ``commit()`` raised. Its error says what is on disk, so a later Ctrl+C mustn't replace it."""
        return self._failed or (self._held is not None and self._held.interrupted)

    def _delete(self, obsolete: Iterable[str]) -> None:
        for name in obsolete:
            try:
                (self.final_dir / name).unlink(missing_ok=True)
            except OSError as exc:
                raise OSError(
                    f"The new output is in {self.final_dir}, but removing {name}, earlier output in another "
                    f"compression, failed: {exc.strerror or exc}. Delete it before reading the directory."
                ) from exc

    def _move_all(self, held: _HeldSigint) -> int:
        """Move the files for ``commit()``, then delete the staging directory."""
        total_bytes = 0
        moved = 0
        created_final = False
        try:
            try:
                self.final_dir.mkdir()
            except FileExistsError:
                pass
            else:
                created_final = True
                self._created_dirs.insert(0, self.final_dir)
            # Ctrl+C still stops the first move, and is held back as soon as that file is in place.
            held.release()
            for name in self.filenames:
                staged_path = self.staging_dir / name
                final_path = self.final_dir / name
                try:
                    try:
                        _move(staged_path, final_path, overwrite=self._overwrite)
                    finally:
                        held.hold()
                except KeyboardInterrupt:
                    # A copy that was stopped is never in place.
                    if held.copy_target or not _finish_move(staged_path, final_path):
                        raise
                    held.interrupted = True
                except FileExistsError as exc:
                    self._kept = True
                    raise OutputExistsError(
                        f"Output file {final_path} already exists: it appeared during the run and was left unchanged. "
                        f"{moved} of {len(self.filenames)} files were moved into {self.final_dir}; the completed "
                        f"files not moved yet are in {self.staging_dir}. Move them by hand, or run again with "
                        "--overwrite."
                    ) from exc
                moved += 1
                total_bytes += final_path.stat().st_size
        except OSError as exc:
            self._kept = True
            if created_final:
                _remove_if_empty([self.final_dir])
            raise OSError(
                f"Moving the output into {self.final_dir} failed after {moved} of {len(self.filenames)} files: "
                f"{exc}. The completed files not moved yet are in {self.staging_dir}."
            ) from exc
        except KeyboardInterrupt:
            copy = held.copy_target
            if not moved and copy is None:
                raise
            self._kept = True
            incomplete = f" There may be an incomplete copy at {copy}." if copy else ""
            raise KeyboardInterrupt(
                f"Moving the output into {self.final_dir} stopped after {moved} of {len(self.filenames)} files."
                f"{incomplete} The completed files not moved yet are in {self.staging_dir}. Move them by hand, or run "
                "again with --overwrite."
            ) from None
        shutil.rmtree(self.staging_dir, ignore_errors=True)
        return total_bytes


def check_output_dir(output_dir: Path, entity_name: str, *, overwrite: bool) -> None:
    """Raise ``OSError`` now, before any work, if a run can't write ``entity_name``'s files into ``output_dir``.

    Probes the nearest existing directory of ``output_dir``, where ``StagedFiles`` creates the missing ones and its
    staging directory, and, if ``<output>/<entity>/`` exists, the move ``commit()`` makes into it.
    """
    # Absolute, so the walk up ends at the filesystem root rather than at a relative path's first part.
    output_dir = output_dir.absolute()
    # A path that exists but isn't a directory is kept: creating the probe in it fails, as the run would.
    nearest = next(d for d in (output_dir, *output_dir.parents) if d.exists())
    _probe(output_dir, nearest, overwrite=overwrite)
    final_dir = output_dir / entity_name
    if final_dir.exists():
        _probe(final_dir, output_dir, final_dir, overwrite=overwrite)


# What link() fails with on a filesystem without hard links, such as exFAT and some network shares.
_NO_HARD_LINKS = {errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EPERM}


def _move(
    source: Path,
    target: Path,
    *,
    on_created: Callable[[], object] = lambda: None,
    overwrite: bool,
) -> None:
    """Move the file ``source`` to ``target``, on the same filesystem.

    Without ``overwrite``, raises ``FileExistsError`` if ``target`` exists: the system call that creates it checks, so
    no file created in the meantime is ever replaced. Calls ``on_created`` as soon as it has created ``target``: if it
    fails without that call, a file at that path is someone else's.
    """
    if overwrite:
        os.replace(source, target)
        on_created()
        return
    if sys.platform == "win32":
        os.rename(source, target)  # Fails if target exists, on Windows only.
        on_created()
        return
    try:
        os.link(source, target)
    except OSError as exc:
        if exc.errno not in _NO_HARD_LINKS:
            raise
        _copy_new(source, target, on_created)
    else:
        on_created()
    os.unlink(source)


def _finish_move(source: Path, target: Path) -> bool:
    """Whether the ``_move()`` that ``KeyboardInterrupt`` ended had put the file in place; deletes ``source`` then."""
    # lstat() throughout: the target may be an older symlink, even a broken one. Any error but a missing file propagates,
    # so the files are kept.
    try:
        staged = source.lstat()
    except FileNotFoundError:
        return True
    try:
        if not os.path.samestat(staged, target.lstat()):
            return False
    except FileNotFoundError:
        return False
    source.unlink()  # It was linked, but not deleted yet.
    return True


def _copy_new(source: Path, target: Path, on_created: Callable[[], object]) -> None:
    """Copy ``source`` to ``target``, calling ``on_created`` once ``target`` is created. Raises ``FileExistsError`` if
    ``target`` exists.

    A failed copy stays, and the error names it: by then another process may have put its own file at that path, which
    deleting the path would delete.
    """
    copy = None  # Set once target is created. Closing either file can fail too.
    held = _held_sigint.get()  # None for a probe, which holds nothing back.
    try:
        with source.open("rb") as original:
            if held is not None:
                # Lets a Ctrl+C held back so far stop the copy before target is created. One landing while target is
                # created is held back until copying() records target.
                held.release()
                held.hold()
            with (
                target.open("xb") as copy,
                nullcontext() if held is None else held.copying(target),
            ):
                on_created()
                shutil.copyfileobj(original, copy, 2**20)
    except OSError as exc:
        if copy is None:
            raise
        raise OSError(
            exc.errno,
            f"{exc.strerror or exc}, which may have left an incomplete copy at {target}",
        ) from exc


def _probe(
    shown: Path, directory: Path, final_dir: Path | None = None, *, overwrite: bool
) -> None:
    """Create a file in ``directory``, move it into ``final_dir`` if given, then delete it.

    Raises ``OSError`` "Can't write output files into ``shown``" if any step fails.
    """
    try:
        fd, name = tempfile.mkstemp(dir=directory, prefix=".discogskit-probe-")
        os.close(fd)
        probe = Path(name)
        # Runs every callback, even after one fails.
        with ExitStack() as cleanup:
            cleanup.callback(probe.unlink, missing_ok=True)
            if final_dir is not None:
                target = final_dir / probe.name
                # The call commit() makes, so a cross-filesystem or permission failure shows up here too. The target is
                # deleted only if the move created it.
                _move(
                    probe,
                    target,
                    on_created=lambda: cleanup.callback(target.unlink, missing_ok=True),
                    overwrite=overwrite,
                )
    except OSError as exc:
        # The error code's own text, not the exception's: the paths there are the probe's, which mean nothing to the
        # user.
        reason = os.strerror(exc.errno) if exc.errno else exc
        raise OSError(f"Can't write output files into {shown}: {reason}") from exc


# Times to create the staging directory when another run's cleanup removes a directory it needs first.
_STAGING_ATTEMPTS = 10


def _make_staging_dir(output_dir: Path, entity_name: str, created: list[Path]) -> Path:
    """Create ``output_dir`` if needed, then a fresh staging directory in it, which it returns.

    Adds the directories it created for it (``output_dir`` and its missing parents) to ``created``, deepest first,
    even if it then fails. Only directories this call's own ``mkdir()`` created count: a path such as
    ``missing/../existing`` names a directory that existed before.
    """
    attempts = 0
    while True:
        attempts += 1
        try:
            for d in reversed((output_dir, *output_dir.parents)):
                if d.is_dir():
                    continue
                try:
                    d.mkdir()
                except FileExistsError:
                    if d.is_dir():  # Another run created it just now.
                        continue
                    raise
                if d not in created:
                    created.insert(0, d)
            # Visible (not dot-prefixed) so leftovers from a killed process, which can
            # be many GB, are easy to spot and delete.
            return Path(
                tempfile.mkdtemp(dir=output_dir, prefix=f"{entity_name}.partial-")
            )
        except FileNotFoundError:
            # Another run that failed removed a directory, empty then, after this one saw or created it: try again.
            if attempts == _STAGING_ATTEMPTS:
                raise


def _remove_if_empty(dirs: Iterable[Path]) -> None:
    """Remove each directory of ``dirs``, deepest first, until one isn't empty or can't be removed."""
    for d in dirs:
        try:
            d.rmdir()
        except FileNotFoundError:
            continue  # Already removed, by another run that failed.
        except OSError:
            return
