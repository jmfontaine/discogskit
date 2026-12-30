"""Tests for decompress module."""

from __future__ import annotations

import errno
import functools
import gzip
import io
import json
import multiprocessing
import os
import signal
import tempfile
import threading
import time
from multiprocessing.context import SpawnProcess
from types import SimpleNamespace

import pytest
from filelock import ReadWriteLock, Timeout
from rich.console import Console

from benchmarks.harness.gzip import corpus
from discogskit import decompress
from discogskit._console import using
from discogskit.decompress import DecompressError, ForeignXmlError, ensure_xml

_XML = b"<?xml version='1.0'?>\n<root>hello</root>"


def _write_gz(path, content=_XML):
    with gzip.open(path, "wb") as f:
        f.write(content)
    return path


def _leave_cached_xml(gz_path, xml_path):
    """Decompress like a ``--keep-xml`` run, leaving discogskit's own XML behind."""
    ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)


def _record_decompressions(monkeypatch):
    """Spy on ``_decompress``: returns the list of .gz paths it decompresses."""
    decompressed = []
    real_decompress = decompress._decompress

    def recording_decompress(gz_path, *args):
        decompressed.append(gz_path)
        real_decompress(gz_path, *args)

    monkeypatch.setattr(decompress, "_decompress", recording_decompress)
    return decompressed


def _replace_keeping_size_and_mtime(path, content):
    """Rename a new file holding ``content`` over ``path``, with the same size and mtime."""
    stat = path.stat()
    assert len(content) == stat.st_size
    replacement = path.with_name("replacement")
    replacement.write_bytes(content)
    os.utime(replacement, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    replacement.replace(path)


def _run_patched_child(patches, *args):
    """The decompression child, with ``patches`` applied first: values for
    dotted names under ``discogskit.decompress``, such as ``rapidgzip.open``.
    """
    with pytest.MonkeyPatch.context() as mp:
        for name, value in patches.items():
            mp.setattr(f"discogskit.decompress.{name}", value, raising=False)
        decompress._decompress_child(*args)


def _patch_child(monkeypatch, patches):
    """Apply ``patches`` in the decompression child, which ``monkeypatch``
    can't reach: it's another process.  Values must pickle.
    """
    monkeypatch.setattr(
        decompress,
        "_decompress_child",
        functools.partial(_run_patched_child, patches),
    )


class _CompleteGzipReader(io.BytesIO):
    """Stands in for ``rapidgzip.open`` on a complete .gz at ``path``: yields
    ``_XML`` and, like rapidgzip, reports every compressed bit as consumed.
    """

    def __init__(self, path, parallelization):
        super().__init__(_XML)
        self._path = path

    def tell_compressed(self):
        return os.path.getsize(self._path) * 8


class _AbortingReader(_CompleteGzipReader):
    """Aborts the process, as rapidgzip 0.16.0 did on some truncated input."""

    def read(self, size=-1):
        os.abort()


class _GatedReader(_CompleteGzipReader):
    """The first read signals ``started``, then blocks until ``go``."""

    def __init__(self, path, parallelization, *, go, started):
        super().__init__(path, parallelization)
        self._go = go
        self._read_once = False
        self._started = started

    def read(self, size=-1):
        if not self._read_once:
            self._read_once = True
            self._started.set()
            self._go.wait()
        return super().read(size)


class _NoisyAbortingReader(_CompleteGzipReader):
    """Prints to the process's stderr, as rapidgzip's native code does, then aborts."""

    def read(self, size=-1):
        os.write(2, b"Unexpected end of file when getting block\n  at offset 10\n")
        os.abort()


class _NoisyReader(_CompleteGzipReader):
    """Prints 100 lines to the process's stderr on its first read, then reads normally."""

    printed = False

    def read(self, size=-1):
        if not self.printed:
            os.write(2, b"".join(b"rapidgzip: warning %d\n" % i for i in range(100)))
            self.printed = True
        return super().read(size)


# 6 MB of decompressor output, one numbered line at a time.
_FLOOD = b"".join(b"rapidgzip: line %07d\n" % i for i in range(250_000))


class _FloodingReader(_CompleteGzipReader):
    """Prints ``_FLOOD`` to the process's stderr on its first read, then reads normally."""

    printed = False

    def read(self, size=-1):
        if not self.printed:
            os.write(2, _FLOOD)
            self.printed = True
        return super().read(size)


class _FloodingAbortingReader(_CompleteGzipReader):
    """Prints ``_FLOOD`` to the process's stderr, then aborts."""

    def read(self, size=-1):
        os.write(2, _FLOOD)
        os.abort()


class _CountingReader(io.BufferedReader):
    """Counts the bytes read through it."""

    def __init__(self, raw):
        super().__init__(raw)
        self.bytes_read = 0

    def read(self, size=-1):
        data = super().read(size)
        self.bytes_read += len(data)
        return data


class _InterruptingReader(_CompleteGzipReader):
    """Reports its pid, sends the parent a Ctrl+C, then never returns."""

    def __init__(self, path, parallelization, *, pids):
        super().__init__(path, parallelization)
        self._pids = pids

    def read(self, size=-1):
        self._pids.put(os.getpid())
        # put() only queues it for a feeder thread: wait until it's sent.
        self._pids.close()
        self._pids.join_thread()
        os.kill(os.getppid(), signal.SIGINT)
        time.sleep(3600)


class _SlowReader(_CompleteGzipReader):
    """Pauses before each four-byte read: slow overall, never stalled."""

    def read(self, size=-1):
        time.sleep(0.2)
        return super().read(4)


def _crashing_child(*args):
    """The decompression child, exiting with status 1 after its report."""
    decompress._decompress_child(*args)
    os._exit(1)


def _never_starting_child(*args):
    """Stands in for ``_decompress_child``: never reports it's running."""
    time.sleep(3600)


def _exiting_child(*args):
    """Stands in for ``_decompress_child``: exits with status 1 before reporting it's running, as the child of a
    script that runs discogskit outside a ``__main__`` guard does."""
    os._exit(1)


def _killed_child(*args):
    """Stands in for ``_decompress_child``: killed before reporting it's running."""
    os.kill(os.getpid(), signal.SIGKILL)


class _StalledReader(_CompleteGzipReader):
    """Never returns, as rapidgzip does on some truncated input."""

    def read(self, size=-1):
        time.sleep(3600)


class _XmlCheckingReader(_CompleteGzipReader):
    """Reads a byte at a time, failing if the .xml exists during a read."""

    def read(self, size=-1):
        if os.path.exists(self._path.removesuffix(".gz")):
            raise AssertionError("the .xml exists during decompression")
        return super().read(1)


class _FullDisk(io.BufferedWriter):
    """Stands in for ``open``: every write fails with ENOSPC."""

    def __init__(self, path, mode):
        super().__init__(io.FileIO(path, mode))
        self._path = os.fspath(path)

    def write(self, data):
        raise OSError(errno.ENOSPC, "No space left on device", self._path)


def _child_outliving_parent(running, finished, *args):
    """The decompression child, run only once its parent has died."""
    running.set()
    parent = multiprocessing.parent_process()
    assert parent is not None
    while parent.is_alive():
        time.sleep(0.05)
    try:
        decompress._decompress_child(*args)
    finally:
        finished.set()


def _ensure_xml_then_die(gz_path, xml_path, running, finished):
    """Run ``ensure_xml`` in its own process, which dies abruptly once the
    decompression child is running.
    """

    def die_once_running():
        running.wait()
        os._exit(0)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(
            decompress,
            "_decompress_child",
            functools.partial(_child_outliving_parent, running, finished),
        )
        threading.Thread(target=die_once_running, daemon=True).start()
        ensure_xml(gz_path, xml_path, workers=1)


def _ensure_xml_in_child(xml_path, blocked, go, results, started):
    """Run ``ensure_xml`` in its own process; report the XML it returned with.

    ``started`` is set once this run is decompressing, and ``blocked`` once it
    waits for another run's lock. Decompression finishes only after ``go``.
    """

    def reporting_wait(acquire):
        def wrapper(self, timeout=None, *, blocking=None):
            try:
                return acquire(self, blocking=False)
            except Timeout:
                blocked.set()
            return acquire(self, timeout, blocking=blocking)

        return wrapper

    with pytest.MonkeyPatch.context() as mp:
        for name in ("acquire_read", "acquire_write"):
            mp.setattr(
                ReadWriteLock, name, reporting_wait(getattr(ReadWriteLock, name))
            )
        _patch_child(
            mp,
            {"rapidgzip.open": functools.partial(_GatedReader, go=go, started=started)},
        )
        try:
            lease = ensure_xml(xml_path.with_name("test.xml.gz"), xml_path, workers=1)
            results.put(xml_path.read_bytes())
            lease.release(remove_xml=False)
        except BaseException as exc:  # noqa: BLE001
            results.put(repr(exc))


class TestPartialFile:
    """``.xml`` is the cache, so it must never hold incomplete output."""

    def test_corrupt_gz_leaves_no_xml(self, tmp_path):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(b"not a real gz")
        xml_path = tmp_path / "test.xml"

        with pytest.raises(DecompressError):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_disk_full_keeps_os_error_and_removes_partial(self, monkeypatch, tmp_path):
        """ENOSPC isn't reported as a corrupt gzip, and leaves no .partial."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        partial_path = tmp_path / "test.xml.partial"
        # Shadows the builtin inside the module only.
        _patch_child(monkeypatch, {"open": _FullDisk})

        with pytest.raises(OSError) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert excinfo.value.errno == errno.ENOSPC
        assert excinfo.value.filename == str(partial_path)
        assert not isinstance(excinfo.value, DecompressError)
        assert not xml_path.exists()
        assert not partial_path.exists()

    @pytest.mark.parametrize(
        "case",
        [
            case
            for case in corpus.framing_cases()
            if case.name.startswith(("reserved-", "bad-header-crc"))
        ],
        ids=lambda case: case.name,
    )
    def test_invalid_member_header_leaves_no_xml(self, tmp_path, case):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(case.compressed)
        xml_path = tmp_path / "test.xml"

        with pytest.raises(DecompressError):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()
        assert not (tmp_path / "test.xml.discogskit").exists()

    def test_keyboard_interrupt_stops_child_and_removes_partial(
        self, monkeypatch, tmp_path
    ):
        """Ctrl+C mid-decompression leaves no child process and no .partial."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        partial_path = tmp_path / "test.xml.partial"
        pids = multiprocessing.get_context("spawn").Queue()
        reader = functools.partial(_InterruptingReader, pids=pids)
        _patch_child(monkeypatch, {"rapidgzip.open": reader})

        with pytest.raises(KeyboardInterrupt):
            ensure_xml(gz_path, xml_path, workers=1)

        with pytest.raises(ProcessLookupError):  # killed and reaped
            os.kill(pids.get(timeout=30), 0)
        assert not xml_path.exists()
        assert not partial_path.exists()

    def test_keyboard_interrupt_while_child_starts_stops_it(
        self, monkeypatch, tmp_path
    ):
        """Ctrl+C after ``start()`` launches the child but before it records it."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _StalledReader})
        launched = []
        real_popen = SpawnProcess._Popen

        def popen_then_interrupt(process_obj):
            popen = real_popen(process_obj)
            launched.append(popen.pid)
            signal.raise_signal(signal.SIGINT)
            return popen

        monkeypatch.setattr(SpawnProcess, "_Popen", staticmethod(popen_then_interrupt))

        with pytest.raises(KeyboardInterrupt):
            ensure_xml(gz_path, xml_path, workers=1)

        with pytest.raises(ProcessLookupError):  # killed and reaped
            os.kill(launched[0], 0)
        assert not (tmp_path / "test.xml.partial").exists()

    def test_orphaned_child_writes_nothing(self, tmp_path):
        """A child whose parent died before it ran leaves the .partial path
        alone: another run may own it by then.
        """
        ctx = multiprocessing.get_context("spawn")
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        running, finished = ctx.Event(), ctx.Event()
        parent = ctx.Process(
            args=(gz_path, tmp_path / "test.xml", running, finished),
            target=_ensure_xml_then_die,
        )
        parent.start()
        parent.join(30)
        if parent.is_alive():  # a hung run must not hang the suite
            parent.kill()
            parent.join()

        assert parent.exitcode == 0  # os._exit(0) once the child ran
        assert finished.wait(30)
        assert not (tmp_path / "test.xml.partial").exists()

    @pytest.mark.skipif(
        not hasattr(os, "geteuid") or os.geteuid() == 0,
        reason="root writes read-only files",
    )
    def test_read_only_umask_decompresses(self, tmp_path):
        """A umask that leaves new files read-only doesn't stop the run: only
        the child's creating handle writes the output.
        """
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        (tmp_path / "test.xml.lock").touch()  # the lock needs a writable file
        umask = os.umask(0o222)
        try:
            lease = ensure_xml(gz_path, xml_path, workers=1)
        finally:
            os.umask(umask)
        lease.release(remove_xml=False)

        assert xml_path.read_bytes() == _XML

    def test_rename_failure_removes_partial_and_keeps_error(
        self, monkeypatch, tmp_path
    ):
        """A failed rename isn't reported as a corrupt gzip, and leaves no .partial."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        error = PermissionError(13, "Permission denied", str(xml_path))

        def failing_replace(src, dst):
            raise error

        monkeypatch.setattr(decompress.os, "replace", failing_replace)

        with pytest.raises(PermissionError) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert excinfo.value is error
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_stale_partial_removed_when_xml_cached(self, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        partial_path = tmp_path / "test.xml.partial"
        partial_path.write_bytes(b"<?xml version='1.0'?>\n<ro")

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML
        assert not partial_path.exists()

    def test_stale_partial_replaced(self, tmp_path):
        """A crashed run's .partial is neither reused nor appended to."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        partial_path = tmp_path / "test.xml.partial"
        partial_path.write_bytes(b"<?xml version='1.0'?>\n<ro" * 1000)

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML
        assert not partial_path.exists()

    def test_truncated_gz_raises_decompress_error(self, tmp_path):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(corpus.truncations()["payload_cut"])
        xml_path = tmp_path / "test.xml"

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert excinfo.value.__cause__ is not None
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    @pytest.mark.parametrize("cut", corpus.ISAL_FAILING_CUTS)
    def test_truncated_isal_cut_raises_decompress_error(self, tmp_path, cut):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(corpus.labels().compressed[:cut])
        xml_path = tmp_path / "test.xml"

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    @pytest.mark.parametrize(
        "cut",
        [
            "header_only",
            "second_member_cut",
            "second_member_header_only",
            "second_member_header_ending_in_zeros",
        ],
    )
    def test_truncation_rapidgzip_misses_raises_decompress_error(self, tmp_path, cut):
        """rapidgzip reads these as a clean end of data (with ISA-L: its Linux
        wheels), so only discogskit's own checks catch them.
        """
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(corpus.truncations()[cut])
        xml_path = tmp_path / "test.xml"

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    @pytest.mark.parametrize(
        "tail",
        [gzip.compress(_XML)[:10], corpus.HEADER_ZERO_EXTRA],
        ids=["header", "header_ending_in_zeros"],
    )
    def test_unfinished_last_member_raises_decompress_error(
        self, monkeypatch, tmp_path, tail
    ):
        """Like rapidgzip with ISA-L on a .gz cut right after a later member's
        header: the first member's output, every byte reported as consumed.
        """
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(gzip.compress(_XML) + tail)
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _CompleteGzipReader})

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_xml_appears_only_after_decompression(self, monkeypatch, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _XmlCheckingReader})

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML


class TestNativeFailures:
    """rapidgzip runs in a child process, so its aborts and hangs on bad input
    end in ``DecompressError`` like its exceptions do.
    """

    def test_abort_raises_decompress_error(self, monkeypatch, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _AbortingReader})

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert "SIGABRT" in str(excinfo.value.__cause__)
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_child_stderr_joins_the_error(self, capfd, monkeypatch, tmp_path):
        """What native code printed before failing is part of the error, not loose text above it."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _NoisyAbortingReader})

        with pytest.raises(DecompressError) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert str(excinfo.value) == (
            "failed to decompress test.xml.gz (truncated, corrupt, or not a gzip file): "
            "Unexpected end of file when getting block at offset 10"
        )
        assert "SIGABRT" in str(excinfo.value.__cause__)
        assert "Unexpected" not in capfd.readouterr().err

    def test_child_stderr_after_success_is_passed_on(
        self, capfd, monkeypatch, tmp_path
    ):
        """All of it, when under the limit, through the console a library caller can silence or redirect."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _NoisyReader})
        out = io.StringIO()

        with using(Console(file=out, width=200)):
            ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML
        printed = out.getvalue().splitlines()
        assert printed[:100] == [f"rapidgzip: warning {i}" for i in range(100)]
        assert "rapidgzip" not in capfd.readouterr().err

    def test_large_child_output_is_bounded_on_success(self, monkeypatch, tmp_path):
        """Only the end is printed, after a note that says how much there was."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _FloodingReader})
        out = io.StringIO()

        with using(Console(file=out, width=200)):
            ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        # The child's output, then the "Decompress" status line.
        printed, _, _ = out.getvalue().partition("  Decompress")
        note = (
            f"The decompressor printed {len(_FLOOD):,} bytes; "
            "only the last 16 KiB follow.\n"
        )
        assert printed.startswith(note)
        assert len(printed) <= len(note) + decompress._CHILD_OUTPUT_BYTES
        assert printed.endswith("rapidgzip: line 0249999\n")

    def test_large_child_output_is_bounded_in_the_error(self, monkeypatch, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _patch_child(monkeypatch, {"rapidgzip.open": _FloodingAbortingReader})

        with pytest.raises(DecompressError) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        _, _, detail = str(excinfo.value).partition("not a gzip file): ")
        assert detail.startswith("…")
        assert len(detail) == 1 + decompress._CHILD_OUTPUT_CHARS
        assert detail.endswith("rapidgzip: line 0249999")

    def test_child_output_reads_only_the_end(self, tmp_path):
        log_path = tmp_path / "child.log"
        log_path.write_bytes(_FLOOD)
        limit = decompress._CHILD_OUTPUT_BYTES

        with _CountingReader(io.FileIO(log_path)) as log:
            output = decompress._child_output(log)

        assert output == (_FLOOD[-limit:].decode(), len(_FLOOD))
        assert log.bytes_read == limit

    def test_truncation_is_noted_when_the_end_is_blank(self, tmp_path):
        """A warning followed by more than the limit of blank lines isn't dropped silently."""
        log_path = tmp_path / "child.log"
        content = b"warning\n" + b"\n" * decompress._CHILD_OUTPUT_BYTES
        log_path.write_bytes(content)
        out = io.StringIO()

        with open(log_path, "rb") as log, using(Console(file=out, width=200)):
            decompress._pass_on_child_output(log)

        assert out.getvalue() == (
            f"The decompressor printed {len(content):,} bytes; "
            "only the last 16 KiB follow.\n"
        )

    @pytest.mark.parametrize("outcome", ["success", "failure", "ctrl_c"])
    def test_no_log_file_remains(self, monkeypatch, tmp_path, outcome):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        log_dir = tmp_path / "tmp"
        log_dir.mkdir()
        logs = []

        def mkstemp(**kwargs):
            fd, path = tempfile.mkstemp(dir=log_dir, **kwargs)
            logs.append(path)
            return fd, path

        monkeypatch.setattr(decompress, "tempfile", SimpleNamespace(mkstemp=mkstemp))
        if outcome == "success":
            _patch_child(monkeypatch, {"rapidgzip.open": _NoisyReader})
            with using(Console(file=io.StringIO())):
                ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)
        elif outcome == "failure":
            _patch_child(monkeypatch, {"rapidgzip.open": _NoisyAbortingReader})
            with pytest.raises(DecompressError):
                ensure_xml(gz_path, xml_path, workers=1)
        else:
            pids = multiprocessing.get_context("spawn").Queue()
            reader = functools.partial(_InterruptingReader, pids=pids)
            _patch_child(monkeypatch, {"rapidgzip.open": reader})
            with pytest.raises(KeyboardInterrupt):
                ensure_xml(gz_path, xml_path, workers=1)

        assert len(logs) == 1
        assert list(log_dir.iterdir()) == []

    def test_child_that_never_starts_raises_runtime_error(self, monkeypatch, tmp_path):
        """Like a child stuck in the calling script's top-level code, which it imports again."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_START_TIMEOUT", 1)
        monkeypatch.setattr(decompress, "_decompress_child", _never_starting_child)

        with pytest.raises(RuntimeError, match=r"didn't start within 1s"):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not multiprocessing.active_children()
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_child_exiting_before_it_runs_names_the_main_guard(
        self, monkeypatch, tmp_path
    ):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_decompress_child", _exiting_child)

        with pytest.raises(
            RuntimeError, match=r'exited with status 1 .*if __name__ == "__main__":'
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not multiprocessing.active_children()
        assert not xml_path.exists()

    def test_child_killed_before_it_runs_raises_decompress_error(
        self, monkeypatch, tmp_path
    ):
        """Only status 1, Python's for an exception, can come from a script without a ``__main__`` guard."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_decompress_child", _killed_child)

        with pytest.raises(DecompressError) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert "was killed by SIGKILL" in str(excinfo.value.__cause__)

    def test_crash_after_success_raises_decompress_error(self, monkeypatch, tmp_path):
        """A child that reports success, then exits non-zero, fails the run."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_decompress_child", _crashing_child)

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert "exited with status 1 after reporting success" in str(
            excinfo.value.__cause__
        )
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_rapidgzip_hang_raises_decompress_error(self, monkeypatch, tmp_path):
        """rapidgzip's Linux wheels hang on a later member cut in its file name."""
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(corpus.truncations()["second_member_name_cut"])
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_STALL_TIMEOUT", 1)

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not multiprocessing.active_children()
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_slow_decompression_isnt_stalled(self, monkeypatch, tmp_path):
        """The watchdog limits the time between reads, not the total."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_STALL_TIMEOUT", 1)
        _patch_child(monkeypatch, {"rapidgzip.open": _SlowReader})

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML

    def test_stall_raises_decompress_error(self, monkeypatch, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        monkeypatch.setattr(decompress, "_STALL_TIMEOUT", 1)
        _patch_child(monkeypatch, {"rapidgzip.open": _StalledReader})
        start = time.monotonic()

        with pytest.raises(
            DecompressError, match=r"truncated, corrupt, or not a gzip file"
        ) as excinfo:
            ensure_xml(gz_path, xml_path, workers=1)

        assert time.monotonic() - start < 30
        assert isinstance(excinfo.value.__cause__, TimeoutError)
        assert not multiprocessing.active_children()
        assert not xml_path.exists()
        assert not (tmp_path / "test.xml.partial").exists()


class TestCachedXml:
    """Only an XML discogskit decompressed from this very .gz is reused or deleted."""

    @pytest.mark.parametrize("change", ["content", "mtime"])
    def test_cache_from_other_gz_decompressed_again(
        self, monkeypatch, tmp_path, change
    ):
        """A ``--keep-xml`` cache from an older dump of the same name isn't reused."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        newer = _XML.replace(b"hello", b"newer dump")
        if change == "content":
            _write_gz(gz_path, newer)
        else:
            stat = gz_path.stat()
            os.utime(gz_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
        decompressed = _record_decompressions(monkeypatch)

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert decompressed == [gz_path]
        assert xml_path.read_bytes() == (newer if change == "content" else _XML)

    @pytest.mark.parametrize("gz_changed", [False, True], ids=["same_gz", "newer_gz"])
    @pytest.mark.parametrize("how", ["modified", "renamed_over"])
    def test_changed_cached_xml_rejected_and_untouched(
        self, monkeypatch, tmp_path, gz_changed, how
    ):
        """The marker a ``--keep-xml`` run left doesn't vouch for another file at its path."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        # Of the same size and mtime when renamed over, so only the file itself tells them apart.
        users_own = _XML.replace(b"hello", b"other")
        if how == "modified":
            stat = xml_path.stat()
            xml_path.write_bytes(users_own)
            os.utime(xml_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
        else:
            _replace_keeping_size_and_mtime(xml_path, users_own)
        if gz_changed:
            _write_gz(gz_path, _XML.replace(b"hello", b"newer dump"))
        decompressed = _record_decompressions(monkeypatch)

        for _ in range(2):  # the failed attempt doesn't adopt the file either
            with pytest.raises(
                ForeignXmlError,
                match=r"^test\.xml was replaced or modified after discogskit wrote it; "
                r"move or delete it$",
            ):
                ensure_xml(gz_path, xml_path, workers=1)

        assert decompressed == []
        assert xml_path.read_bytes() == users_own

        # What the message says to do is enough, with the marker still there.
        xml_path.rename(tmp_path / "moved.xml")
        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)
        assert decompressed == [gz_path]
        assert xml_path.read_bytes() == gzip.decompress(gz_path.read_bytes())

    def test_empty_cached_xml_recovered(self, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        xml_path.write_bytes(b"")

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == _XML

    def test_file_created_during_decompression_not_overwritten(
        self, monkeypatch, tmp_path
    ):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        real_run = decompress._run_decompress_child

        def run_then_create_xml(*args):
            real_run(*args)
            xml_path.write_bytes(b"the user's own file")

        monkeypatch.setattr(decompress, "_run_decompress_child", run_then_create_xml)

        with pytest.raises(ForeignXmlError, match=r"wasn't written by discogskit"):
            ensure_xml(gz_path, xml_path, workers=1)

        assert xml_path.read_bytes() == b"the user's own file"
        assert not (tmp_path / "test.xml.discogskit").exists()
        assert not (tmp_path / "test.xml.partial").exists()

    def test_foreign_xml_rejected_and_untouched(self, monkeypatch, tmp_path):
        """An XML a user made (``gunzip -k``, trimmed copy) is never converted or deleted."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        xml_path.write_bytes(b"the user's own file")
        decompressed = _record_decompressions(monkeypatch)

        for _ in range(2):  # the failed attempt doesn't adopt the file either
            with pytest.raises(
                ForeignXmlError,
                match=r"^test\.xml exists but wasn't written by discogskit; "
                r"move or delete it$",
            ):
                ensure_xml(gz_path, xml_path, workers=1)

        assert decompressed == []
        assert xml_path.read_bytes() == b"the user's own file"

    def test_gz_of_empty_xml_decompressed_once(self, monkeypatch, tmp_path):
        """An empty result straight from the .gz is returned, not decompressed forever."""
        gz_path = _write_gz(tmp_path / "test.xml.gz", b"")
        xml_path = tmp_path / "test.xml"
        decompressed = _record_decompressions(monkeypatch)

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert decompressed == [gz_path]
        assert xml_path.read_bytes() == b""

    def test_interrupt_after_rename_keeps_marker(self, monkeypatch, tmp_path):
        """Ctrl+C landing just after the XML is published leaves it reusable."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        real_replace = os.replace

        def replace_then_interrupt(src, dst):
            real_replace(src, dst)
            raise KeyboardInterrupt

        monkeypatch.setattr(decompress.os, "replace", replace_then_interrupt)
        with pytest.raises(KeyboardInterrupt):
            ensure_xml(gz_path, xml_path, workers=1)
        monkeypatch.undo()
        decompressed = _record_decompressions(monkeypatch)

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert decompressed == []
        assert xml_path.read_bytes() == _XML

    @pytest.mark.parametrize("marker", ["gz_only", "not_json", "not_an_object"])
    def test_marker_not_identifying_xml_rejected_and_untouched(
        self, monkeypatch, tmp_path, marker
    ):
        """A marker from a version that recorded only the .gz, or a damaged one, proves nothing about the XML."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        xml_path.write_bytes(_XML)
        stat = gz_path.stat()
        gz_only = {
            "gz_path": str(gz_path.resolve()),
            "mtime_ns": stat.st_mtime_ns,
            "size": stat.st_size,
        }
        content = {
            "gz_only": json.dumps(gz_only, sort_keys=True).encode(),
            "not_an_object": b"[]",
            "not_json": b"\xff",
        }[marker]
        (tmp_path / "test.xml.discogskit").write_bytes(content)
        decompressed = _record_decompressions(monkeypatch)

        with pytest.raises(
            ForeignXmlError,
            match=r"^test\.xml can't be confirmed as discogskit's \(its marker, "
            r"test\.xml\.discogskit, is damaged or from an older version\); "
            r"move or delete it$",
        ):
            ensure_xml(gz_path, xml_path, workers=1)

        assert decompressed == []
        assert xml_path.read_bytes() == _XML

    def test_old_cache_cannot_skip_header_checks(self, tmp_path):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(
            next(
                c.compressed for c in corpus.framing_cases() if c.name == "reserved-40"
            )
        )
        xml_path = tmp_path / "test.xml"
        xml_path.write_bytes(_XML)
        marker = tmp_path / "test.xml.discogskit"
        marker.write_text(
            json.dumps(
                {
                    "source": decompress._source_identity(gz_path),
                    "xml": decompress._xml_identity(xml_path),
                }
            )
        )

        with pytest.raises(DecompressError):
            ensure_xml(gz_path, xml_path, workers=1)

        assert not xml_path.exists()
        assert not marker.exists()

    def test_old_cache_survives_missing_source(self, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        marker = tmp_path / "test.xml.discogskit"
        recorded = json.loads(marker.read_bytes())
        del recorded["gzip_headers_checked"]
        old_marker = json.dumps(recorded).encode()
        marker.write_bytes(old_marker)
        gz_path.unlink()

        with pytest.raises(FileNotFoundError):
            ensure_xml(gz_path, xml_path, workers=1)

        assert xml_path.read_bytes() == _XML
        assert marker.read_bytes() == old_marker

    def test_own_leftover_reused(self, monkeypatch, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        decompressed = _record_decompressions(monkeypatch)

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert decompressed == []
        assert xml_path.read_bytes() == _XML

    def test_xml_replaced_during_refresh_check_survives(self, monkeypatch, tmp_path):
        """A file renamed in while a stale cache is being checked isn't deleted as that cache."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        _leave_cached_xml(gz_path, xml_path)
        _write_gz(gz_path, _XML.replace(b"hello", b"newer dump"))
        users_own = _XML.replace(b"hello", b"other")
        real_source_identity = decompress._source_identity
        checks = []

        def replace_during_second_check(path):
            checks.append(path)
            if len(checks) == 2:  # the check under the write lock, before the refresh
                _replace_keeping_size_and_mtime(xml_path, users_own)
            return real_source_identity(path)

        monkeypatch.setattr(decompress, "_source_identity", replace_during_second_check)

        with pytest.raises(ForeignXmlError, match=r"move or delete it$"):
            ensure_xml(gz_path, xml_path, workers=1)

        assert xml_path.read_bytes() == users_own

    def test_xml_replaced_during_run_survives_cleanup(self, tmp_path):
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        lease = ensure_xml(gz_path, xml_path, workers=1)
        users_own = _XML.replace(b"hello", b"other")
        _replace_keeping_size_and_mtime(xml_path, users_own)
        out = io.StringIO()

        with using(Console(file=out, width=200)):
            lease.release(remove_xml=True)

        assert xml_path.read_bytes() == users_own
        assert "kept test.xml, replaced or modified during the run" in out.getvalue()


class TestConcurrentRuns:
    def test_run_starting_mid_decompression_gets_complete_xml(self, tmp_path):
        """Separate processes: CLI runs share nothing in memory, so neither may a test."""
        ctx = multiprocessing.get_context("spawn")
        _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        results = ctx.Queue()
        first_blocked, first_go, first_started = ctx.Event(), ctx.Event(), ctx.Event()
        second_blocked, second_go, second_started = (
            ctx.Event(),
            ctx.Event(),
            ctx.Event(),
        )
        first = ctx.Process(
            args=(xml_path, first_blocked, first_go, results, first_started),
            target=_ensure_xml_in_child,
        )
        second = ctx.Process(
            args=(xml_path, second_blocked, second_go, results, second_started),
            target=_ensure_xml_in_child,
        )
        first.start()
        try:
            assert first_started.wait(30)
            assert (tmp_path / "test.xml.partial").exists()
            second.start()
            # Unfixed, the second run decompresses on its own; fixed, it waits.
            deadline = time.monotonic() + 30
            while not (second_blocked.is_set() or second_started.is_set()):
                assert time.monotonic() < deadline, "second run neither waited nor ran"
                time.sleep(0.01)
            assert second_blocked.is_set()
            assert not second_started.is_set()
            first_go.set()
            returned_first = results.get(timeout=30)
            second_go.set()
            returned_second = results.get(timeout=30)
        finally:
            first_go.set()
            second_go.set()
            for process in (first, second):
                if process.pid is None:  # never started
                    continue
                process.join(30)
                if process.is_alive():  # a hung run must not hang the suite
                    process.kill()
                    process.join()

        assert (first.exitcode, second.exitcode) == (0, 0)
        assert returned_first == _XML
        assert returned_second == _XML
        assert xml_path.read_bytes() == _XML

    def test_last_run_out_removes_xml(self, tmp_path):
        """A finishing run doesn't delete the XML while another run still reads it."""
        gz_path = _write_gz(tmp_path / "test.xml.gz")
        xml_path = tmp_path / "test.xml"
        first = ensure_xml(gz_path, xml_path, workers=1)
        second = ensure_xml(gz_path, xml_path, workers=1)

        second.release(remove_xml=True)
        assert xml_path.read_bytes() == _XML

        first.release(remove_xml=True)
        assert sorted(p.name for p in tmp_path.iterdir()) == [
            "test.xml.gz",
            "test.xml.lock",
        ]


class TestDecompress:
    def test_decompress_gz_file(self, tmp_path):
        """ensure_xml decompresses a .gz file to .xml."""
        xml_content = b"<?xml version='1.0'?>\n<root>hello</root>"
        gz_path = tmp_path / "test.xml.gz"
        with gzip.open(gz_path, "wb") as f:
            f.write(xml_content)

        xml_path = tmp_path / "test.xml"
        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.exists()
        assert xml_path.read_bytes() == xml_content

    @pytest.mark.parametrize("workers", [1, 4])
    @pytest.mark.parametrize(
        "case",
        [case for case in corpus.framing_cases() if not case.reject],
        ids=lambda case: case.name,
    )
    def test_member_headers_keep_valid_output(self, tmp_path, case, workers):
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(case.compressed)
        xml_path = tmp_path / "test.xml"

        ensure_xml(gz_path, xml_path, workers=workers).release(remove_xml=False)

        assert xml_path.read_bytes() == case.original

    @pytest.mark.parametrize(
        "first",
        # Over 4 MiB, the child records a checkpoint inside the first member, so the
        # footer check reads back from a non-zero offset.
        [_XML * 1000, _XML * 120_000],
        ids=["one_checkpoint", "two_checkpoints"],
    )
    @pytest.mark.parametrize(
        "last", [_XML, b""], ids=["non_empty_last_member", "empty_last_member"]
    )
    def test_multi_member_gz_decompressed(self, tmp_path, first, last):
        """The footer check finds the last member's start inside the output,
        and accepts a real empty last member (an all-zero footer).
        """
        gz_path = tmp_path / "test.xml.gz"
        gz_path.write_bytes(gzip.compress(first) + gzip.compress(last))
        xml_path = tmp_path / "test.xml"

        ensure_xml(gz_path, xml_path, workers=1).release(remove_xml=False)

        assert xml_path.read_bytes() == first + last
