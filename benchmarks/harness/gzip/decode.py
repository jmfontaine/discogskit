"""Decode one gzip file in isolation. Only the production qualification writes XML.

Run as ``python -m benchmarks.harness.gzip.decode <request.json>``.

Raw adapters report what the decoder accepted. The guarded rapidgzip experiment checks framing, consumption
and output integrity without writing XML. It is not the production file-backed implementation.
"""

from __future__ import annotations

import gzip
import hashlib
import importlib
import json
import os
import re
import subprocess
import sys
import threading
import time
import zlib
from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from types import ModuleType
from typing import Any

# What production's decompression reads at a time.
_CHUNK_BYTES = 4 * 1024 * 1024

# How much of what a decoder process printed goes into an error message.
_MESSAGE_BYTES = 2000

# Each in-process library's gzip module, and the module defining the error its inflater raises.
_LIBRARIES = {
    "gzip": ("gzip", "zlib"),
    "isal": ("isal.igzip", "isal.isal_zlib"),
    "zlib-ng": ("zlib_ng.gzip_ng", "zlib_ng.zlib_ng"),
}


class InvalidData(ValueError):
    """A positive indication of malformed compressed input."""


class DecoderFailure(RuntimeError):
    """The decoder failed without establishing that the input was malformed."""


class OutputLimit(RuntimeError):
    """The worker stopped the decoder before it could finish."""


@contextmanager
def _rejecting(errors: tuple[type[Exception], ...]) -> Generator[None, None, None]:
    try:
        yield
    except errors as exc:
        if isinstance(exc, (EOFError, gzip.BadGzipFile)):
            raise InvalidData(str(exc)) from exc
        # A native library can report an internal or allocation failure through
        # the same exception type as a format error. Unknowns fail closed.
        message = str(exc).lower()
        if (
            # Linux rapidgzip wheels can report the underlying ISA-L error.
            message
            in (
                "error -1 invalid deflate block found",
                "failed to parse gzip/zlib header (-4: invalid gzip/zlib wrapper found)!",
                "failed to parse gzip/zlib header (-6: incorrect checksum found)!",
            )
            or re.match(
                r"\[isalinflatewrapper\]\[thread \d+\] decoding failed with error code -1: invalid deflate block found!",
                message,
            )
            or message.startswith(
                ("error -3 while decompressing", "mismatching crc32 (")
            )
            or message.endswith(
                (
                    "end of file reached.",
                    "end of file reached!",
                    "incomplete gzip header!",
                    "invalid gzip magic bytes!",
                    "end of file encountered when trying to read zero-terminated string!",
                    "integrity check for length of uncompressed deflate block failed!",
                )
            )
            or (
                message.startswith("mismatching size (")
                and message.endswith("for gzip stream!")
            )
        ):
            raise InvalidData(str(exc)) from exc
        raise DecoderFailure(str(exc)) from exc


class Stream:
    """The decompressed bytes of one input."""

    def __init__(
        self,
        read: Callable[[int], bytes],
        errors: tuple[type[Exception], ...] = (),
        finish: Callable[[], None] | None = None,
    ) -> None:
        self._read = read
        self._errors = errors
        self._finish = finish

    def read(self, size: int) -> bytes:
        """At most ``size`` bytes, which must be positive; ``b""`` once the decoder has accepted the whole input."""
        with _rejecting(self._errors):
            chunk = self._read(size)
        if not chunk and self._finish:
            self._finish()
        return chunk


@contextmanager
def _library(
    module: ModuleType, path: Path, errors: tuple[type[Exception], ...]
) -> Generator[Stream, None, None]:
    with module.open(path, "rb") as raw:
        yield Stream(raw.read, errors)


@contextmanager
def _rapidgzip(
    module: ModuleType, path: Path, workers: int, *, guarded: bool
) -> Generator[Stream, None, None]:
    # Keep missing inputs distinct from rapidgzip's generic open errors.
    bits = path.stat().st_size * 8
    if guarded:
        with path.open("rb") as source:
            header = source.read(10)
            if len(header) != 10 or header[:3] != b"\x1f\x8b\x08" or header[3] & 0xE0:
                raise InvalidData("invalid gzip header")
    errors = (ValueError, RuntimeError)
    with _rejecting(errors):
        raw = module.open(str(path), parallelization=workers)
    with raw:

        def finish() -> None:
            consumed = raw.tell_compressed()
            if consumed != bits:
                raise InvalidData(
                    f"decompression ended at byte {consumed // 8:,} of {bits // 8:,}"
                )

        yield Stream(raw.read, errors, finish if guarded else None)


def _check_stream(path: Path, total: int, crc: int, limit: int) -> None:
    # Single-member fast path. When the footer describes only a suffix we
    # cannot read back discarded XML as production does. Validate all members
    # independently instead; charge the extra pass to this adapter.
    with path.open("rb") as source:
        source.seek(-8, os.SEEK_END)
        footer = source.read(8)
        if (
            footer == crc.to_bytes(4, "little") + (total % 2**32).to_bytes(4, "little")
            and total
        ):
            # An empty first member would hide a malformed second header behind
            # a matching footer. Validate FHCRC and require at least one byte
            # from the first member, otherwise check the whole stream.
            source.seek(0)
            try:
                if zlib.decompressobj(31).decompress(source.read(65536), 1):
                    return
            except zlib.error as exc:
                raise InvalidData(str(exc)) from exc
        from .inputs import _scan

        source.seek(0)
        try:
            actual = _scan(source, path.stat().st_size, limit, crc_only=True)
        except OverflowError as exc:
            raise OutputLimit(str(exc)) from exc
        except (ValueError, zlib.error) as exc:
            raise InvalidData(str(exc)) from exc
        if (actual["xml_bytes"], actual["xml_crc32"]) != (total, crc):
            raise DecoderFailure("output disagrees with an independent decode")


@contextmanager
def _process(command: list[str], path: Path) -> Generator[Stream, None, None]:
    """Decode with ``command``, from its stdin to its stdout.

    The process stays in this one's process group, for whoever kills the group, and is gone when this returns.
    """
    # Both would add options to the command.
    env = {k: v for k, v in os.environ.items() if k not in ("GZIP", "PIGZ")}
    env["LC_ALL"] = "C"
    with (
        open(path, "rb") as source,
        subprocess.Popen(
            command,
            env=env,
            stderr=subprocess.PIPE,
            stdin=source,
            stdout=subprocess.PIPE,
        ) as child,
    ):
        assert child.stdout and child.stderr
        stderr = child.stderr
        printed = bytearray()

        def drain() -> None:
            # Read it all, so that the process never blocks on a full pipe, and keep only the beginning.
            while data := stderr.read(64 * 1024):
                printed.extend(data[: _MESSAGE_BYTES - len(printed)])

        drainer = threading.Thread(target=drain, daemon=True)
        drainer.start()

        def finish() -> None:
            status = child.wait()
            drainer.join()
            message = printed.decode(errors="replace").strip()
            if status < 0:
                raise ChildProcessError(
                    f"{command[0]} was killed by signal {-status}: {message}"
                )
            if status or printed:
                # A generic exit code, warning or I/O error is not a format rejection.
                reason = message.lower()
                if status in (1, 2) and (
                    re.search(
                        r"stdin: header checksum 0x[0-9a-f]+ != computed checksum 0x[0-9a-f]+",
                        reason,
                    )
                    or any(
                        marker in reason
                        for marker in (
                            "not in gzip format",
                            "not compressed",
                            "<stdin> unrecognized format",
                            "stdin is encrypted -- not supported",
                            "stdin has flags 0x40 -- not supported",
                            "stdin has flags 0x80 -- not supported",
                            "unexpected end of file",
                            "invalid compressed data",
                            "invalid compressed format",
                            "invalid deflate",
                            "trailing garbage ignored",
                            "corrupted --",
                            "reserved flags",
                            "invalid header",
                            "header crc error",
                        )
                    )
                ):
                    raise InvalidData(message)
                raise DecoderFailure(
                    f"{command[0]} exited with status {status}: {message}"
                )

        try:
            yield Stream(child.stdout.read, finish=finish)
        finally:
            # Left running only if the reader stopped before the end.
            child.kill()
            drainer.join()


def _opener(
    name: str, workers: int, path: Path, executable: str | None
) -> Callable[[], AbstractContextManager[Stream]]:
    """Return what opens the decoder's stream, having imported what it needs, so that no import is timed."""
    if name in ("rapidgzip", "rapidgzip-guarded"):
        rapidgzip = importlib.import_module("rapidgzip")
        return lambda: _rapidgzip(
            rapidgzip, path, workers, guarded=name == "rapidgzip-guarded"
        )
    if name in _LIBRARIES:
        module_name, inflater_name = _LIBRARIES[name]
        module = importlib.import_module(module_name)
        errors = (
            EOFError,
            gzip.BadGzipFile,
            importlib.import_module(inflater_name).error,
        )
        return lambda: _library(module, path, errors)
    if name not in ("gnu-gzip", "pigz"):
        raise LookupError(f"unknown decoder {name!r}")
    if executable is None or not os.path.isabs(executable):
        raise TypeError(f"{name} needs an absolute executable path, not {executable!r}")
    command = [executable, "-d", "-c"]
    if name == "pigz" and workers:
        command.append(f"-p{workers}")
    return lambda: _process(command, path)


@contextmanager
def reader(
    name: str, workers: int, path: Path, executable: str | None
) -> Generator[Stream, None, None]:
    """Stream the decompressed content of ``path`` through decoder ``name``.

    ``workers`` is rapidgzip's parallelization, or pigz's ``-p`` with 0 for its default; the others ignore it.
    ``executable`` is the absolute path of the gnu-gzip or pigz to run.
    """
    with _opener(name, workers, path, executable)() as stream:
        yield stream


def decode(
    name: str,
    workers: int,
    path: Path,
    executable: str | None,
    *,
    limit: int,
    verify: bool,
    crc: bool = False,
) -> dict[str, Any]:
    """Decode all of ``path``, as ``reader`` does, and time it; raise ``OutputLimit`` past ``limit`` bytes of output.

    The first read asks for one byte, to time the first byte of output, and the second for the rest of the first
    chunk. ``verify`` adds the output's SHA-256. ``crc`` adds the cost of the CRC-32 checkpoints production's
    rapidgzip decompression keeps, without reporting them.
    """
    open_stream = _opener(name, workers, path, executable)
    digest = hashlib.sha256() if verify else None
    checkpoints = [(0, 0)]
    total = 0
    first = last = None
    start = time.perf_counter()
    with open_stream() as stream:
        size = 1
        while chunk := stream.read(size):
            last = time.perf_counter() - start
            if first is None:
                first = last
            total += len(chunk)
            if total > limit:
                raise OutputLimit(f"decompressed output exceeds {limit:,} bytes")
            if digest:
                digest.update(chunk)
            if crc or name == "rapidgzip-guarded":
                checkpoint = (total, zlib.crc32(chunk, checkpoints[-1][1]))
                # The first two reads make up production's first chunk, so they leave one checkpoint.
                if size == _CHUNK_BYTES - 1:
                    checkpoints[-1] = checkpoint
                else:
                    checkpoints.append(checkpoint)
            size = _CHUNK_BYTES - 1 if size == 1 else _CHUNK_BYTES
    if name == "rapidgzip-guarded":
        _check_stream(path, total, checkpoints[-1][1], limit)
    seconds = time.perf_counter() - start
    result: dict[str, Any] = {
        "decode_seconds": seconds,
        "first_byte_seconds": first,
        "last_byte_seconds": last,
        "xml_bytes": total,
    }
    if digest:
        result["xml_sha256"] = digest.hexdigest()
    return result


def _production(
    path: Path, directory: Path, workers: int, limit: int
) -> dict[str, Any]:
    """Exercise actual XML publication in a fresh supervisor-owned directory, outside G1."""
    import resource

    from discogskit.decompress import DecompressError, ensure_xml

    # Restrict writes by the spawned decoder too, not just bytes hashed after publication.
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    cap = max(limit, 1 << 20)
    if soft == resource.RLIM_INFINITY or soft > cap:
        resource.setrlimit(resource.RLIMIT_FSIZE, (cap, hard))
    xml = directory / "production.xml"
    try:
        lease = ensure_xml(path, xml, workers)
    except DecompressError as exc:
        if any(
            (directory / f"production.xml{suffix}").exists()
            for suffix in ("", ".partial", ".discogskit")
        ):
            raise DecoderFailure(
                "production left XML, partial or marker on failure"
            ) from exc
        cause = exc.__cause__
        if isinstance(cause, (TimeoutError, ChildProcessError)):
            raise cause from None
        if isinstance(cause, ValueError) and str(cause).startswith(
            (
                "decompression ended at byte ",
                "invalid gzip member at byte ",
                "too short to end with a gzip footer",
                "the output doesn't end with a complete gzip member",
            )
        ):
            raise InvalidData(str(cause)) from exc
        if isinstance(cause, (ValueError, RuntimeError)):
            with _rejecting((ValueError, RuntimeError)):
                raise cause from None
        raise DecoderFailure(str(exc)) from exc
    try:
        size = xml.stat().st_size
        if size > limit:
            raise OutputLimit(f"decompressed output exceeds {limit:,} bytes")
        with xml.open("rb") as stream:
            return {
                "xml_bytes": size,
                "xml_sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
            }
    finally:
        lease.release(remove_xml=True)


def _save(path: Path, value: dict[str, Any]) -> None:
    partial = path.with_suffix(".tmp")
    partial.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    partial.replace(path)


def main(request_path: Path) -> int:
    """Run the request in ``request_path`` and write ``decoded.json`` next to it; 1 if the input is rejected."""
    if os.name == "posix":
        import resource

        # A decoder that crashes, here or in a process started from here, must not spend the disk on a core dump.
        _, hard = resource.getrlimit(resource.RLIMIT_CORE)
        resource.setrlimit(resource.RLIMIT_CORE, (0, hard))
    request = json.loads(request_path.read_text())
    output = request_path.with_name("decoded.json")
    try:
        if request["name"] == "production":
            result = _production(
                Path(request["path"]),
                request_path.parent,
                request["workers"],
                request["limit"],
            )
        else:
            result = decode(
                request["name"],
                request["workers"],
                Path(request["path"]),
                request["executable"],
                limit=request["limit"],
                verify=request["verify"],
                crc=request["crc"],
            )
    except (
        InvalidData,
        DecoderFailure,
        ChildProcessError,
        OutputLimit,
        MemoryError,
        TimeoutError,
    ) as exc:
        if isinstance(exc, InvalidData):
            failure = "invalid-data"
        elif isinstance(exc, (OutputLimit, MemoryError)):
            failure = "resource-limit"
        elif isinstance(exc, TimeoutError):
            failure = "timeout"
        elif isinstance(exc, ChildProcessError):
            failure = "crash"
        else:
            failure = "decoder-failure"
        _save(output, {"error": str(exc)[:_MESSAGE_BYTES], "failure": failure})
        return 1
    _save(output, result)
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
