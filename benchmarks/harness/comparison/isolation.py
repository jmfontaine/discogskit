"""Run the stages of one comparison case in a private workspace.

Each stage sees the operating system's runtime, its read-only inputs and the case's workspace, its only writable
directory, which is also its home and temporary directory. Only database stages get a private PostgreSQL socket.
There is no IP network or inherited environment. macOS uses
``sandbox-exec`` and Linux ``bwrap``; without them the run is refused. This keeps cooperating tools apart from the
machine they are compared on; it is no security boundary against hostile code.
"""

from __future__ import annotations

import os
import shutil
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

from ...ci import BenchmarkError
from .. import metrics
from .postgres import Database

_SANDBOX_EXEC = "/usr/bin/sandbox-exec"
_WATCHDOG_INTERVAL = 0.1
# Records the PID, which every later exec keeps and which leads the run's process group, then limits the size of each
# file (bash counts 1024-byte blocks) and enters the work directory.
_WRAPPER = 'echo "$$" > "$0" && ulimit -f "$1" && cd "$2" && shift 2 && exec "$@"'

_LINUX_SYSTEM = (
    "/bin",
    "/etc/alternatives",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d",
    "/etc/localtime",
    "/lib",
    "/lib32",
    "/lib64",
    "/sbin",
    "/sys/devices/system/cpu",
    "/sys/fs/cgroup",
    "/usr",
)
# system.sb adds what dyld and libSystem need. Metadata is readable everywhere, to follow symlinks and resolve paths.
_PROFILE = """\
(version 1)
(deny default)
(import "system.sb")
(allow dynamic-code-generation)
(allow file-read-metadata)
(allow ipc-posix-sem)
(allow process-fork)
(allow process-info* (target same-sandbox))
(allow signal (target same-sandbox))
(allow file-read* file-map-executable process-exec
    (subpath "/bin")
    (subpath "/usr/bin")
    (subpath "/usr/lib"){readonly})
(allow file-read* file-write* file-map-executable (subpath (param "WORK")))
"""


def _sandbox(readonly: list[Path], work: Path, database: Database | None) -> list[str]:
    """The command prefix that confines what follows it."""
    if sys.platform == "darwin" and os.access(_SANDBOX_EXEC, os.X_OK):
        rules = "".join(
            f'\n    (subpath (param "READ{index}"))' for index in range(len(readonly))
        )
        parameters = [f"-DWORK={work}"]
        parameters += [f"-DREAD{index}={path}" for index, path in enumerate(readonly)]
        profile = _PROFILE.format(readonly=rules)
        if database:
            parameters.append(f"-DPGSOCKET={database.socket}")
            profile += '(allow network-outbound (remote unix-socket (literal (param "PGSOCKET"))))\n'
            # Pure-Python psycopg locates libpq through pg_config. Homebrew puts the
            # dependent dylibs in other formulae, not under PostgreSQL's own prefix.
            prefix = database.psql.parent.parent
            libraries = next(
                (p for p in prefix.parents if p.name == "Cellar"), prefix / "lib"
            )
            parameters.extend(
                [
                    f"-DPGCONFIG={database.psql.with_name('pg_config')}",
                    f"-DPGLIBS={libraries}",
                ]
            )
            profile += r"""
(allow file-read* file-map-executable process-exec (literal (param "PGCONFIG")))
(allow file-read* file-map-executable
    (require-all (subpath (param "PGLIBS")) (regex #"\.dylib$")))
"""
        return [_SANDBOX_EXEC, *parameters, "-p", profile]
    if sys.platform == "linux" and (bwrap := shutil.which("bwrap")):
        # PID 1 without bwrap's own init in between, so that wait4 accounts for the command's CPU time.
        prefix = [bwrap, "--unshare-all", "--die-with-parent", "--as-pid-1"]
        prefix += ["--proc", "/proc", "--dev", "/dev"]
        for path in _LINUX_SYSTEM:
            prefix += ["--ro-bind-try", path, path]
        for path in readonly:
            prefix += ["--ro-bind", str(path), str(path)]
        if database:
            socket = str(database.socket)
            prefix += ["--ro-bind", socket, socket]
        return [
            *prefix,
            "--bind",
            str(work),
            str(work),
            "--remount-ro",
            "/",
            "--chdir",
            str(work),
            "--",
        ]
    raise BenchmarkError("isolation needs sandbox-exec on macOS or bwrap on Linux")


def _environment(work: Path) -> dict[str, str]:
    env = {
        "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
        "DOTNET_EnableDiagnostics": "0",
        "DOTNET_NOLOGO": "1",
        "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
        "HOME": str(work),
        "LC_ALL": "C.UTF-8",
        "PATH": "/usr/bin:/bin",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
        "TEMP": str(work),
        "TMP": str(work),
        "TMPDIR": str(work),
    }
    if sys.platform == "linux":
        # .NET's W^X maps its code through a huge in-memory file, which the file size limit breaks.
        env["DOTNET_EnableWriteXorExecute"] = "0"
    return env


@contextmanager
def _workspace_limit(
    work: Path, pid_file: Path, max_bytes: int
) -> Generator[None, None, None]:
    """Kill the run whose PID is in ``pid_file`` once ``work`` takes up more than ``max_bytes``."""
    done = threading.Event()

    def watch() -> None:
        while not done.wait(_WATCHDOG_INTERVAL):
            if metrics._allocated_bytes(work) > max_bytes:
                # The run may just have ended.
                with suppress(ProcessLookupError, PermissionError):
                    os.killpg(int(pid_file.read_text()), signal.SIGKILL)
                return

    thread = threading.Thread(target=watch, daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()


class CaseTimeout(BenchmarkError):
    """The shared deadline expired before a stage could start."""


class WorkspaceLimit(BenchmarkError):
    """The workspace was already over budget before a stage could start."""


class Workspace:
    """One empty directory per case. Only successful stages can hand files to the next stage."""

    def __init__(self, work: Path, *, max_workspace_mib: int, timeout: int) -> None:
        if timeout <= 0 or max_workspace_mib <= 0:
            raise BenchmarkError("Isolation requires positive limits")
        self.path = work.resolve(strict=True)
        if any(self.path.iterdir()):
            raise BenchmarkError(f"work directory {work} isn't empty")
        self._deadline = time.monotonic() + timeout
        self._failed = False
        self._limit = max_workspace_mib * 1024**2

    def run(
        self,
        command: list[str],
        *,
        database: Database | None = None,
        log: Path,
        readonly: list[Path],
    ) -> dict[str, Any]:
        """Measure one stage under the case's remaining time and total storage budget."""
        if self._failed:
            raise BenchmarkError("Cannot continue a failed case")
        self._failed = True
        work = self.path
        if not Path(command[0]).is_absolute():
            raise BenchmarkError("Isolation requires an absolute executable")
        readable = sorted(
            {
                alias
                for path in readonly
                for alias in (path.absolute(), path.resolve(strict=True))
            }
        )
        for path in readable:
            if path.is_relative_to(work) or work.is_relative_to(path):
                raise BenchmarkError(f"read-only {path} overlaps the work directory")
        if database and not database.socket.is_socket():
            raise BenchmarkError("Missing private PostgreSQL socket")
        log = log.resolve()
        if log.is_relative_to(work):
            raise BenchmarkError(f"log {log} is inside the work directory")
        sandbox = _sandbox(readable, work, database)
        with tempfile.TemporaryDirectory(dir=log.parent) as control:
            pid_file = Path(control, "pid")
            wrapped = [
                "/bin/bash",
                "-c",
                _WRAPPER,
                str(pid_file),
                str(self._limit // 1024),
                str(work),
                *sandbox,
                *command,
            ]
            if metrics._allocated_bytes(work) > self._limit:
                raise WorkspaceLimit("Workspace exceeds storage limit before stage")
            remaining = self._deadline - time.monotonic()
            if remaining <= 0:
                raise CaseTimeout("Case timeout before stage")
            env = _environment(work)
            if database:
                env["PGPASSWORD"] = database.password
                if sys.platform == "darwin":
                    env["PATH"] = f"{database.psql.parent}:{env['PATH']}"
            with _workspace_limit(work, pid_file, self._limit):
                result = metrics.measure(wrapped, env, work, log, remaining, {})
        if result["peak_workspace_bytes"] > self._limit:
            result["status"] = "workspace-limit"
        elif result["diagnostics"]["leftover_processes"]:
            result["status"] = "leaked-process"
        self._failed = result["status"] != "ok"
        return result
