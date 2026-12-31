"""Run one command of a tool comparison in a sandbox and measure it.

The command sees the operating system's runtime, the ``readonly`` paths and ``work``, its only writable directory, which
is also its home and temporary directory. It gets no network and nothing of the harness's environment. macOS uses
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
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

from ...ci import BenchmarkError
from .. import metrics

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


def _sandbox(readonly: list[Path], work: Path) -> list[str]:
    """The command prefix that confines what follows it."""
    if sys.platform == "darwin" and os.access(_SANDBOX_EXEC, os.X_OK):
        rules = "".join(
            f'\n    (subpath (param "READ{index}"))' for index in range(len(readonly))
        )
        parameters = [f"-DWORK={work}"]
        parameters += [f"-DREAD{index}={path}" for index, path in enumerate(readonly)]
        return [_SANDBOX_EXEC, *parameters, "-p", _PROFILE.format(readonly=rules)]
    if sys.platform == "linux" and (bwrap := shutil.which("bwrap")):
        # PID 1 without bwrap's own init in between, so that wait4 accounts for the command's CPU time.
        prefix = [bwrap, "--unshare-all", "--die-with-parent", "--as-pid-1"]
        prefix += ["--proc", "/proc", "--dev", "/dev"]
        for path in _LINUX_SYSTEM:
            prefix += ["--ro-bind-try", path, path]
        for path in readonly:
            prefix += ["--ro-bind", str(path), str(path)]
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


def run(
    command: list[str],
    *,
    work: Path,
    readonly: list[Path],
    log: Path,
    timeout: int,
    max_workspace_mib: int,
) -> dict[str, Any]:
    """Run ``command``, an absolute executable path and its arguments, in a sandbox, and return what
    ``metrics.measure`` reports, treating workspace overflow and process leaks as failures.

    ``work`` must be an empty directory of this run alone. ``readonly`` lists every file and directory outside the
    operating system that the command reads: interpreters, tools, libraries and input. No file may grow beyond
    ``max_workspace_mib``, and the run is killed once ``work`` as a whole is observed exceeding it.
    """
    if not Path(command[0]).is_absolute() or timeout <= 0 or max_workspace_mib <= 0:
        raise BenchmarkError(
            "Isolation requires an absolute executable and positive limits"
        )
    work = work.resolve(strict=True)
    if any(work.iterdir()):
        raise BenchmarkError(f"work directory {work} isn't empty")
    # A path is allowed both as named, which a symlink inside a tool may point to, and as resolved.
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
    log = log.resolve()
    if log.is_relative_to(work):
        raise BenchmarkError(f"log {log} is inside the work directory")
    sandbox = _sandbox(readable, work)
    with tempfile.TemporaryDirectory(dir=log.parent) as control:
        pid_file = Path(control, "pid")
        wrapped = [
            "/bin/bash",
            "-c",
            _WRAPPER,
            str(pid_file),
            str(max_workspace_mib * 1024),
            str(work),
            *sandbox,
            *command,
        ]
        with _workspace_limit(work, pid_file, max_workspace_mib * 1024**2):
            result = metrics.measure(
                wrapped, _environment(work), work, log, timeout, {}
            )
    if result["peak_workspace_bytes"] > max_workspace_mib * 1024**2:
        result["status"] = "workspace-limit"
    elif result["diagnostics"]["leftover_processes"]:
        result["status"] = "leaked-process"
    return result
