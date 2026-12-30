"""Run one benchmarked command and measure its whole process tree.

On Linux with ``DISCOGSKIT_BENCH_CGROUP`` set, as in ``benchmarks/ci.py``, the run gets a cgroup of its own, which
accounts for it exactly and enforces limits. Otherwise CPU time comes from ``wait4`` and memory from sampling the
process tree. The methods don't measure the same thing, so every number carries the name of its method: compare only
numbers of one method.
"""

from __future__ import annotations

import os
import re
import resource
import select
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import psutil

from ..ci import BenchmarkError
from . import linux, macos

# The run starts here, so that a command may run a module of this repository; its paths must therefore be absolute.
_REPOSITORY = Path(__file__).parents[2]
_LIMITS = ("affinity", "cpu_percent", "io_mib_s", "memory_mib")
# The primary ``peak_bytes`` is the first of these that was measured.
_PEAK_METHODS = (
    "cgroup-v2-memory-peak",
    "tree-phys-footprint-sampled",
    "tree-pss-sampled",
    "tree-rss-sampled",
)
# Seconds between samples. Sampling starts faster and doubles up to this, so that short runs get several samples.
_INTERVAL = 0.1
_FIRST_INTERVAL = 0.005
_WORKSPACE_INTERVAL = 0.5
# Diagnostic samples kept; past this, every other one is dropped and half as many are recorded from then on.
_MAX_SAMPLES = 1000
# Output kept in the log: its beginning and its end.
_HEAD_BYTES = 256 * 1024
_TAIL_BYTES = 768 * 1024
# Seconds a timed-out run gets after SIGTERM, and a finished run's stragglers get to exit by themselves.
_TERMINATE_GRACE = 5.0
_LEFTOVER_GRACE = 1.0

_SECRET_NAME = re.compile(
    r"(?:ACCESS_KEY(?:_ID)?|PASSWORD|PASSWD|SECRET(?:_KEY)?|TOKEN)$", re.IGNORECASE
)
_URL_PASSWORD = re.compile(
    r"([a-z][a-z0-9+.-]*://[^\s/@:'\"]*:)[^\s/'\"]+(?=@)", re.IGNORECASE
)
_KEYWORD_PASSWORD = re.compile(
    r"((?:passw(?:or)?d|secret|token)\s*=\s*)('(?:[^'\\]|\\.)*'|[^\s&'\",;]+)",
    re.IGNORECASE,
)


def prepare_cache(cache: str) -> str:
    """Put the page cache in the state the next run should start from, and return that state.

    "cold" drops the caches, which only a dedicated Linux machine (``DISCOGSKIT_BENCH_DEDICATED=1``) allows.
    "natural" leaves them alone. "auto" is "cold" where allowed, else "natural".
    """
    dedicated = (
        sys.platform == "linux" and os.environ.get("DISCOGSKIT_BENCH_DEDICATED") == "1"
    )
    if cache == "auto":
        cache = "cold" if dedicated else "natural"
    if cache == "cold":
        if not dedicated:
            raise BenchmarkError(
                "a cold cache needs Linux and DISCOGSKIT_BENCH_DEDICATED=1"
            )
        linux.drop_caches()
    elif cache != "natural":
        raise BenchmarkError(f"unknown cache state {cache!r}")
    return cache


def _secrets(env: dict[str, str]) -> list[str]:
    """Passwords and tokens found in ``env``, longest first."""
    found = set()
    for name, value in env.items():
        if _SECRET_NAME.search(name):
            found.add(value)
        if "://" in value:
            with suppress(ValueError):
                if password := urlsplit(value).password:
                    found |= {password, unquote(password)}
        found |= {match[2].strip("'") for match in _KEYWORD_PASSWORD.finditer(value)}
    # A shorter value would blank out ordinary text, and the patterns still cover it in a DSN.
    return sorted((secret for secret in found if len(secret) >= 3), key=len)[::-1]


def _scrub(text: str, secrets: list[str]) -> str:
    text = _URL_PASSWORD.sub(r"\1***", text)
    text = _KEYWORD_PASSWORD.sub(r"\1***", text)
    for secret in secrets:
        text = text.replace(secret, "***")
    return text


class _Output:
    """Drain a run's output in a thread, keeping a bounded beginning and end of it."""

    def __init__(self) -> None:
        self.size = 0
        self._head = bytearray()
        self._tail = bytearray()
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def truncated(self) -> bool:
        return self.size > len(self._head) + len(self._tail)

    def start(self, fd: int) -> None:
        self._thread = threading.Thread(target=self._drain, args=(fd,), daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Read what's left, without waiting for a process that still holds the pipe open."""
        self._stopping.set()
        if self._thread:
            self._thread.join()

    def _drain(self, fd: int) -> None:
        while True:
            stopping = self._stopping.is_set()
            if not select.select([fd], [], [], 0 if stopping else 0.05)[0]:
                if stopping:
                    return
                continue
            chunk = os.read(fd, 65536)
            if not chunk:
                return
            self.size += len(chunk)
            room = _HEAD_BYTES - len(self._head)
            self._head += chunk[:room]
            self._tail += chunk[room:]
            del self._tail[:-_TAIL_BYTES]

    def write(self, log: Path, secrets: list[str]) -> None:
        if self.truncated:
            # Cut at line ends: half a line could hold a secret the patterns no longer recognize.
            head = self._head[: self._head.rfind(b"\n") + 1]
            newline = self._tail.find(b"\n")
            tail = self._tail[newline + 1 :] if newline >= 0 else b""
            dropped = self.size - len(head) - len(tail)
            data = head + f"[... {dropped} bytes dropped ...]\n".encode() + tail
        else:
            data = self._head + self._tail
        log.write_text(_scrub(data.decode(errors="replace"), secrets), encoding="utf-8")


def _allocated_bytes(root: Path) -> int:
    """Disk space allocated to the files under ``root``, which may change while it's read."""
    total = 0
    directories: list[str | Path] = [root]
    while directories:
        with (
            suppress(FileNotFoundError, NotADirectoryError),
            os.scandir(directories.pop()) as entries,
        ):
            for entry in entries:
                with suppress(FileNotFoundError):
                    total += entry.stat(follow_symlinks=False).st_blocks * 512
                    if entry.is_dir(follow_symlinks=False):
                        directories.append(entry.path)
    return total


def _process_usage(process: psutil.Process) -> dict[str, int]:
    if sys.platform == "darwin":
        rss = process.memory_info().rss
        return {"rss": rss, **macos.process_usage(process.pid)}
    memory = process.memory_full_info()._asdict()
    return {name: memory[name] for name in ("pss", "rss", "uss")}


class _Sampler:
    """What can only be observed while the run is alive."""

    def __init__(
        self, work: Path, cgroup: linux.Cgroup | None, diagnostic: bool
    ) -> None:
        self.cgroup = cgroup
        self.diagnostic = diagnostic
        self.work = work
        self.count = 0
        self.disk_io: dict[psutil.Process, tuple[int, int]] = {}
        self.max_processes: int | None = None
        self.peaks: dict[str, int] = {}
        self.pressure_level: int | None = None
        self.processes: set[psutil.Process] = set()
        self.root: psutil.Process | None = None
        self.samples: list[dict[str, Any]] = []
        self.workspace_peak = self.workspace_start = _allocated_bytes(work)
        self._stride = 1
        self._workspace_due = 0.0

    def attach(self, pid: int) -> None:
        with suppress(psutil.NoSuchProcess):
            self.root = psutil.Process(pid)
            self.processes.add(self.root)

    def sample(self, seconds: float) -> None:
        if self.cgroup:
            self.cgroup.sample()
        # The cgroup accounts for the tree better than reading every process would, which only diagnostics need.
        if self.cgroup is None or self.diagnostic:
            self._sample_tree(seconds)
        if sys.platform == "darwin" and (level := macos.memory_pressure_level()):
            self.pressure_level = max(level, self.pressure_level or 0)
        if seconds >= self._workspace_due:
            self.sample_workspace()
            self._workspace_due = seconds + _WORKSPACE_INTERVAL
        self.count += 1

    def sample_workspace(self) -> None:
        self.workspace_peak = max(self.workspace_peak, _allocated_bytes(self.work))

    def _peak(self, method: str, value: int) -> None:
        self.peaks[method] = max(value, self.peaks.get(method, 0))

    def _sample_tree(self, seconds: float) -> None:
        if self.root is None:
            return
        try:
            tree = [self.root, *self.root.children(recursive=True)]
        except psutil.Error:
            return
        record = self.diagnostic and self.count % self._stride == 0
        totals: Counter[str] = Counter()
        rows = []
        for process in tree:
            try:
                usage = _process_usage(process)
                if record:
                    with process.oneshot():
                        cpu = process.cpu_times()
                        rows.append(
                            {
                                "cpu_system_seconds": cpu.system,
                                "cpu_user_seconds": cpu.user,
                                "name": process.name(),
                                "pid": process.pid,
                                "threads": process.num_threads(),
                                **usage,
                            }
                        )
            except psutil.Error:
                continue
            self.processes.add(process)
            totals.update(usage)
            if "lifetime_max_phys_footprint" in usage:
                self._peak(
                    "max-process-lifetime-phys-footprint",
                    usage["lifetime_max_phys_footprint"],
                )
            if "read_bytes" in usage:
                self.disk_io[process] = usage["read_bytes"], usage["write_bytes"]
        self.max_processes = max(self.max_processes or 0, len(tree))
        for name in ("phys_footprint", "pss", "rss", "uss"):
            if totals[name]:
                self._peak(f"tree-{name.replace('_', '-')}-sampled", totals[name])
        if record:
            self.samples.append({"processes": rows, "seconds": seconds})
            if len(self.samples) >= _MAX_SAMPLES:
                del self.samples[1::2]
                self._stride *= 2


def _signal_tree(pgid: int, processes: set[psutil.Process], signum: int) -> None:
    # The run leads its own process group; the known processes include any that left it.
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, signum)
    for process in processes:
        with suppress(psutil.Error):
            process.send_signal(signum)


@contextmanager
def _exit_on_termination() -> Generator[None, None, None]:
    """Turn SIGHUP and SIGTERM into ``SystemExit``, so that the run is killed on the way out."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def _exit(signum: int, frame: object) -> None:
        raise SystemExit(128 + signum)

    previous = {
        signum: signal.signal(signum, _exit)
        for signum in (signal.SIGHUP, signal.SIGTERM)
    }
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _spawn(
    command: list[str], env: dict[str, str], cpus: int | None
) -> subprocess.Popen[bytes]:
    def start() -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            command,
            cwd=_REPOSITORY,
            env=env,
            start_new_session=True,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
        )

    if sys.platform != "linux" or cpus is None:
        return start()
    allowed = os.sched_getaffinity(0)
    if cpus > len(allowed):
        raise BenchmarkError(f"affinity {cpus} exceeds the {len(allowed)} allowed CPUs")
    # The child inherits this thread's affinity, and its own children inherit it in turn.
    os.sched_setaffinity(0, sorted(allowed)[:cpus])
    try:
        return start()
    finally:
        os.sched_setaffinity(0, allowed)


def _execute(
    command: list[str],
    env: dict[str, str],
    cpus: int | None,
    timeout: float,
    sampler: _Sampler,
    output: _Output,
) -> tuple[int, float, bool, resource.struct_rusage, int]:
    """Run ``command``, and return its return code, wall time, whether it timed out, its resource usage and how many
    processes outlived it. Nothing it started survives this call, whether it returns or raises.
    """
    done = threading.Event()
    reaped: list[tuple[int, resource.struct_rusage, float]] = []
    start = time.perf_counter()
    process = _spawn(command, env, cpus)

    def reap() -> None:
        _, status, usage = os.wait4(process.pid, 0)
        finished = time.perf_counter()
        process.returncode = os.waitstatus_to_exitcode(status)
        reaped.append((process.returncode, usage, finished))
        done.set()

    timed_out = False
    wall = 0.0
    leftovers = 0
    assert process.stdout
    threading.Thread(target=reap, daemon=True).start()
    try:
        output.start(process.stdout.fileno())
        sampler.attach(process.pid)
        deadline = start + timeout
        interval = _FIRST_INTERVAL
        while not done.wait(max(0.0, min(interval, deadline - time.perf_counter()))):
            now = time.perf_counter()
            if now >= deadline:
                timed_out, wall = True, now - start
                _signal_tree(process.pid, sampler.processes, signal.SIGTERM)
                done.wait(_TERMINATE_GRACE)
                break
            sampler.sample(now - start)
            interval = min(interval * 2, _INTERVAL)
        sampler.sample_workspace()
    finally:
        if not done.is_set():
            _signal_tree(process.pid, sampler.processes, signal.SIGKILL)
            done.wait()
        if sampler.cgroup:
            deadline = time.monotonic() + _LEFTOVER_GRACE
            while sampler.cgroup.populated() and time.monotonic() < deadline:
                time.sleep(0.01)
            leftovers = sampler.cgroup.populated()
            sampler.cgroup.kill()
        else:
            _, alive = psutil.wait_procs(
                [child for child in sampler.processes if child != sampler.root],
                timeout=_LEFTOVER_GRACE,
            )
            leftovers = len(alive)
        _signal_tree(process.pid, sampler.processes, signal.SIGKILL)
        output.stop()
        process.stdout.close()
    returncode, usage, finished = reaped[0]
    return returncode, wall or finished - start, timed_out, usage, leftovers


def _system_counters() -> dict[str, Any]:
    """Machine-wide counters, read before and after a run."""
    counters: dict[str, Any] = {"swap": psutil.swap_memory()}
    if sys.platform == "linux":
        counters["oom_kills"] = linux.oom_kills()
        counters["pressure"] = linux.system_pressure()
    return counters


def measure(
    command: list[str],
    env: dict[str, str],
    work: Path,
    log: Path,
    timeout: float,
    limits: dict[str, int],
) -> dict[str, Any]:
    """Run ``command`` from the repository root, with environment ``env``, for at most ``timeout`` seconds and measure
    it.

    ``work`` is the directory whose disk use is watched. ``log`` gets the run's output, bounded and without secrets.
    ``limits`` may set ``affinity`` (number of CPUs), ``cpu_percent`` (100 is one core), ``io_mib_s`` and
    ``memory_mib``; all but ``affinity`` need a cgroup, and none work outside Linux. A limit that can't be enforced
    raises ``BenchmarkError``: it is never ignored. A run that fails, times out or runs out of memory doesn't raise;
    its ``status`` says so.

    With ``DISCOGSKIT_BENCH_DIAGNOSTIC=1``, ``diagnostics["samples"]`` holds per-process samples.
    """
    for name, value in limits.items():
        if name not in _LIMITS or value <= 0:
            raise BenchmarkError(f"unsupported limit {name}={value!r}")
    if sys.platform not in ("darwin", "linux"):
        raise BenchmarkError(f"benchmarks don't support {sys.platform}")
    if limits and sys.platform != "linux":
        raise BenchmarkError(f"{sys.platform} can't enforce {', '.join(limits)}")
    cgroup = None
    root = os.environ.get("DISCOGSKIT_BENCH_CGROUP")
    if sys.platform == "linux" and root:
        cgroup = linux.Cgroup(Path(root), limits, work)
    elif needy := [name for name in limits if name != "affinity"]:
        raise BenchmarkError(f"{', '.join(needy)} needs DISCOGSKIT_BENCH_CGROUP")

    output = _Output()
    try:
        sampler = _Sampler(work, cgroup, env.get("DISCOGSKIT_BENCH_DIAGNOSTIC") == "1")
        before = _system_counters()
        harness_cpu = time.process_time()
        with _exit_on_termination():
            try:
                returncode, wall, timed_out, usage, leftovers = _execute(
                    cgroup.wrap(command) if cgroup else command,
                    env,
                    limits.get("affinity"),
                    timeout,
                    sampler,
                    output,
                )
            finally:
                # Also when interrupted: the log then shows how far the run got.
                output.write(log, _secrets({**os.environ, **env}))
        harness_cpu = time.process_time() - harness_cpu
        after = _system_counters()
        accounted = cgroup.results() if cgroup else None
    finally:
        if cgroup:
            cgroup.remove()

    memory = dict(sampler.peaks)
    if sys.platform == "darwin":
        # The largest single process, not the tree. Not on Linux, where a process starts with its parent's maximum,
        # here the harness's own.
        memory["wait4-max-process-rss"] = usage.ru_maxrss
    swap = {
        # psutil's macOS counters are all page-ins and page-outs, not only those of swap.
        "method": "system-pageins-pageouts"
        if sys.platform == "darwin"
        else "system-swap",
        "in_bytes": after["swap"].sin - before["swap"].sin,
        "out_bytes": after["swap"].sout - before["swap"].sout,
        "used_end_bytes": after["swap"].used,
        "used_start_bytes": before["swap"].used,
    }
    disk_io: dict[str, Any] | None = None
    pressure: dict[str, Any] = {"method": None}
    oom_killed = False
    if sys.platform == "darwin":
        if sampler.disk_io:
            disk_io = {
                "method": "proc-rusage-sampled",
                "read_bytes": sum(read for read, _ in sampler.disk_io.values()),
                "write_bytes": sum(write for _, write in sampler.disk_io.values()),
            }
        pressure = {
            "max_level": sampler.pressure_level,
            "method": "system-memorystatus-level",
        }
    elif sys.platform == "linux":
        # Linux counts 512-byte blocks of the run and of the descendants it waited for.
        disk_io = {
            "method": "wait4-rusage-blocks",
            "read_bytes": usage.ru_inblock * 512,
            "write_bytes": usage.ru_oublock * 512,
        }
        if before["pressure"]:
            pressure = {
                "method": "system-psi",
                **{
                    name: after["pressure"][name] - total
                    for name, total in before["pressure"].items()
                },
            }
        oom_killed = (
            returncode == -signal.SIGKILL and after["oom_kills"] > before["oom_kills"]
        )
    cpu: dict[str, Any] = {
        "cpu_method": "wait4-rusage",
        "cpu_system_seconds": usage.ru_stime,
        "cpu_user_seconds": usage.ru_utime,
    }
    if accounted:
        cpu = {
            "cpu_method": "cgroup-v2-cpu-stat",
            "cpu_system_seconds": accounted["cpu_system_seconds"],
            "cpu_user_seconds": accounted["cpu_user_seconds"],
        }
        disk_io = accounted["disk_io"] or disk_io
        memory |= accounted["memory"]
        oom_killed = accounted["oom_killed"]
        pressure = accounted["pressure"]
        swap["cgroup_peak_bytes"] = accounted["swap_peak_bytes"]
    if timed_out:
        status = "timeout"
    elif returncode == 0:
        status = "ok"
    else:
        status = "oom" if oom_killed else "failed"
    peak_method = next((method for method in _PEAK_METHODS if method in memory), None)
    diagnostics: dict[str, Any] = {
        "harness_cpu_seconds": harness_cpu,
        "leftover_processes": leftovers,
        "max_processes": sampler.max_processes,
        "output_bytes": output.size,
        "output_truncated": output.truncated,
        "sample_count": sampler.count,
    }
    if sampler.diagnostic:
        diagnostics["samples"] = sampler.samples
    return {
        **cpu,
        "average_cpu_cores": (cpu["cpu_user_seconds"] + cpu["cpu_system_seconds"])
        / wall,
        "diagnostics": diagnostics,
        "disk_io": disk_io,
        "limits": dict(limits),
        "memory": memory,
        "peak_bytes": memory[peak_method] if peak_method else None,
        "peak_method": peak_method,
        "peak_workspace_bytes": sampler.workspace_peak,
        "pressure": pressure,
        "returncode": returncode,
        "status": status,
        "swap": swap,
        "wall_seconds": wall,
        "workspace_start_bytes": sampler.workspace_start,
    }
