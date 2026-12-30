"""Linux probes and controls: cgroup v2, pressure stall information, block devices and the page cache."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path
from typing import Any

from ..ci import _WRAPPER, BenchmarkError, _check_cgroup, _cpu_stat

_CGROUP_ROOT = Path("/sys/fs/cgroup")
# The cgroup controller each limit needs; "affinity" needs none.
_CONTROLLERS = {"cpu_percent": "cpu", "io_mib_s": "io", "memory_mib": "memory"}
_CPU_PERIOD_USEC = 100_000
_NETWORK_FILESYSTEMS = ("9p", "cifs", "fuse.sshfs", "nfs", "nfs4", "smb3", "virtiofs")
_PRESSURE_RESOURCES = ("cpu", "io", "memory")
_REMOVE_TIMEOUT = 5.0


def _own_cgroups() -> list[Path]:
    """This process's cgroup v2 directory and its ancestors; empty without cgroup v2."""
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            own = _CGROUP_ROOT / line.removeprefix("0::").lstrip("/")
            return [
                path
                for path in (own, *own.parents)
                if path.is_relative_to(_CGROUP_ROOT)
            ]
    return []


def _words(path: Path) -> list[str]:
    try:
        return path.read_text().split()
    except FileNotFoundError:
        return []


def cpu_quota() -> float | None:
    """The tightest CPU quota on this process, in cores."""
    quotas = []
    for path in _own_cgroups():
        words = _words(path / "cpu.max")
        if words and words[0] != "max":
            quotas.append(int(words[0]) / int(words[1]))
    return min(quotas, default=None)


def memory_limit() -> tuple[int | None, int | None]:
    """The tightest memory limit on this process and the headroom left under the limits, in bytes."""
    limits, headrooms = [], []
    for path in _own_cgroups():
        words = _words(path / "memory.max")
        if words and words[0] != "max":
            limits.append(int(words[0]))
            headrooms.append(int(words[0]) - int(_words(path / "memory.current")[0]))
    return min(limits, default=None), min(headrooms, default=None)


def _mount(path: Path) -> tuple[str, str]:
    """The filesystem type and source of the mount holding ``path``."""
    best, found = -1, ("unknown", "")
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        before, _, after = line.partition(" - ")
        # Spaces and other separators in a mount point are octal escapes.
        point = Path(before.split()[4].encode().decode("unicode_escape"))
        # Of two mounts on one point, the later one is visible.
        if path.is_relative_to(point) and len(point.parts) >= best:
            fstype, source = after.split()[:2]
            best, found = len(point.parts), (fstype, source)
    return found


def _disk(path: Path) -> Path | None:
    """The sysfs directory of the whole disk under ``path``, or None when no single block device backs it."""
    device = path.stat().st_dev
    if not os.major(device):
        # btrfs and others report an anonymous device; the mount source names the real one.
        source = Path(_mount(path)[1])
        if not source.is_block_device():
            return None
        device = source.stat().st_rdev
    block = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}")
    if not block.exists():
        return None
    block = block.resolve()
    return block.parent if (block / "partition").exists() else block


def cpu_ids() -> str:
    """The first CPU's implementer and part numbers, which identify ARM CPUs, or "unknown"."""
    ids: dict[str, str] = {}
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        name, _, value = line.partition(":")
        if name.strip() in ("CPU implementer", "CPU part"):
            ids.setdefault(name.strip(), value.strip())
    return (
        " ".join(f"{name} {value}" for name, value in sorted(ids.items())) or "unknown"
    )


def storage(path: Path) -> dict[str, str | None]:
    """The kind of storage holding ``path``: "ssd", "hdd", "memory", "network" or "unknown"."""
    fstype = _mount(path)[0]
    kind = "unknown"
    if fstype in ("ramfs", "tmpfs"):
        kind = "memory"
    elif fstype in _NETWORK_FILESYSTEMS:
        kind = "network"
    elif disk := _disk(path):
        rotational = _words(disk / "queue" / "rotational")
        if rotational:
            kind = "hdd" if rotational == ["1"] else "ssd"
    return {"bus": None, "filesystem": fstype, "type": kind}


def drop_caches() -> None:
    """Write dirty pages back and drop the page cache, dentries and inodes."""
    os.sync()
    try:
        subprocess.run(
            ["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"],
            check=True,
            input=b"3\n",
            stdout=subprocess.DEVNULL,
        )
    except subprocess.CalledProcessError as error:
        raise BenchmarkError("can't drop the page cache: sudo -n tee failed") from error


def oom_kills() -> int:
    """How many processes the kernel's OOM killer has killed on this machine."""
    for line in Path("/proc/vmstat").read_text().splitlines():
        if line.startswith("oom_kill "):
            return int(line.split()[1])
    return 0


def _stalls(path: Path, resource: str) -> dict[str, int]:
    """Total stall time in microseconds from the PSI file ``path``; empty without PSI."""
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return {}
    return {
        f"{resource}_{line.split()[0]}_usec": int(line.rsplit("=", 1)[1])
        for line in lines
    }


def system_pressure() -> dict[str, int]:
    """Machine-wide stall totals."""
    totals = {}
    for resource in _PRESSURE_RESOURCES:
        totals |= _stalls(Path("/proc/pressure") / resource, resource)
    return totals


def _keyed(path: Path) -> dict[str, int]:
    return {
        name: int(value)
        for name, value in (line.split() for line in path.read_text().splitlines())
    }


class Cgroup:
    """A fresh cgroup for one run under the delegated ``root``, with ``limits`` applied."""

    def __init__(self, root: Path, limits: dict[str, int], work: Path) -> None:
        _check_cgroup(root)
        enabled = _words(root / "cgroup.subtree_control")
        for limit, controller in _CONTROLLERS.items():
            if limit in limits and controller not in enabled:
                raise BenchmarkError(
                    f"{limit} needs the {controller} controller in {root}/cgroup.subtree_control"
                )
        settings = {"memory.oom.group": "1"}
        if "cpu_percent" in limits:
            quota = limits["cpu_percent"] * _CPU_PERIOD_USEC // 100
            settings["cpu.max"] = f"{quota} {_CPU_PERIOD_USEC}"
        if "io_mib_s" in limits:
            disk = _disk(work)
            if disk is None:
                raise BenchmarkError(
                    f"io_mib_s is unsupported: no block device backs {work}"
                )
            rate = limits["io_mib_s"] * 2**20
            device = (disk / "dev").read_text().strip()
            settings["io.max"] = f"{device} rbps={rate} wbps={rate}"

        self.path = root / f"run-{os.getpid()}-{time.monotonic_ns()}"
        self.path.mkdir()
        self._peaks: dict[str, int] = {}
        try:
            missing = [
                name
                for name in ("cgroup.kill", "memory.peak")
                if not (self.path / name).exists()
            ]
            if missing:
                raise BenchmarkError(f"the kernel is too old: no {', '.join(missing)}")
            if "memory_mib" in limits:
                settings["memory.max"] = str(limits["memory_mib"] * 2**20)
                # Otherwise the run swaps instead of staying within the limit.
                if (self.path / "memory.swap.max").exists():
                    settings["memory.swap.max"] = "0"
            for name, value in settings.items():
                (self.path / name).write_text(value)
        except OSError as error:
            self.path.rmdir()
            raise BenchmarkError(
                f"can't apply {limits} in {self.path}: {error}"
            ) from error
        except BenchmarkError:
            self.path.rmdir()
            raise

    def kill(self) -> None:
        (self.path / "cgroup.kill").write_text("1")

    def populated(self) -> int:
        """How many processes are still in the cgroup."""
        return len(_words(self.path / "cgroup.procs"))

    def remove(self) -> None:
        """Kill whatever is left and delete the cgroup."""
        self.kill()
        deadline = time.monotonic() + _REMOVE_TIMEOUT
        while True:
            try:
                self.path.rmdir()
                return
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.01)

    def results(self) -> dict[str, Any]:
        """CPU, memory, pressure, swap and disk I/O of everything that ran in the cgroup."""
        cpu = _cpu_stat(self.path)
        events = _keyed(self.path / "memory.events")
        pressure: dict[str, Any] = {
            "memory_events": events,
            "method": "cgroup-v2-psi",
            "throttled_usec": cpu.get("throttled_usec"),
        }
        for resource in _PRESSURE_RESOURCES:
            pressure |= _stalls(self.path / f"{resource}.pressure", resource)
        disk_io = None
        if (self.path / "io.stat").exists():
            disk_io = {
                "method": "cgroup-v2-io-stat",
                "read_bytes": 0,
                "write_bytes": 0,
            }
            for line in (self.path / "io.stat").read_text().splitlines():
                counters = dict(item.split("=", 1) for item in line.split()[1:])
                disk_io["read_bytes"] += int(counters.get("rbytes", 0))
                disk_io["write_bytes"] += int(counters.get("wbytes", 0))
        swap_peak = _words(self.path / "memory.swap.peak")
        return {
            "cpu_system_seconds": cpu["system_usec"] / 1e6,
            "cpu_user_seconds": cpu["user_usec"] / 1e6,
            "disk_io": disk_io,
            "memory": {
                "cgroup-v2-memory-peak": int((self.path / "memory.peak").read_text()),
                **self._peaks,
            },
            "oom_killed": events.get("oom_kill", 0) > 0,
            "pressure": pressure,
            "swap_peak_bytes": int(swap_peak[0]) if swap_peak else None,
        }

    def sample(self) -> None:
        stat = _keyed(self.path / "memory.stat")
        for kind in ("anon", "file"):
            name = f"cgroup-v2-{kind}-sampled"
            self._peaks[name] = max(stat[kind], self._peaks.get(name, 0))

    def wrap(self, command: list[str]) -> list[str]:
        """``command``, moved into this cgroup before it starts."""
        return ["/bin/sh", "-c", _WRAPPER, str(self.path), *command]
