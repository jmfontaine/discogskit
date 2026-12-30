"""macOS probes: per-process accounting from libproc, memory pressure and storage."""

from __future__ import annotations

import ctypes
import functools
import os
import plistlib
import subprocess
from pathlib import Path

import psutil

_NETWORK_FILESYSTEMS = ("afpfs", "nfs", "smbfs", "webdav")
_RUSAGE_INFO_V4 = 4


class _RusageInfo(ctypes.Structure):
    """``struct rusage_info_v4`` from <sys/resource.h>."""

    _fields_ = [
        ("ri_uuid", ctypes.c_uint8 * 16),
        *(
            (name, ctypes.c_uint64)
            for name in (
                "ri_user_time",
                "ri_system_time",
                "ri_pkg_idle_wkups",
                "ri_interrupt_wkups",
                "ri_pageins",
                "ri_wired_size",
                "ri_resident_size",
                "ri_phys_footprint",
                "ri_proc_start_abstime",
                "ri_proc_exit_abstime",
                "ri_child_user_time",
                "ri_child_system_time",
                "ri_child_pkg_idle_wkups",
                "ri_child_interrupt_wkups",
                "ri_child_pageins",
                "ri_child_elapsed_abstime",
                "ri_diskio_bytesread",
                "ri_diskio_byteswritten",
                "ri_cpu_time_qos_default",
                "ri_cpu_time_qos_maintenance",
                "ri_cpu_time_qos_background",
                "ri_cpu_time_qos_utility",
                "ri_cpu_time_qos_legacy",
                "ri_cpu_time_qos_user_initiated",
                "ri_cpu_time_qos_user_interactive",
                "ri_billed_system_time",
                "ri_serviced_system_time",
                "ri_logical_writes",
                "ri_lifetime_max_phys_footprint",
                "ri_instructions",
                "ri_cycles",
                "ri_billed_energy",
                "ri_serviced_energy",
                "ri_interval_max_phys_footprint",
                "ri_runnable_time",
            )
        ),
    ]


_PROC_PID_RUSAGE = ctypes.CFUNCTYPE(
    ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p
)
_SYSCTLBYNAME = ctypes.CFUNCTYPE(
    ctypes.c_int,
    ctypes.c_char_p,
    ctypes.c_void_p,
    ctypes.POINTER(ctypes.c_size_t),
    ctypes.c_void_p,
    ctypes.c_size_t,
)


@functools.cache
def _libc() -> ctypes.CDLL:
    return ctypes.CDLL("/usr/lib/libSystem.B.dylib")


def process_usage(pid: int) -> dict[str, int]:
    """Physical footprint and disk I/O of one process; empty once it's gone.

    The footprint is what Activity Monitor shows: private and compressed memory, not the resident set.
    """
    info = _RusageInfo()
    proc_pid_rusage = _PROC_PID_RUSAGE(("proc_pid_rusage", _libc()))
    if proc_pid_rusage(pid, _RUSAGE_INFO_V4, ctypes.byref(info)):
        return {}
    return {
        "lifetime_max_phys_footprint": info.ri_lifetime_max_phys_footprint,
        "phys_footprint": info.ri_phys_footprint,
        "read_bytes": info.ri_diskio_bytesread,
        "write_bytes": info.ri_diskio_byteswritten,
    }


def memory_pressure_level() -> int | None:
    """The machine's memory pressure: 1 normal, 2 warning, 4 critical."""
    level = ctypes.c_int()
    size = ctypes.c_size_t(ctypes.sizeof(level))
    sysctlbyname = _SYSCTLBYNAME(("sysctlbyname", _libc()))
    if sysctlbyname(
        b"kern.memorystatus_vm_pressure_level",
        ctypes.byref(level),
        ctypes.byref(size),
        None,
        0,
    ):
        return None
    return level.value


def storage(path: Path) -> dict[str, str | None]:
    """The kind of storage holding ``path``: "ssd", "hdd", "network" or "unknown"."""
    mount = path.resolve()
    while not os.path.ismount(mount):
        mount = mount.parent
    fstype = next(
        (
            partition.fstype
            for partition in psutil.disk_partitions(all=True)
            if partition.mountpoint == str(mount)
        ),
        "unknown",
    )
    if fstype in _NETWORK_FILESYSTEMS:
        return {"bus": None, "filesystem": fstype, "type": "network"}
    result = subprocess.run(
        ["diskutil", "info", "-plist", str(mount)], capture_output=True, check=False
    )
    info = plistlib.loads(result.stdout) if result.returncode == 0 else {}
    solid = info.get("SolidState")
    kind = "unknown" if solid is None else "ssd" if solid else "hdd"
    return {"bus": info.get("BusProtocol"), "filesystem": fstype, "type": kind}
