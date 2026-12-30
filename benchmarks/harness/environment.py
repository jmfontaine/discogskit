"""Describe the machine a study runs on, and which parts of that description a resumed study must match."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

import psutil

from ..ci import _PACKAGES, BenchmarkError
from ..run import _cpu_model
from . import linux, macos

# What changes from one moment to the next on the same machine.
_VOLATILE = ("available_bytes", "disk_free_bytes")


def _versions() -> dict[str, str]:
    versions = {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version}
    for name in (*_PACKAGES, "psutil", "pyyaml"):
        try:
            versions[name] = version(name)
        except PackageNotFoundError:
            continue
    return versions


def discover(work: Path) -> dict[str, Any]:
    """The machine, its effective CPU and memory allowances, the storage under ``work`` and the software versions.

    Everything is JSON serializable. ``cpus`` and ``memory_bytes`` are what a run can use, which affinity and cgroup
    limits can make less than the machine has. ``work`` doesn't need to exist yet.
    """
    work = work.resolve()
    while not work.exists():
        work = work.parent
    memory = psutil.virtual_memory()
    available = memory.available
    logical = os.cpu_count() or 1
    affinity = quota = limit = None
    if sys.platform == "linux":
        affinity = sorted(os.sched_getaffinity(0))
        quota = linux.cpu_quota()
        limit, headroom = linux.memory_limit()
        if headroom is not None:
            available = max(0, min(available, headroom))
        storage = linux.storage(work)
    elif sys.platform == "darwin":
        storage = macos.storage(work)
    else:
        raise BenchmarkError(f"benchmarks don't support {sys.platform}")
    cpu_model = _cpu_model()
    # ARM kernels, such as on AWS Graviton, report no model name.
    if cpu_model == "unknown" and sys.platform == "linux":
        cpu_model = linux.cpu_ids()
    cpus = len(affinity) if affinity else logical
    if quota is not None:
        cpus = max(1, min(cpus, int(quota)))
    virtualization = None
    if sys.platform == "linux" and shutil.which("systemd-detect-virt"):
        virtualization = (
            subprocess.run(
                ["systemd-detect-virt"], capture_output=True, text=True, check=False
            ).stdout.strip()
            or None
        )
    return {
        "affinity": affinity,
        "available_bytes": available,
        "cpu_model": cpu_model,
        "cpu_quota": quota,
        "cpus": cpus,
        "cpus_logical": logical,
        "cpus_physical": psutil.cpu_count(logical=False),
        "disk_free_bytes": shutil.disk_usage(work).free,
        "kernel": platform.release(),
        "machine": platform.machine(),
        "memory_bytes": min(memory.total, limit or memory.total),
        "memory_limit_bytes": limit,
        "memory_total_bytes": memory.total,
        "os": platform.system(),
        "platform": sys.platform,
        "python_build": " ".join(platform.python_build()),
        # GitHub-hosted runners set these; None elsewhere.
        "runner_image": os.environ.get("ImageOS"),
        "runner_image_version": os.environ.get("ImageVersion"),
        "storage": storage,
        "versions": _versions(),
        "virtualization": virtualization,
    }


def identity(env: dict[str, Any]) -> dict[str, Any]:
    """The part of a ``discover`` result that must not change between the runs of one study."""
    return {name: value for name, value in env.items() if name not in _VOLATILE}


def fingerprint(env: dict[str, Any]) -> str:
    """Pin the same machine details for offline reporting that resume checks locally."""
    return hashlib.sha256(
        json.dumps(identity(env), sort_keys=True).encode()
    ).hexdigest()
