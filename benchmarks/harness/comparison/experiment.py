"""Validate the execution matrix separately from installation and dependency pins."""

from pathlib import Path
from typing import Any

from .. import plan
from . import sources

_LIMITS = {
    "max_cluster_mib": 4096,
    "max_gz_mib": 32,
    "max_runs": 500,
    "max_seconds": 7200,
    "max_workspace_mib": 1024,
    "max_xml_mib": 256,
    "timeout_seconds": 600,
}


def load(path: Path) -> dict[str, Any]:
    spec = plan.load(path)
    fields = ("execution", "profiles", "tools", "workloads")
    plan._fields(spec, fields, fields)
    plan._choices("tools", spec["tools"], sources.TOOLS)
    plan._choices(
        "profiles", spec["profiles"], ("standard", "foreign-keys", "unlogged")
    )
    plan._choices(
        "workloads",
        spec["workloads"],
        ("artists", "labels", "masters", "releases", "complete"),
    )
    limits = spec["execution"]
    plan._fields(limits, tuple(_LIMITS), tuple(_LIMITS))
    for name, maximum in _LIMITS.items():
        plan._number(name, limits[name], maximum)
    return spec
