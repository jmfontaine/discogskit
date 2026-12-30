"""Resolve a study without launching anything. Plans contain JSON values, never credentials."""

from __future__ import annotations

import inspect
import json
import math
import random
import re
from functools import cache
from itertools import product
from pathlib import Path
from typing import Any

import yaml

from benchmarks.ci import TARGETS
from discogskit import ENTITIES, cli

COMMON = ("chunk_mb", "parse_workers", "write_queue")
POSTGRES = ("pg_index_workers", "pg_write_workers")
LIMITS = ("affinity", "cpu_percent", "io_mib_s", "memory_mib")
PARAMETERS = (*COMMON, *POSTGRES, *LIMITS, "decompress_workers")


class _Loader(yaml.SafeLoader):
    def construct_mapping(self, node: Any, deep: bool = False) -> dict[Any, Any]:
        result = super().construct_mapping(node, deep=deep)
        if len(result) != len(node.value) or not all(
            isinstance(k, str) for k in result
        ):
            raise ValueError(f"Expected unique string keys at {node.start_mark}")
        return result


def load(path: Path) -> dict[str, Any]:
    try:
        spec = yaml.load(path.read_text(), Loader=_Loader)
    except yaml.YAMLError as exc:
        raise ValueError(f"{path}: {exc}") from exc
    if not isinstance(spec, dict):
        raise TypeError(f"{path}: expected a mapping")
    return spec


def _fields(obj: Any, allowed: tuple[str, ...], required: tuple[str, ...] = ()) -> None:
    if not isinstance(obj, dict):
        raise TypeError(f"Expected mapping with keys {allowed}")
    unknown = obj.keys() - set(allowed)
    missing = set(required) - obj.keys()
    if unknown or missing:
        raise ValueError(
            f"Unknown keys: {sorted(unknown)}; missing keys: {sorted(missing)}"
        )


def _number(name: str, value: Any, max_value: int = 2**31 - 1) -> int:
    if type(value) is not int or not 1 <= value <= max_value:
        raise ValueError(
            f"{name}: expected an integer in 1..{max_value}, got {value!r}"
        )
    return value


def _name(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch("[A-Za-z0-9_-]+", value):
        raise ValueError(f"Invalid experiment name: {value!r}")
    return value


def _choices(name: str, values: Any, allowed: tuple[str, ...]) -> list[str]:
    if (
        not isinstance(values, list)
        or not values
        or any(v not in allowed for v in values)
        or len(set(values)) != len(values)
    ):
        raise ValueError(
            f"{name}: expected a nonempty list of distinct values from {allowed}"
        )
    return values


def _value(key: str, value: Any, cpus: int) -> int:
    if (
        key.endswith("_workers")
        and isinstance(value, str)
        and re.fullmatch(r"(?:[1-9][0-9]?|100)%", value)
    ):
        return max(1, cpus * int(value[:-1]) // 100)
    return _number(
        key,
        value,
        cpus if key == "affinity" else 1024 if key.endswith("_workers") else 2**31 - 1,
    )


@cache
def defaults(target: str, *, host_cpus: int | None = None) -> dict[str, int]:
    """CLI defaults, projected onto the target host for an offline preview."""
    params = inspect.signature(
        cli.convert if target in ("jsonl", "parquet") else cli.load
    ).parameters
    settings = {
        name: params[name].default
        for name in (*COMMON, *(POSTGRES if target == "postgresql" else ()))
    }
    if host_cpus is not None and host_cpus != cli.CPUS:
        settings["parse_workers"] = max(1, host_cpus // 2)
    return settings


def _variants(experiment: dict[str, Any], cpus: int, cap: int) -> list[dict[str, int]]:
    fixed = experiment.get("settings", {})
    axes = experiment.get("matrix", {})
    if "parameter" in experiment or "values" in experiment:
        if (
            "matrix" in experiment
            or not isinstance(experiment.get("parameter"), str)
            or "values" not in experiment
        ):
            raise ValueError("Specify parameter and values together, or a matrix")
        axes = {experiment["parameter"]: experiment["values"]}
    _fields(fixed, PARAMETERS)
    _fields(axes, PARAMETERS)
    if fixed.keys() & axes.keys():
        raise ValueError("A setting cannot also be a sweep axis")
    base = {k: _value(k, v, cpus) for k, v in fixed.items()}
    ranges = []
    size = 1
    for key, values in axes.items():
        if not isinstance(values, list) or not values:
            raise ValueError(f"{key}: expected a nonempty list")
        choices = list(dict.fromkeys(_value(key, v, cpus) for v in values))
        size *= len(choices)
        if size > cap:
            raise ValueError("Matrix exceeds max_runs")
        ranges.append(choices)
    return [base | dict(zip(axes, values, strict=True)) for values in product(*ranges)]


def build(
    spec: dict[str, Any],
    cpus: int,
    dataset: dict[str, Any] | None = None,
    *,
    host_cpus: int | None = None,
) -> dict[str, Any]:
    """Expand each sweep once. A repetition is a shuffled block, not consecutive identical runs."""
    _number("cpus", cpus)
    _fields(
        spec,
        ("name", "seed", "repeats", "execution", "dataset", "experiments"),
        ("name", "dataset", "experiments"),
    )
    name = _name(spec["name"])
    seed = spec.get("seed", 42)
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    execution = {
        "cache": "auto",
        "deep": False,
        "max_runs": 200,
        "max_seconds": 86400,
        "timeout_seconds": 1800,
    }
    _fields(spec.get("execution", {}), tuple(execution))
    execution.update(spec.get("execution", {}))
    if (
        execution["cache"] not in ("auto", "cold", "natural")
        or type(execution["deep"]) is not bool
    ):
        raise ValueError("Expected auto/cold/natural cache and boolean deep")
    cap = _number("max_runs", execution["max_runs"], 10000)
    _number("timeout_seconds", execution["timeout_seconds"])
    _number("max_seconds", execution["max_seconds"])
    repeats = _number("repeats", spec.get("repeats", 3), cap)
    data = spec["dataset"]
    _fields(data, ("entity", "entities", "records"))
    if ("entity" in data) == ("entities" in data):
        raise ValueError("Expected exactly one of dataset.entity or dataset.entities")
    entities = _choices(
        "entities", data.get("entities", [data.get("entity")]), tuple(ENTITIES)
    )
    records = _number("records", data["records"]) if "records" in data else None
    sizes = {}
    if dataset is not None:
        for entity in entities:
            files = [f for f in dataset["files"] if f["entity"] == entity]
            if len(files) != 1 or (
                records is not None and files[0]["records"] != records
            ):
                raise ValueError(
                    f"Expected one {entity} file with {records or 'all available'} records"
                )
            sizes[entity] = files[0]["xml_bytes"]
    if not isinstance(spec["experiments"], list) or not spec["experiments"]:
        raise ValueError("Expected at least one experiment")
    cases: dict[str, dict[str, Any]] = {}
    warnings = set()
    for exp in spec["experiments"]:
        _fields(
            exp,
            (
                "name",
                "targets",
                "settings",
                "matrix",
                "parameter",
                "values",
                "mode",
                "reuse_xml",
                "remote",
                "repeats",
            ),
            ("name", "targets"),
        )
        label = _name(exp["name"])
        targets = _choices("targets", exp["targets"], TARGETS)
        mode = exp.get("mode", "standard")
        remote = exp.get("remote", False)
        reuse = exp.get("reuse_xml", False)
        if (
            mode not in ("standard", "diagnostic")
            or type(remote) is not bool
            or type(reuse) is not bool
        ):
            raise ValueError(f"{label}: invalid mode or boolean")
        if mode == "diagnostic" and len(entities) != 1:
            raise ValueError("Diagnostic runs require exactly one entity")
        count = _number("repeats", exp.get("repeats", repeats), cap)
        for values in _variants(exp, cpus, cap):
            if (remote or values.keys() & set(POSTGRES)) and targets != ["postgresql"]:
                raise ValueError(
                    "PostgreSQL options require only the postgresql target"
                )
            if "decompress_workers" in values and (mode != "diagnostic" or reuse):
                raise ValueError(
                    "Independent decompression requires diagnostic mode and fresh XML"
                )
            for target in targets:
                # Percentages use available CPUs; the current CLI uses host CPUs.
                base = defaults(target, host_cpus=host_cpus or cpus)
                settings = base | {k: v for k, v in values.items() if k not in LIMITS}
                limits = {k: v for k, v in values.items() if k in LIMITS}
                case = {
                    "limits": limits,
                    "mode": mode,
                    "remote": remote,
                    "reuse_xml": reuse,
                    "settings": settings,
                    "target": target,
                }
                key = json.dumps(case, sort_keys=True)
                if key in cases:
                    cases[key]["repeats"] = max(cases[key]["repeats"], count)
                    continue
                case.update(
                    baseline=not limits
                    and settings == base
                    and not reuse
                    and not remote
                    and mode == "standard",
                    name=label,
                    repeats=count,
                )
                cases[key] = case
                if len(cases) > cap:
                    raise ValueError("Study exceeds max_runs")
                for entity, size in sizes.items():
                    chunks = math.ceil(size / (settings["chunk_mb"] * 2**20))
                    if chunks < 2 * settings["parse_workers"]:
                        warnings.add(
                            f"{entity}: about {chunks} chunks at {settings['chunk_mb']} MiB for {settings['parse_workers']} workers; fewer than two chunks per worker"
                        )
    if sum(case["repeats"] for case in cases.values()) > cap:
        raise ValueError("Study exceeds max_runs")
    rng = random.Random(seed)
    runs = []
    for repeat in range(1, max(c["repeats"] for c in cases.values()) + 1):
        block = [c for c in cases.values() if c["repeats"] >= repeat]
        rng.shuffle(block)
        if repeat == 1:
            # Establish a reference for each target before comparing shuffled candidates.
            block.sort(key=lambda c: not c["baseline"])
        for case in block:
            runs.append({**case, "repeat": repeat, "id": f"{len(runs) + 1:06d}"})
    return {
        "entities": entities,
        "execution": execution,
        "name": name,
        "runs": runs,
        "seed": seed,
        "warnings": sorted(warnings),
    }
