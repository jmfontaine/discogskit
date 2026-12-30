"""Gzip qualification and warmed-input timings, with uploads outside repetition blocks."""

from __future__ import annotations

import hashlib
import random
import statistics
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

from .. import environment, plan, runner
from ..results import save
from . import qualification
from .inputs import inspect_input


def _configurations(
    spec: dict[str, Any], cpus: int, count: int, *, production_workers: int
) -> dict[str, dict[str, Any]]:
    keys = (
        "decoders",
        "rapidgzip_workers",
        "crc_diagnostic",
        "disqualified_references",
        "repeats",
        "seed",
        "execution",
    )
    plan._fields(spec, keys, keys)
    names = plan._choices("decoders", spec["decoders"], qualification.DECODERS)
    limits = spec["execution"]
    fields = ("max_runs", "max_seconds", "timeout_seconds", "max_gz_mib", "max_xml_mib")
    plan._fields(limits, fields, fields)
    for key in fields:
        plan._number(key, limits[key])
    plan._number("seed", spec["seed"])
    plan._number("repeats", spec["repeats"], 100)
    workers = spec["rapidgzip_workers"]
    if not isinstance(workers, list) or len(workers) > 16:
        raise ValueError("Expected a list of at most 16 rapidgzip worker counts")
    available = [
        n for n in workers if plan._number("rapidgzip_workers", n, 1024) <= cpus
    ]
    if len(set(workers)) != len(workers):
        raise ValueError("Expected unique rapidgzip worker counts")
    # The CLI may oversubscribe a constrained host. Measure that default
    # unchanged alongside the alternative based on the effective allowance.
    comparisons = (production_workers, max(1, cpus // 2))
    for n in comparisons:
        if n not in available:
            available.append(n)
    for key in ("crc_diagnostic", "disqualified_references"):
        if not isinstance(spec[key], bool):
            raise TypeError(f"Expected true or false for {key}")
    configs = {}
    for name in names:
        counts = {"rapidgzip": available, "pigz": [1, 0]}.get(name, [0])
        for n in counts:
            config = {"name": name, "workers": n, "crc": False}
            label = f"{name}-{n}" if n else name
            if name == "rapidgzip":
                label = f"rapidgzip-raw-{n}"
                configs[f"rapidgzip-guarded-{n}"] = config | {
                    "name": "rapidgzip-guarded"
                }
            configs[label] = config
            if (
                name == "rapidgzip"
                and spec["crc_diagnostic"]
                and n == production_workers
            ):
                configs[label + "-crc"] = {**config, "crc": True}
    if "rapidgzip" not in names:
        for n in dict.fromkeys(comparisons):
            configs[f"rapidgzip-guarded-{n}"] = {
                "name": "rapidgzip-guarded",
                "workers": n,
                "crc": False,
            }
    if max_runs(spec, configs, count) > limits["max_runs"]:
        raise ValueError("G1 exceeds max_runs")
    return configs


def max_runs(
    spec: dict[str, Any], configs: dict[str, dict[str, Any]], count: int
) -> int:
    """Worst case of G1 runs: each non-CRC config repeated, plus one diagnostic per config."""
    # Eligible and reference configs repeat equally often, so G0 results cannot raise this.
    repeated = sum(not config["crc"] for config in configs.values())
    return count * (spec["repeats"] * repeated + len(configs))


def _blocks(
    eligible: list[str],
    references: list[str],
    diagnostics: list[str],
    files: list[str],
    spec: dict[str, Any],
) -> list[dict[str, Any]]:
    rng = random.Random(spec["seed"])
    runs = []
    # References share the timed blocks so they see the same host conditions as the baseline.
    # Never interleave profiled runs with the timed blocks.
    for repeat in range(1, spec["repeats"] + 2):
        diagnostic = repeat > spec["repeats"]
        pairs = [
            (label, file)
            for label in (diagnostics if diagnostic else eligible + references)
            for file in files
        ]
        rng.shuffle(pairs)
        for label, file in pairs:
            mode = "reference" if label in references else "standard"
            runs.append(
                {
                    "id": f"{len(runs) + 1:06d}",
                    "decoder": label,
                    "file": file,
                    "mode": "diagnostic" if diagnostic else mode,
                    "repeat": 1 if diagnostic else repeat,
                }
            )
    return runs


def _selection(
    configs: dict[str, dict[str, Any]],
    failed: dict[str, dict[str, str]],
    disqualified_references: bool,
) -> tuple[list[str], list[str], list[str]]:
    """Return the eligible, timed reference and diagnostic labels."""
    eligible = [
        label for label in configs if not failed[label] and not configs[label]["crc"]
    ]
    # Accepting malformed input is the only allowed fault: every valid input decoded right.
    diagnostics = [
        label
        for label in configs
        if not failed[label]
        or (
            disqualified_references
            and set(failed[label].values()) == {"accepted-invalid"}
        )
    ]
    # The CRC control only explains checkpoint cost, so it is never timed as a reference.
    references = [
        label for label in diagnostics if failed[label] and not configs[label]["crc"]
    ]
    return eligible, references, diagnostics


def _warm(path: Path, info: dict[str, Any]) -> None:
    # Use one bounded read pass for both warming and checking provenance. No XML caching.
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != info["gz_sha256"]:
            raise ValueError(f"Compressed input changed: {path}")


def _cache(io: dict[str, Any] | None, compressed: int) -> str:
    # The counters include interpreter startup too. Allow 1 MiB or 1% of the input.
    if not io:
        return "unverified"
    if io["read_bytes"] > max(1 << 20, compressed / 100):
        return "contaminated"
    if compressed <= 1 << 20 or io["method"] not in (
        "wait4-rusage-blocks",
        "cgroup-v2-io-stat",
    ):
        return "unverified"
    return "warm"


def _mad(values: list[float]) -> float:
    middle = statistics.median(values)
    return statistics.median(abs(value - middle) for value in values)


def _summary(
    label: str, file: str, rows: list[dict[str, Any]], repeats: int
) -> dict[str, Any]:
    entry: dict[str, Any] = {"decoder": label, "file": file, "runs": len(rows)}
    if len(rows) != repeats or any(row["status"] != "ok" for row in rows):
        return entry | {"status": "incomplete"}
    entry["cache"] = (
        "unverified" if any(row["cache"] == "unverified" for row in rows) else "warm"
    )
    entry["status"] = "ok"
    for key in (
        "wall_seconds",
        "decode_seconds",
        "first_byte_seconds",
        "last_byte_seconds",
        "mib_per_second",
        "cpu_seconds",
        "average_cpu_cores",
        "peak_bytes",
    ):
        values = [row[key] for row in rows]
        entry[key] = statistics.median(values) if None not in values else None
    times = [row["decode_seconds"] for row in rows]
    entry.update(
        min_seconds=min(times), max_seconds=max(times), mad_seconds=_mad(times)
    )
    entry["peak_method"] = rows[0]["peak_method"]
    return entry


def _paired(
    rows: list[dict[str, Any]], baseline: list[dict[str, Any]], repeats: int
) -> dict[str, Any]:
    def times(group: list[dict[str, Any]]) -> dict[int, float]:
        return {r["repeat"]: r["decode_seconds"] for r in group if r["status"] == "ok"}

    actual, reference = times(rows), times(baseline)
    if len(actual) != repeats or actual.keys() != reference.keys():
        return {"comparison": "inconclusive"}
    ratios = [reference[i] / actual[i] for i in actual]
    saved = [1 - 1 / ratio for ratio in ratios]
    wins = sum(value > 0 for value in saved)
    median = statistics.median(saved)
    decision = "inconclusive"
    if repeats >= 3 and abs(median) >= 0.05 and abs(median) > _mad(saved):
        if median > 0 and wins > repeats / 2:
            decision = "faster"
        elif median < 0 and sum(value < 0 for value in saved) > repeats / 2:
            decision = "slower"
    return {
        "comparison": decision,
        "paired_speedup": statistics.median(ratios),
        "paired_wins": wins,
        "median_fraction_saved": median,
    }


def _timed(
    output: Path,
    paths: dict[str, Path],
    inputs: dict[Path, dict[str, Any]],
    spec: dict[str, Any],
    configs: dict[str, dict[str, Any]],
    failed: dict[str, dict[str, str]],
    baseline: str,
) -> bool:
    eligible, references, diagnostics = _selection(
        configs, failed, spec["disqualified_references"]
    )
    # References alone give nothing to compare against, so they do not run.
    runs = (
        _blocks(eligible, references, diagnostics, list(paths), spec)
        if eligible
        else []
    )
    for case in runs:
        case["disqualified_reference"] = bool(failed[case["decoder"]])
    save(
        output / "plan.json",
        {"baseline": baseline, "references": references, "runs": runs},
    )
    diagnostic_rows = []
    success = bool(eligible) and not any(
        "adapter-failure" in faults.values() or "missing-result" in faults.values()
        for faults in failed.values()
    )
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    previous_block = None
    for case in runs:
        # References and eligible configurations share a repetition. Upload
        # only after all their measurements, before warming the next input.
        block = (case["mode"] == "diagnostic", case["repeat"])
        if previous_block is not None and block != previous_block:
            runner._upload(output)
        previous_block = block
        label, file = case["decoder"], case["file"]
        path = paths[file]
        info = inputs[path]
        work = output / "runs" / case["id"]
        work.mkdir(parents=True)
        before = path.stat()
        _warm(path, info)
        diagnostic = case["mode"] == "diagnostic"
        result = qualification.measure(
            work,
            configs[label],
            path,
            info["xml_bytes"],
            spec["execution"]["timeout_seconds"],
            diagnostic=diagnostic,
            verify=False,
        )
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_ctime_ns) != (
            after.st_dev,
            after.st_ino,
            after.st_ctime_ns,
        ):
            raise ValueError(f"Input changed during decoding: {file}")
        result["cache"] = _cache(result["disk_io"], info["gz_bytes"])
        if result["status"] == "ok" and result["xml_bytes"] != info["xml_bytes"]:
            result["status"] = "wrong-size"
        if result["status"] == "ok" and result["cache"] == "contaminated":
            result["status"] = "cache-contaminated"
        if result["status"] == "ok":
            result["mib_per_second"] = (
                info["xml_bytes"] / 2**20 / result["decode_seconds"]
            )
            result["cpu_seconds"] = (
                result["cpu_system_seconds"] + result["cpu_user_seconds"]
            )
        if diagnostic:
            result["peak_threads"] = max(
                (
                    sum(p["threads"] for p in sample["processes"])
                    for sample in result["diagnostics"]["samples"]
                    if sample["processes"]
                ),
                default=None,
            )
        save(work / "result.json", case | result)
        if result["status"] != "ok":
            success = False
        result.pop("diagnostics")
        if diagnostic:
            diagnostic_rows.append(
                case
                | {
                    key: result.get(key)
                    for key in (
                        "status",
                        "cache",
                        "decode_seconds",
                        "mib_per_second",
                        "peak_threads",
                        "peak_bytes",
                        "average_cpu_cores",
                    )
                }
            )
        else:
            groups[label, file].append(case | result)
        print(
            f"G1 {case['id']}/{len(runs)} {label} {file}: {result['status']} {result['wall_seconds']:.3f}s",
            flush=True,
        )
    rows, reference_rows = [], []
    for file in paths:
        # A disqualified baseline has only reference timings, which compare with nothing.
        guarded = groups[baseline, file] if baseline in eligible else []
        for label in eligible + references:
            group = groups[label, file]
            row = _summary(label, file, group, spec["repeats"])
            if label != baseline:
                row.update(_paired(group, guarded, spec["repeats"]))
            if label in references:
                reference_rows.append(row | {"eligible": False})
            else:
                rows.append(row)
    save(
        output / "summary.json",
        {
            "baseline": baseline,
            "completed": success,
            "diagnostics": diagnostic_rows,
            "disqualified": {
                label: issues for label, issues in failed.items() if issues
            },
            "medians": rows,
            "references": reference_rows,
        },
    )
    return success


def screen_decoders(
    experiment: Path, files: list[Path], output: Path, *, qualify_only: bool
) -> bool:
    """Gate configurations and production on the same inputs, then time what may be timed."""
    start = time.monotonic()
    spec = plan.load(experiment)
    paths = {p.name: p.absolute() for p in files}
    if not 1 <= len(files) <= 4 or len(paths) != len(files):
        raise ValueError("Expected 1 to 4 input files with distinct names")
    output = output.resolve()
    machine = environment.discover(output)
    workers = plan.defaults("parquet")["parse_workers"]
    configs = _configurations(
        spec, machine["cpus"], len(paths), production_workers=workers
    )
    limits = spec["execution"]
    with runner.checkout_lock():
        output.mkdir(parents=True)
        with runner._deadline(output, limits["max_seconds"], start, False):
            tools = qualification.inventory(
                list(dict.fromkeys([*spec["decoders"], "rapidgzip"]))
            )
            for config in configs.values():
                config["executable"] = tools[
                    config["name"].removesuffix("-guarded")
                ].get("executable")
            save(
                output / "screen.json",
                {
                    "configs": configs,
                    "environment": machine,
                    "revision": runner._revision(),
                    "spec": spec,
                    "tools": tools,
                    "qualify_only": qualify_only,
                },
            )
            inputs = {}
            for path in paths.values():
                info = inspect_input(
                    path,
                    max_gz_bytes=limits["max_gz_mib"] << 20,
                    max_xml_bytes=limits["max_xml_mib"] << 20,
                )
                if info["kind"] == "unverified":
                    raise ValueError(
                        f"Need a manifest or publisher checksum for {path.name}"
                    )
                inputs[path] = info
            save(
                output / "inputs.json",
                {path.name: info for path, info in inputs.items()},
            )
            print(f"G0: checking {len(configs)} configurations", flush=True)
            failed, production_passed = qualification.qualify(
                output,
                configs,
                inputs,
                limits["timeout_seconds"],
                production_workers=workers,
            )
            runner._upload(output)
            labels = [label for label in configs if not failed[label]]
            print(
                f"G0: {len(labels)}/{len(configs)} qualified: {', '.join(labels)}",
                flush=True,
            )
            if not production_passed:
                print(
                    "G0: production decoding failed; no G1 timings will run",
                    flush=True,
                )
                return False
            if qualify_only:
                return len(labels) == len(configs)
            baseline = f"rapidgzip-guarded-{workers}"
            return _timed(output, paths, inputs, spec, configs, failed, baseline)
