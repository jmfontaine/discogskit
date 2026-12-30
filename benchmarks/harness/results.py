"""Build reports only from completed observations, never from transient console output."""

from __future__ import annotations

import hashlib
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from . import environment
from .dataset import dataset_id, parse_manifest


def read(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


def run_fingerprint(
    case: dict[str, Any], schedule: dict[str, Any], campaign: dict[str, Any]
) -> str:
    """Bind each result to one study, machine and resolved run, not the portable comparison group."""
    inputs = [
        campaign["study_id"],
        campaign["environment_sha256"],
        campaign["revision"],
        case,
        schedule["entities"],
        schedule["execution"],
    ]
    return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()


def read_result(
    path: Path, campaign: dict[str, Any], schedule: dict[str, Any], case: dict[str, Any]
) -> dict[str, Any]:
    result = read(path)
    if result.get("dataset_id") != campaign["dataset_id"]:
        raise ValueError(f"{path} was measured on another dataset; start a new study")
    if result.get("id") != case["id"]:
        raise ValueError(f"{path} has the wrong run ID; expected {case['id']}")
    if result.get("study_id") != campaign["study_id"]:
        raise ValueError(f"{path} belongs to another study")
    if result.get("run_sha256") != run_fingerprint(case, schedule, campaign):
        raise ValueError(
            f"{path} was measured with another configuration, executable or study environment"
        )
    return result


def observations(
    output: Path, campaign: dict[str, Any], schedule: dict[str, Any]
) -> dict[str, dict[str, Any]]:
    """Validate the entire set before resuming or ranking it. Keep large samples on disk."""
    cases = {case["id"]: case for case in schedule["runs"]}
    completed = {}
    for path in (output / "runs").glob("*/result.json"):
        run_id = path.parent.name
        if run_id not in cases:
            raise ValueError(f"Unexpected run in {path}")
        result = read_result(path, campaign, schedule, cases[run_id])
        result.pop("diagnostics", None)
        result.pop("timings", None)
        completed[run_id] = result
    return completed


def save(path: Path, value: dict[str, Any]) -> None:
    partial = path.with_suffix(".tmp")
    partial.write_text(
        json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    )
    partial.replace(path)


def _summary(
    case: dict[str, Any], results: list[dict[str, Any]], records: int, size: int
) -> dict[str, Any]:
    statuses = Counter(r["status"] for r in results)
    statuses["missing"] = case["repeats"] - len(results)
    ok = [r for r in results if r["status"] == "ok"]
    row = {**case, "outcomes": dict(+statuses), "complete": len(ok) == case["repeats"]}
    if ok:
        times = [r["wall_seconds"] for r in ok]
        median = statistics.median(times)
        row.update(
            seconds=median,
            fastest=min(times),
            slowest=max(times),
            records_per_second=records / median,
            xml_mib_per_second=size / 2**20 / median,
            cache=ok[0]["cache"],
            output_bytes=statistics.median(r["output_bytes"] for r in ok),
        )
        peaks = [r["peak_bytes"] for r in ok if r.get("peak_bytes") is not None]
        if len(peaks) == len(ok) and len({r["peak_method"] for r in ok}) == 1:
            row.update(peak_bytes=max(peaks), peak_method=ok[0]["peak_method"])
    return row


def _ranking(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # Never let an instrumented, failed, resource-limited or cached-XML run win against fresh defaults.
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if (
            row["complete"]
            and row["mode"] == "standard"
            and not (row["limits"] or row["reuse_xml"] or row["remote"])
        ):
            groups[row["target"]].append(row)
    ranking = []
    for target, candidates in sorted(groups.items()):
        best = min(candidates, key=lambda r: r["seconds"])
        baseline = next((r for r in candidates if r["baseline"]), None)
        near = [
            r
            for r in candidates
            if r["seconds"] * 0.9 <= best["seconds"] and "peak_bytes" in r
        ]
        lean = (
            min(near, key=lambda r: (r["peak_bytes"], r["seconds"]))
            if near and len({r["peak_method"] for r in near}) == 1
            else None
        )
        ranking.append(
            {
                "target": target,
                "fastest": best["settings"],
                "defaults_fraction": best["seconds"] / baseline["seconds"]
                if baseline
                else None,
                "lowest_memory_within_90pct": lean["settings"] if lean else None,
            }
        )
    return ranking


def _settings(values: dict[str, Any] | None) -> str:
    if not values:
        return "-"
    return ", ".join(f"{key}={value}" for key, value in sorted(values.items()))


def _markdown(summary: dict[str, Any]) -> str:
    lines = [
        f"## {summary['name']} ({summary['cpus']} CPUs, {summary['dump_date']})",
        "",
        f"Dataset `{summary['dataset_id']}`",
        "",
        "| Target | Fastest settings | Default throughput vs fastest | Least memory at ≥90% throughput |",
        "|---|---|---:|---|",
    ]
    for item in summary["ranking"]:
        fraction = item["defaults_fraction"]
        ratio = f"{fraction:.1%}" if fraction is not None else "-"
        lines.append(
            f"| {item['target']} | {_settings(item['fastest'])} | {ratio} | {_settings(item['lowest_memory_within_90pct'])} |"
        )
    lines += [
        "",
        "Only complete, uninstrumented local runs with fresh XML and no imposed limits enter the ranking.",
        "",
        "| Target | Experiment | Settings and limits | Outcomes | Median seconds (min–max) | Records/s | XML MiB/s | Peak MiB (method) |",
        "|---|---|---|---|---:|---:|---:|---|",
    ]
    for row in summary["configurations"]:
        times = rate = xml = peak = "-"
        if "seconds" in row:
            times = f"{row['seconds']:.3f} ({row['fastest']:.3f}–{row['slowest']:.3f})"
            rate = f"{row['records_per_second']:.0f}"
            xml = f"{row['xml_mib_per_second']:.2f}"
        if "peak_bytes" in row:
            peak = f"{row['peak_bytes'] / 2**20:.1f} ({row['peak_method']})"
        labels = [row["name"], row["mode"], row.get("cache", "-")]
        if row["remote"]:
            labels.append("remote")
        if row["reuse_xml"]:
            labels.append("reused XML")
        lines.append(
            f"| {row['target']} | {', '.join(labels)} | {_settings(row['settings'] | row['limits'])} | {_settings(row['outcomes'])} | {times} | {rate} | {xml} | {peak} |"
        )
    lines.extend(f"\nWarning: {warning}" for warning in summary["warnings"])
    return "\n".join(lines) + "\n"


def summarize(output: Path) -> str:
    schedule = read(output / "plan.json")
    dataset = parse_manifest((output / "dataset.json").read_bytes())
    campaign = read(output / "campaign.json")
    if dataset_id(dataset) != campaign["dataset_id"]:
        raise ValueError(f"{output}/dataset.json does not match the campaign dataset")
    env = read(output / "environment.json")
    if (
        env["study_id"] != campaign["study_id"]
        or environment.fingerprint(env) != campaign["environment_sha256"]
    ):
        raise ValueError(f"{output}/environment.json does not match the study")
    files = [f for f in dataset["files"] if f["entity"] in schedule["entities"]]
    records = sum(f["records"] for f in files)
    size = sum(f["xml_bytes"] for f in files)
    completed = observations(output, campaign, schedule)
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for case in schedule["runs"]:
        config = {k: v for k, v in case.items() if k not in ("id", "repeat")}
        group = groups[json.dumps(config, sort_keys=True)]
        if case["id"] in completed:
            group.append(completed[case["id"]])
    rows = [
        _summary(json.loads(key), groups[key], records, size) for key in sorted(groups)
    ]
    summary = {
        "name": schedule["name"],
        "study_id": campaign["study_id"],
        "cpus": env["cpus"],
        "dataset_id": campaign["dataset_id"],
        "dump_date": dataset["dump_date"],
        "warnings": schedule["warnings"],
        "configurations": rows,
        "ranking": _ranking(rows),
        "hardware": {
            k: env[k]
            for k in ("os", "cpu_model", "machine", "cpus_physical", "memory_bytes")
        },
        "commit": campaign["revision"]["commit"],
        "source_sha256": campaign["revision"]["source_sha256"],
        "inputs": {f["entity"]: f["xml_sha256"] for f in files},
    }
    save(output / "summary.json", summary)
    report = _markdown(summary)
    (output / "summary.md").write_text(report)
    return report


def report(root: Path) -> str:
    studies = [
        p.parent
        for p in sorted(root.rglob("campaign.json"))
        if (p.parent / "plan.json").exists()
    ]
    if not studies:
        raise ValueError(f"No studies under {root}")
    sections = []
    comparisons: dict[str, list[str]] = defaultdict(list)
    for directory in studies:
        label = str(directory.relative_to(root))
        sections.append(f"# {label}\n\n{summarize(directory)}")
        summary = read(directory / "summary.json")
        hw = summary["hardware"]
        for ranking in summary["ranking"]:
            winner = next(
                row
                for row in summary["configurations"]
                if row["target"] == ranking["target"]
                and row["settings"] == ranking["fastest"]
                and row["mode"] == "standard"
                and not (row["limits"] or row["reuse_xml"] or row["remote"])
            )
            group = f"{summary['name']} · {summary['commit']} · source={summary['source_sha256']} · {winner['cache']} cache · dataset={summary['dataset_id']} · {_settings(summary['inputs'])}"
            comparisons[group].append(
                f"| {label} | {hw['os']} / {hw['cpu_model']} | {hw['cpus_physical'] or '-'} / {summary['cpus']} | {hw['memory_bytes'] / 2**30:.1f} | {winner['target']} | {winner['records_per_second']:.0f} | {_settings(winner['settings'])} |"
            )
    if len(studies) > 1:
        header = "| Study | OS / CPU | Cores / available CPUs | GiB | Target | Best records/s | Settings |\n|---|---|---:|---:|---|---:|---|"
        for group, lines in sorted(comparisons.items()):
            sections.append(f"## {group}\n\n{header}\n" + "\n".join(lines))
    return "\n".join(sections)
