"""Plan and summarize the release regression: the released discogskit against the next one.

Callers execute ``schedule()`` in order and hand back one row per planned run. A headline comparison
needs every planned run, in that order, completed and verified; anything else is inconclusive.
Summaries carry only planned names and numbers, never strings taken from the rows.
"""

from __future__ import annotations

import math
import re
import statistics
from typing import Any

_BASELINE = "discogskit-stable"
_CANDIDATE = "discogskit-main"
_REFERENCE = "discogskit-previous"
_TOOLS = (_BASELINE, _CANDIDATE, _REFERENCE)
_BLOCKS = (1, 2, 3)
_CACHES = ("cold", "natural", "staged", "warm")
# A method name is published, so nothing that could hold a path or a credential passes.
_METHOD = re.compile(r"[a-z0-9-]{1,64}")
_METRICS = (
    "wall_seconds",
    "peak_bytes",
    "postgres_peak_rss_bytes",
    "database_bytes",
    "peak_workspace_bytes",
)
# Smaller median differences are treated as noise, as in the gzip screen.
_NOISE_FLOOR = 0.05
_REFERENCE_NOTE = f"{_REFERENCE} is a historical reference, not a speedup baseline. See qualification.json for data differences."
_NOISE_NOTE = (
    "Time saved is (baseline - candidate) / baseline, paired by block. A difference is called only "
    f"when all {len(_BLOCKS)} blocks agree in direction and the median is at least {_NOISE_FLOOR:.0%} "
    "and larger than its MAD. These are descriptive figures, not a test of statistical significance."
)
_STAGED_NOTE = (
    "Cache state staged: before each launch a fresh private copy of the compressed input was read for "
    "its SHA-256, with no reusable XML and the OS page cache left as it was. Not every read is "
    "claimed to come from memory."
)
_METHOD_NOTE = "Client peak memory was measured by different methods, so do not compare it between tools."


def schedule() -> list[dict[str, Any]]:
    """One warmup per tool, then rotations that put each tool once in each position."""
    order = [(tool, 0) for tool in _TOOLS]
    for block in _BLOCKS:
        shift = block - 1
        order += [(tool, block) for tool in _TOOLS[shift:] + _TOOLS[:shift]]
    return [
        {"id": f"{number:06d}", "tool": tool, "warmup": block == 0, "block": block}
        for number, (tool, block) in enumerate(order, 1)
    ]


def _is_size(value: Any, minimum: int = 0) -> bool:
    return type(value) is int and value >= minimum


def _problem(row: dict[str, Any], slot: dict[str, Any]) -> str | None:
    # Types are checked too: True == 1 would let a boolean pass as a block number.
    if any(
        type(row.get(key)) is not type(slot[key]) or row[key] != slot[key]
        for key in ("tool", "warmup", "block")
    ):
        return "does not match the planned run"
    if row.get("status") != "completed":
        return "did not complete"
    if row.get("verified") is not True:
        return "was not verified"
    wall = row.get("wall_seconds")
    if (
        not isinstance(wall, (float, int))
        or isinstance(wall, bool)
        or not math.isfinite(wall)
        or wall <= 0
    ):
        return "has no valid wall_seconds"
    if not _is_size(row.get("peak_workspace_bytes")):
        return "has no valid peak_workspace_bytes"
    if not _is_size(row.get("database_bytes"), 1):
        return "has no valid database_bytes"
    for key in ("peak_bytes", "postgres_peak_rss_bytes"):
        # None means the platform could not measure it; a missing key means a broken row.
        if key not in row or not (row[key] is None or _is_size(row[key])):
            return f"has no valid {key}"
    method = row.get("peak_method")
    if "peak_method" not in row or not (
        method is None or (isinstance(method, str) and _METHOD.fullmatch(method))
    ):
        return "has no valid peak_method"
    if row.get("cache") not in _CACHES:
        return "has a missing or unverified cache state"
    return None


def _spread(values: list[float]) -> dict[str, float]:
    middle = statistics.median(values)
    return {
        "median": middle,
        "min": min(values),
        "max": max(values),
        "mad": statistics.median(abs(value - middle) for value in values),
    }


def _stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Describe a tool only when all its measured runs are usable."""
    methods = {row["peak_method"] for row in rows}
    method = next(iter(methods)) if len(methods) == 1 else None
    entry: dict[str, Any] = {
        "runs": len(rows),
        "peak_method": "mixed" if len(methods) > 1 else method,
    }
    for key in _METRICS:
        values = [row[key] for row in rows if row[key] is not None]
        # Peaks taken by different or unnamed methods are not one sample.
        if key == "peak_bytes" and method is None:
            values = []
        entry[key] = _spread(values) if len(values) == len(_BLOCKS) else None
    return entry


def _comparison(measured: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    saved = [
        (baseline["wall_seconds"] - candidate["wall_seconds"])
        / baseline["wall_seconds"]
        for baseline, candidate in zip(
            measured[_BASELINE], measured[_CANDIDATE], strict=True
        )
    ]
    spread = _spread(saved)
    middle = spread["median"]
    interpretation = "no-clear-difference"
    if (
        abs(middle) >= _NOISE_FLOOR
        and abs(middle) > spread["mad"]
        and all(value * middle > 0 for value in saved)
    ):
        interpretation = "faster" if middle > 0 else "slower"
    return {
        "baseline": _BASELINE,
        "candidate": _CANDIDATE,
        "paired_time_saved": saved,
        "time_saved": spread,
        "interpretation": interpretation,
    }


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize the rows of one executed ``schedule()``; compare only if nothing is wrong."""
    plan = schedule()
    reasons: list[str] = []
    ids = [row.get("id") if isinstance(row, dict) else None for row in rows]
    if ids != [slot["id"] for slot in plan]:
        reasons.append("run ids or execution order differ from the planned schedule")
    measured: dict[str, list[dict[str, Any]]] = {tool: [] for tool in _TOOLS}
    for slot in plan:
        label = f"run {slot['id']} ({slot['tool']})"
        matches = [row for row, key in zip(rows, ids, strict=True) if key == slot["id"]]
        if len(matches) != 1:
            reasons.append(f"{label} is {'duplicated' if matches else 'missing'}")
        elif problem := _problem(matches[0], slot):
            reasons.append(f"{label} {problem}")
        elif not slot["warmup"]:
            measured[slot["tool"]].append(matches[0])
    caches = {row["cache"] for group in measured.values() for row in group}
    if len(caches) > 1:
        reasons.append("measured runs have different cache states")
    cache = next(iter(caches)) if len(caches) == 1 else None
    stats = {tool: _stats(measured[tool]) for tool in _TOOLS}
    notes = [_REFERENCE_NOTE, _NOISE_NOTE]
    if cache == "staged":
        notes.append(_STAGED_NOTE)
    methods = {entry["peak_method"] for entry in stats.values()} - {None}
    if len(methods) > 1 or "mixed" in methods:
        notes.append(_METHOD_NOTE)
    return {
        "status": "inconclusive" if reasons else "completed",
        "reasons": reasons,
        "cache": cache,
        "tools": {tool: stats[tool] for tool in (_BASELINE, _CANDIDATE)},
        "reference": {_REFERENCE: stats[_REFERENCE]},
        "comparison": None if reasons else _comparison(measured),
        "notes": notes,
    }


def _table(tools: dict[str, dict[str, Any]]) -> list[str]:
    lines = [
        (
            "| Tool | Runs | Median s | Min to max s | MAD s | Client peak MiB "
            "| PostgreSQL peak RSS MiB | Database MiB | Workspace peak MiB | Client peak method |"
        ),
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for tool, entry in tools.items():
        wall = entry["wall_seconds"]
        cells = [tool, str(entry["runs"])]
        if wall:
            cells += [
                f"{wall['median']:.3f}",
                f"{wall['min']:.3f} to {wall['max']:.3f}",
                f"{wall['mad']:.3f}",
            ]
        else:
            cells += ["-"] * 3
        cells += [
            f"{entry[key]['median'] / 2**20:.1f}" if entry[key] else "-"
            for key in _METRICS[1:]
        ]
        cells.append(entry["peak_method"] or "-")
        lines.append("| " + " | ".join(cells) + " |")
    return lines


def markdown(summary: dict[str, Any]) -> str:
    lines = [
        "# discogskit release regression: standard PostgreSQL releases",
        "",
        f"Status: **{summary['status']}**. Cache state: {summary['cache'] or 'not established'}.",
        "",
    ]
    comparison = summary["comparison"]
    if comparison:
        saved = comparison["time_saved"]
        lines.append(
            f"{comparison['candidate']} against {comparison['baseline']}: median paired time saved "
            f"{saved['median']:+.1%} (range {saved['min']:+.1%} to {saved['max']:+.1%}, "
            f"MAD {saved['mad']:.1%}): **{comparison['interpretation']}**. "
            "Positive means the candidate took less time."
        )
    else:
        lines += ["No speedup is reported:", ""]
        lines += [f"- {reason}" for reason in summary["reasons"]]
    lines += ["", "## Compared releases", "", *_table(summary["tools"])]
    lines += ["", "## Reference only", "", *_table(summary["reference"])]
    lines += [
        "",
        "Memory and size columns are medians of the measured runs; warmups are excluded.",
        "",
        *[f"- {note}" for note in summary["notes"]],
    ]
    return "\n".join(lines) + "\n"
