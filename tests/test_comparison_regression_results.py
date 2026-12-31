"""Protect the release regression headline against bad plans, bad data and bad arithmetic."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from benchmarks.ci import BenchmarkError
from benchmarks.harness.comparison import adapters, regression, regression_results

_STABLE = "discogskit-stable"
_MAIN = "discogskit-main"
_PREVIOUS = "discogskit-previous"


def _rows(walls: dict[str, list[float]] | None = None) -> list[dict[str, Any]]:
    """A valid execution; ``walls`` holds the three measured times of each tool in block order."""
    walls = {
        _STABLE: [10.0, 20.0, 40.0],
        _MAIN: [5.0, 18.0, 30.0],
        _PREVIOUS: [100.0, 100.0, 100.0],
    } | (walls or {})
    return [
        slot
        | {
            "status": "completed",
            "verified": True,
            # A warmup time that would visibly distort any statistic that counted it.
            "wall_seconds": 1000.0
            if slot["warmup"]
            else walls[slot["tool"]][slot["block"] - 1],
            "peak_workspace_bytes": 0,
            "database_bytes": 1 << 20,
            "postgres_peak_rss_bytes": 1 << 21,
            "peak_bytes": 1 << 22,
            "peak_method": "tree-rss-sampled",
            "cache": "staged",
        }
        for slot in regression_results.schedule()
    ]


def test_every_tool_warms_up_first_and_holds_each_position_once() -> None:
    plan = regression_results.schedule()
    tools = {_STABLE, _MAIN, _PREVIOUS}
    assert len({slot["id"] for slot in plan}) == len(plan) == 12
    assert all(len(slot["id"]) == 6 and slot["id"].isdigit() for slot in plan)
    assert [slot["warmup"] for slot in plan] == [True] * 3 + [False] * 9
    assert {slot["tool"] for slot in plan[:3]} == tools
    assert [slot["block"] for slot in plan] == [0] * 3 + [1] * 3 + [2] * 3 + [3] * 3
    blocks = [[slot["tool"] for slot in plan[start : start + 3]] for start in (3, 6, 9)]
    assert all(set(block) == tools for block in blocks)
    assert all(set(position) == tools for position in zip(*blocks, strict=True))


def test_time_saved_is_the_median_of_block_pairs_without_warmups() -> None:
    summary = regression_results.summarize(_rows())

    assert summary["status"] == "completed"
    comparison = summary["comparison"]
    assert comparison["paired_time_saved"] == pytest.approx([0.5, 0.1, 0.25])
    # The ratio of the medians would be 0.1.
    assert comparison["time_saved"] == pytest.approx(
        {"median": 0.25, "min": 0.1, "max": 0.5, "mad": 0.15}
    )
    assert comparison["interpretation"] == "faster"
    assert summary["tools"][_STABLE]["wall_seconds"] == pytest.approx(
        {"median": 20.0, "min": 10.0, "max": 40.0, "mad": 10.0}
    )
    json.dumps(summary, allow_nan=False)


def test_the_reference_release_never_takes_part_in_the_comparison() -> None:
    summary = regression_results.summarize(_rows())

    assert set(summary["tools"]) == {_STABLE, _MAIN}
    assert summary["reference"][_PREVIOUS]["wall_seconds"]["median"] == 100.0
    assert _PREVIOUS not in json.dumps(summary["comparison"])


@pytest.mark.parametrize(
    ("main", "interpretation"),
    [
        ([12.0, 12.0, 12.0], "slower"),
        ([9.7, 9.7, 9.7], "no-clear-difference"),
        ([5.0, 5.0, 10.5], "no-clear-difference"),
    ],
    ids=["regression", "below-noise-floor", "one-block-disagrees"],
)
def test_interpretation_is_conservative(main: list[float], interpretation: str) -> None:
    rows = _rows({_STABLE: [10.0, 10.0, 10.0], _MAIN: main})

    summary = regression_results.summarize(rows)

    assert summary["comparison"]["interpretation"] == interpretation


def _set(index: int, **values: Any) -> Callable[[list[dict[str, Any]]], None]:
    return lambda rows: rows[index].update(values)


def _swap(rows: list[dict[str, Any]]) -> None:
    rows[3], rows[4] = rows[4], rows[3]


@pytest.mark.parametrize(
    "contaminate",
    [
        _swap,
        lambda rows: rows.pop(),
        lambda rows: rows.pop(0),
        lambda rows: rows.append(dict(rows[-1])),
        lambda rows: rows.clear(),
        _set(3, tool=_MAIN),
        _set(3, block=True),
        _set(3, warmup=True),
        _set(4, status="failed"),
        _set(4, verified=False),
        _set(4, verified="yes"),
        _set(0, status="failed"),
        _set(2, verified=False),
        _set(5, wall_seconds=float("nan")),
        _set(5, wall_seconds=0.0),
        _set(5, database_bytes=None),
        _set(5, peak_workspace_bytes=-1),
        lambda rows: rows[5].pop("peak_bytes"),
        lambda rows: rows[5].pop("peak_method"),
        lambda rows: rows[5].pop("cache"),
        _set(0, cache="unverified"),
        _set(6, cache="cold"),
    ],
    ids=[
        "order",
        "last-missing",
        "warmup-missing",
        "duplicate",
        "empty",
        "wrong-tool",
        "boolean-block",
        "measured-as-warmup",
        "failed",
        "unverified",
        "truthy-verified",
        "failed-warmup",
        "unverified-warmup",
        "nan-time",
        "zero-time",
        "no-database-size",
        "negative-workspace",
        "no-client-memory",
        "no-peak-method",
        "no-cache",
        "unverified-cache",
        "mixed-cache",
    ],
)
def test_any_contaminated_execution_has_no_speedup(
    contaminate: Callable[[list[dict[str, Any]]], object],
) -> None:
    rows = _rows()
    contaminate(rows)

    summary = regression_results.summarize(rows)

    assert summary["status"] == "inconclusive"
    assert summary["reasons"]
    assert summary["comparison"] is None
    assert "time saved " not in regression_results.markdown(summary).split("\n## ")[0]
    json.dumps(summary, allow_nan=False)


def test_a_tool_with_a_failed_measurement_has_no_statistics() -> None:
    rows = _rows()
    failed = next(row for row in rows if row["tool"] == _MAIN and row["block"] == 2)
    failed["status"] = "failed"

    summary = regression_results.summarize(rows)

    assert summary["tools"][_MAIN]["runs"] == 2
    assert summary["tools"][_MAIN]["wall_seconds"] is None
    assert summary["tools"][_STABLE]["wall_seconds"]["median"] == 20.0


def test_unmeasurable_memory_is_blank_without_blocking_the_comparison() -> None:
    rows = _rows()
    rows[3]["postgres_peak_rss_bytes"] = None

    summary = regression_results.summarize(rows)

    assert summary["status"] == "completed"
    assert summary["tools"][rows[3]["tool"]]["postgres_peak_rss_bytes"] is None
    assert summary["tools"][rows[3]["tool"]]["peak_bytes"]["median"] == 1 << 22
    assert regression_results.markdown(summary)


def test_peaks_from_mixed_methods_are_not_pooled() -> None:
    rows = _rows()
    rows[3]["peak_method"] = "tree-pss-sampled"

    summary = regression_results.summarize(rows)

    assert summary["status"] == "completed"
    assert summary["tools"][_STABLE]["peak_method"] == "mixed"
    assert summary["tools"][_STABLE]["peak_bytes"] is None
    assert summary["tools"][_MAIN]["peak_bytes"]["median"] == 1 << 22


@pytest.mark.parametrize("primary", [True, False])
def test_server_log_never_reaches_either_abort_report(
    tmp_path: Path, primary: bool
) -> None:
    log = "Private PostgreSQL server failed: STATEMENT: SELECT 'private contents'"
    error: BenchmarkError
    if primary:
        error = BenchmarkError(log)
    else:
        error = adapters.CaseError(
            "load failed", measurements={}, stage="load", status="execution-error"
        )
        error.add_note(f"PostgreSQL cleanup failed: {log}")

    assert not regression._report(tmp_path, _rows(), abort=error)
    for path in (tmp_path / "summary.json", tmp_path / "summary.md"):
        text = path.read_text()
        assert "private contents" not in text
        assert ("infrastructure-error" if primary else "load failed") in text
    assert json.loads((tmp_path / "summary.json").read_text())["comparison"] is None


def test_nothing_from_the_rows_leaks_into_the_reports() -> None:
    rows = _rows()
    rows[0].update(dsn="postgresql://user:hunter2@host/db", cache="/Users/someone")
    rows[1].update(id="/private/path", status="password=hunter2")
    rows[3].update(peak_method="/Users/someone/sampler")

    summary = regression_results.summarize(rows)

    published = json.dumps(summary) + regression_results.markdown(summary)
    assert not any(
        text in published for text in ("hunter2", "/Users/", "/private/path")
    )
