"""Protect the comparison matrix and its evidence when planning, failing or stopping early."""

from __future__ import annotations

import gzip
import json
import subprocess
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from benchmarks.ci import BenchmarkError
from benchmarks.harness import results
from benchmarks.harness.comparison import (
    adapters,
    fixtures,
    postgres,
    prepare,
    runner,
    sources,
)

_EXPERIMENT = (
    Path(__file__).parents[1] / "benchmarks/experiments/comparison-postgresql.yaml"
)


def _experiment(path: Path, **limits: int) -> Path:
    execution = {
        "max_cluster_mib": 64,
        "max_gz_mib": 1,
        "max_runs": 10,
        "max_seconds": 1000,
        "max_workspace_mib": 64,
        "max_xml_mib": 1,
        "timeout_seconds": 60,
    } | limits
    path.write_text(
        json.dumps(
            {
                "execution": execution,
                "profiles": ["standard", "unlogged"],
                "tools": ["discogskit-stable", "discogskit-main", "xml2db-python"],
                "workloads": ["artists", "labels"],
            }
        )
    )
    return path


@pytest.fixture
def tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "tools"
    directory.mkdir()
    (directory / prepare.MARKER).touch()
    pin = {"commit": "0" * 40, "ref": "main"}
    pins = {
        "runtime": {},
        "sources": {
            name: pin
            for name in (
                "discogskit-main",
                "discogskit-previous",
                "discogskit-stable",
                "xml2db",
            )
        },
        "tools": list(sources.TOOLS),
    }
    results.save(directory / "pins.json", pins)
    results.save(directory / "tools.json", {"entries": {}})
    monkeypatch.setattr(prepare, "verify", lambda _: ({}, pins))
    return directory.resolve()


class _Adapter:
    def plan(self, workload: str, profile: str, dsn: str) -> adapters.Plan:
        if profile == "unlogged":
            raise adapters.Unsupported("No unlogged tables")
        stage = adapters.Stage(command=(), database=True, name="load", readonly=())
        return adapters.Plan(
            inputs=(),
            profile=profile,
            stages=(stage,),
            tool="fake",
            workload=workload,
        )

    def verify(self, plan: adapters.Plan, db: postgres.Database) -> None:
        raise AssertionError("run_case is replaced")


Behavior = Callable[[Any], None]


def _replace_execution(
    monkeypatch: pytest.MonkeyPatch, behaviors: list[Behavior]
) -> list[int]:
    """Replace everything that starts a process. Return the timeout given to each run."""
    server = SimpleNamespace(
        cleanup_errors=[], inventory={"settings": {"server_version": "18.0"}}
    )
    timeouts: list[int] = []

    @contextmanager
    def cluster(*_: object, **__: object) -> Generator[Any, None, None]:
        yield server

    def run_case(
        adapter: object,
        server: Any,
        output: Path,
        *,
        observations: dict[str, Any],
        timeout: int,
        **_: object,
    ) -> dict[str, Any]:
        output.mkdir()
        timeouts.append(timeout)
        stages = {"load": {"status": "ok"}}
        observations["measurements"] = stages
        behaviors.pop(0)(server)
        observations["verified"] = True
        return stages

    monkeypatch.setattr(
        adapters,
        "discover",
        lambda *_, **__: adapters.Discovery(
            {"discogskit-stable": _Adapter(), "xml2db-python": _Adapter()},
            {"discogskit-main": "Unrecognized --help output"},
        ),
    )
    monkeypatch.setattr(adapters, "run_case", run_case)
    monkeypatch.setattr(postgres, "cluster", cluster)
    monkeypatch.setattr(runner, "_revision", lambda: {"source_sha256": "f" * 64})
    monkeypatch.setattr(runner.environment, "discover", lambda _: {})
    return timeouts


def _succeed(_: Any) -> None:
    pass


def _fail(
    exception: type[adapters.CaseError | adapters.InfrastructureError],
    status: str,
    message: str,
) -> Behavior:
    def behavior(_: Any) -> None:
        raise exception(
            message,
            measurements={"load": {"status": "failed"}},
            stage="load",
            status=status,
        )

    return behavior


def _statuses(output: Path) -> list[str]:
    return [case["status"] for case in results.read(output / "results.json")["cases"]]


def test_planning_starts_no_process_and_bills_only_eligible_runs(
    tools: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def forbidden(*_: object, **__: object) -> None:
        raise AssertionError("Planning must not execute anything")

    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(adapters, "discover", forbidden)
    monkeypatch.setattr(postgres, "cluster", forbidden)

    assert runner.compare(_EXPERIMENT, tools, None, binaries=None)

    plan = json.loads(capsys.readouterr().out)
    assert plan["max_eligible_runs"] == 45
    cases = plan["cases"]
    assert {c["workload"] for c in cases if c["profile"] == "foreign-keys"} == {
        "complete"
    }
    assert {(c["tool"], c["profile"]) for c in cases if c["status"] != "pending"} == {
        ("xml2db-dotnet", "unlogged"),
        ("xml2db-python", "unlogged"),
    }


def test_tool_failures_continue_but_infrastructure_failure_stops_the_matrix(
    tools: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path.resolve() / "out"
    message = (
        f"see {output}/runs/000002/load.log in /Users/someone/private "
        "postgresql://loader:hunter2@host/db"
    )
    _replace_execution(
        monkeypatch,
        [
            _succeed,
            _fail(adapters.CaseError, "sql-error", message),
            _fail(adapters.InfrastructureError, "isolation-error", message),
        ],
    )

    experiment = _experiment(tmp_path / "experiment.yaml")
    assert not runner.compare(experiment, tools, output, binaries=tmp_path)

    assert _statuses(output) == [
        *("completed", "sql-error", "unsupported", "unsupported"),
        *["adapter-error"] * 4,
        *("isolation-error", "not-run", "unsupported", "unsupported"),
    ]
    report = results.read(output / "results.json")
    assert report["status"] == "aborted"
    assert report["abort"]["status"] == "isolation-error"
    assert results.read(output / "runs/000002/stages.json")["load"]
    assert results.read(output / "runs/000001/verification.json") == {
        "status": "passed"
    }
    for artifact in output.rglob("*.json"):
        text = artifact.read_text()
        assert str(tmp_path) not in text
        assert "hunter2" not in text
        assert "someone" not in text


def _cleanup_fails(original: Behavior) -> Behavior:
    def behavior(server: Any) -> None:
        error = OSError("Cannot drop database")
        server.cleanup_errors.append(error)
        original(server)
        raise error

    return behavior


def _storage_limit_replaces_the_failure(server: Any) -> None:
    try:
        _fail(adapters.CaseError, "execution-error", "Lost connection")(server)
    except adapters.CaseError:
        raise postgres.StorageLimit("PostgreSQL cluster exceeded storage limit")


@pytest.mark.parametrize(
    ("behavior", "status", "abort"),
    [
        pytest.param(
            _cleanup_fails(_succeed),
            "cleanup-error",
            "cleanup-error",
            id="cleanup",
        ),
        pytest.param(
            _cleanup_fails(_fail(adapters.CaseError, "timeout", "Too slow")),
            "timeout",
            "cleanup-error",
            id="failure-then-cleanup",
        ),
        pytest.param(
            _storage_limit_replaces_the_failure,
            "resource-limit",
            "resource-limit",
            id="cluster-storage",
        ),
    ],
)
def test_unsafe_outcomes_stop_without_losing_the_original_failure(
    tools: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    behavior: Behavior,
    status: str,
    abort: str,
) -> None:
    _replace_execution(monkeypatch, [behavior])
    output = tmp_path / "out"

    experiment = _experiment(tmp_path / "experiment.yaml")
    assert not runner.compare(experiment, tools, output, binaries=tmp_path)

    report = results.read(output / "results.json")
    assert report["cases"][0]["status"] == status
    assert report["cases"][1]["status"] == "not-run"
    assert report["abort"]["status"] == abort
    # Also when only the cleanup failed, after a successful load.
    assert results.read(output / "runs/000001/stages.json")["load"]


def test_experiment_deadline_shrinks_the_last_timeout_and_stops(
    tools: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [0.0]

    def slow(_: Any) -> None:
        clock[0] += 50

    timeouts = _replace_execution(monkeypatch, [slow, slow])
    monkeypatch.setattr(runner, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    output = tmp_path / "out"
    experiment = _experiment(tmp_path / "experiment.yaml", max_seconds=70)

    assert not runner.compare(experiment, tools, output, binaries=tmp_path)

    assert timeouts == [60, 20]
    report = results.read(output / "results.json")
    assert report["abort"]["status"] == "timeout"
    assert [c["status"] for c in report["cases"] if c["tool"] == "xml2db-python"][
        :2
    ] == ["not-run", "not-run"]


def test_interruption_leaves_partial_evidence(
    tools: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(_: Any) -> None:
        raise KeyboardInterrupt

    _replace_execution(monkeypatch, [_succeed, interrupt])
    output = tmp_path / "out"

    experiment = _experiment(tmp_path / "experiment.yaml")
    with pytest.raises(KeyboardInterrupt):
        runner.compare(experiment, tools, output, binaries=tmp_path)

    assert _statuses(output)[:2] == ["completed", "interrupted"]
    assert "not-run" in _statuses(output)
    assert results.read(output / "results.json")["abort"]["status"] == "interrupted"


def test_an_empty_selection_is_not_a_successful_experiment(
    tools: Path, tmp_path: Path
) -> None:
    experiment = _experiment(tmp_path / "experiment.yaml")
    spec = json.loads(experiment.read_text())
    spec |= {"profiles": ["foreign-keys"], "workloads": ["artists"]}
    experiment.write_text(json.dumps(spec))

    with pytest.raises(BenchmarkError, match="no case"):
        runner.compare(experiment, tools, None, binaries=None)


@pytest.mark.parametrize("output", ["tools", "tools/out", "."])
def test_output_cannot_overlap_the_frozen_tools(
    tools: Path, tmp_path: Path, output: str
) -> None:
    before = sorted(tmp_path.rglob("*"))
    experiment = _experiment(tmp_path / "experiment.yaml")

    with pytest.raises(ValueError, match="overlap"):
        runner.compare(experiment, tools, tmp_path / output, binaries=tmp_path)

    assert sorted(tmp_path.rglob("*")) == sorted([*before, experiment])


def test_oversized_fixtures_are_rejected_before_anything_runs(
    tools: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dump = fixtures.Dump("artists", (1,), gzip.compress(bytes(2 * 1024**2)))
    monkeypatch.setattr(fixtures, "inputs", lambda _: (dump,))
    output = tmp_path / "out"

    with pytest.raises(BenchmarkError, match="max_xml_mib"):
        runner.compare(
            _experiment(tmp_path / "experiment.yaml"), tools, output, binaries=None
        )

    assert not output.exists()
