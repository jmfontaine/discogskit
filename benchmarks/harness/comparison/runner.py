"""Run the comparison matrix once and keep its evidence, including when it stops early.

``completed`` means a tool ran and passed the basic verification, not that its output is qualified. Nothing here ranks
tools. Keep raw process logs private. Temporary connection settings are removed during cleanup.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
import subprocess
import time
from functools import partial
from itertools import product
from pathlib import Path
from typing import Any

from ...ci import BenchmarkError
from .. import environment, results
from ..runner import _revision
from . import adapters, fixtures, isolation, postgres, prepare, qualification
from . import experiment as experiments

_PREVIEW_DSN = "postgresql://preview@/preview"
# What setting up and running the matrix is expected to raise. Anything else is a bug and propagates.
_ERRORS = (
    BenchmarkError,
    KeyError,
    OSError,
    RuntimeError,
    TypeError,
    ValueError,
    subprocess.SubprocessError,
)
_MEASUREMENTS = (
    "database_bytes",
    "final_workspace_bytes",
    "peak_workspace_bytes",
    "postgres_peak_rss_bytes",
    "wall_seconds",
)


def compare(
    experiment: Path,
    tools: Path,
    output: Path | None,
    *,
    binaries: Path | None,
    qualify: Path | None = None,
) -> bool:
    """Run every case of ``experiment`` into the new directory ``output``; print the plan if there is none.

    Planning reads and hashes files only. Which optional profiles a tool supports is only known once it is run.
    """
    started = time.monotonic()
    spec = experiments.load(experiment)
    directory = prepare.prepared_directory(tools)
    cases = _matrix(spec)
    suite = None
    if qualify is not None:
        prepare.verify(directory)
        suite = qualification.Suite(directory, qualify, spec["execution"])
        cases = suite.expand(cases)
        inputs = suite.inventory
    else:
        inputs = _inputs(spec["workloads"], spec["execution"])
    if not cases:
        raise BenchmarkError("The experiment selects no case to run")
    if output is None:
        return _preview(spec, directory, cases, inputs)

    output = output.resolve()
    if output.is_relative_to(directory) or directory.is_relative_to(output):
        raise ValueError("The output and tools directories must not overlap")
    output.mkdir(mode=0o700, parents=True)
    report: dict[str, Any] = {"abort": None, "cases": cases, "status": "running"}
    if suite:
        suite.save(output)
    results.save(output / "inputs.json", inputs)
    _save_report(output, report)
    private = (output, directory)
    try:
        _execute(
            report,
            spec,
            directory,
            output,
            inputs,
            binaries,
            started + spec["execution"]["max_seconds"],
            suite,
        )
    except _ERRORS as exc:
        # A cluster that fails to stop must not replace the reason the cases stopped.
        report["abort"] = report["abort"] or {
            "error": _public(exc, private),
            "status": _failure(exc)[0],
        }
    except BaseException as exc:
        status = "infrastructure-error" if isinstance(exc, Exception) else "interrupted"
        report["abort"] = {"error": type(exc).__name__, "status": status}
        raise
    finally:
        for case in cases:
            if case["status"] == "running":
                abort = report.get("abort")
                assert abort is not None
                case["status"] = abort["status"]
            elif case["status"] == "pending":
                case["status"] = "not-run"
        passed = report["abort"] is None and all(
            case["status"] in ("completed", "unsupported") for case in cases
        )
        report["status"] = "aborted" if report["abort"] else "completed"
        _save_report(output, report)
        if suite:
            passed = qualification.report(output, report)
    if report["abort"]:
        print(f"Stopped early: {report['abort']['status']}: {report['abort']['error']}")
    return passed


def _matrix(spec: dict[str, Any]) -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = []
    for tool, profile, workload in product(
        spec["tools"], spec["profiles"], spec["workloads"]
    ):
        # A single entity references records that are never loaded.
        if profile == "foreign-keys" and workload != "complete":
            continue
        case = {
            "id": f"{len(cases) + 1:06d}",
            "profile": profile,
            "status": "pending",
            "tool": tool,
            "workload": workload,
        }
        if tool.startswith("xml2db-") and profile == "unlogged":
            case |= {
                "error": "discogs-xml2db has no unlogged tables",
                "status": "unsupported",
            }
        cases.append(case)
    return cases


def _inputs(
    workloads: list[str], limits: dict[str, int]
) -> dict[str, list[dict[str, Any]]]:
    """Identify the files of each workload, refusing oversized ones before anything runs."""
    inputs = {}
    for workload in workloads:
        files: list[dict[str, Any]] = []
        for dump in fixtures.inputs(workload):
            xml = gzip.decompress(dump.payload)
            files.append(
                {
                    "entity": dump.entity,
                    "filename": dump.filename,
                    "gz_bytes": len(dump.payload),
                    "gz_sha256": hashlib.sha256(dump.payload).hexdigest(),
                    "ids": list(dump.ids),
                    "xml_bytes": len(xml),
                    "xml_sha256": hashlib.sha256(xml).hexdigest(),
                }
            )
        for size, limit in (("gz_bytes", "max_gz_mib"), ("xml_bytes", "max_xml_mib")):
            if sum(file[size] for file in files) > limits[limit] * 1024**2:
                raise BenchmarkError(f"The {workload} inputs exceed {limit}")
        inputs[workload] = files
    return inputs


def _subjects(directory: Path, tools: list[str]) -> dict[str, Any]:
    """The frozen installations, without anything specific to this machine's paths."""
    manifest = results.read(directory / "tools.json")
    pins = results.read(directory / "pins.json")
    subjects = {}
    for tool in tools:
        if tool not in pins["tools"]:
            continue
        source = "xml2db" if tool.startswith("xml2db-") else tool
        entry = "xml2db" if tool == "xml2db-python" else tool
        subjects[tool] = pins["sources"][source] | {
            "entry_sha256": manifest["entries"].get(entry)
        }
    inventory = {"manifest": manifest, "runtime": pins["runtime"], "tools": subjects}
    if "dependencies" in pins:
        inventory["dependencies"] = pins["dependencies"]
    if "dotnet" in pins:
        inventory["dotnet"] = {
            key: pins["dotnet"][key]
            for key in ("packages", "rid", "runtime_version", "sdk")
        }
    return inventory


def _preview(
    spec: dict[str, Any],
    directory: Path,
    cases: list[dict[str, Any]],
    inputs: dict[str, list[dict[str, Any]]],
) -> bool:
    prepare.verify(directory)
    subjects = _subjects(directory, spec["tools"])
    for case in cases:
        if case["status"] == "pending" and case["tool"] not in subjects["tools"]:
            case |= {
                "error": "Not in the prepared inventory",
                "status": "adapter-error",
            }
    # Discovery can only lower this.
    runs = sum(case["status"] == "pending" for case in cases)
    print(
        json.dumps(
            {
                "capabilities": "pending discovery: no tool was run",
                "cases": cases,
                "environment": "unavailable: planning starts no process",
                "inputs": inputs,
                "limits": spec["execution"],
                "max_eligible_runs": runs,
                "requirements": {
                    "postgresql": "PostgreSQL 18 server and client binaries",
                    "sandbox": "sandbox-exec on macOS, bwrap on Linux",
                },
                "tools": subjects,
            },
            indent=2,
        )
    )
    return runs <= spec["execution"]["max_runs"] and not any(
        case["status"] == "adapter-error" for case in cases
    )


def _execute(
    report: dict[str, Any],
    spec: dict[str, Any],
    directory: Path,
    output: Path,
    inputs: dict[str, list[dict[str, Any]]],
    binaries: Path | None,
    deadline: float,
    suite: qualification.Suite | None,
) -> None:
    limits = spec["execution"]
    cases = report["cases"]
    private = (output, directory)
    # Verifies the installations before running any of their tools.
    discovery = adapters.discover(directory, spec["tools"], deadline=deadline)
    subjects = _subjects(directory, spec["tools"])
    revision = _revision()
    results.save(output / "tools.json", subjects)
    results.save(
        output / "environment.json",
        environment.discover(output) | {"harness": revision},
    )
    for case in cases:
        case |= {
            "adapter_revision": revision["source_sha256"],
            "inputs": {
                file["filename"]: file["gz_sha256"]
                for file in inputs[case.get("corpus", case["workload"])]
                if case["workload"] in ("complete", file["entity"])
            },
            "subject": subjects["tools"].get(case["tool"]),
        }
        if case["status"] == "pending":
            _check_capability(case, discovery, private)
    results.save(output / "plan.json", {"cases": cases, "limits": limits})
    pending = [case for case in cases if case["status"] == "pending"]
    for case in cases:
        if case["status"] != "pending":
            _save_case(output, case, {})
    if len(pending) > limits["max_runs"]:
        raise BenchmarkError(f"{len(pending)} runs exceed max_runs")
    if not pending:
        return
    if binaries is None:
        if not (server_binary := shutil.which("postgres")):
            raise BenchmarkError("PostgreSQL 18 binaries not found")
        binaries = Path(server_binary).resolve().parent

    with postgres.cluster(
        output, binaries=binaries, max_cluster_mib=limits["max_cluster_mib"]
    ) as server:
        results.save(
            output / "postgresql.json",
            server.inventory | {"max_cluster_mib": limits["max_cluster_mib"]},
        )
        (output / "runs").mkdir(mode=0o700, exist_ok=True)
        for case in pending:
            remaining = int(deadline - time.monotonic())
            if remaining < 1:
                report["abort"] = {
                    "error": "Experiment deadline reached",
                    "status": "timeout",
                }
                return
            case["postgresql_version"] = server.inventory["settings"]["server_version"]
            case["timeout_seconds"] = min(limits["timeout_seconds"], remaining)
            stages, fatal = _run(
                case,
                discovery.adapters[case["tool"]],
                server,
                output / "runs" / case["id"],
                limits["max_workspace_mib"],
                private,
                suite,
            )
            if suite:
                case["assessment"] = qualification.assess(
                    case, stages, output / "runs" / case["id"]
                )
            _save_case(output, case, stages)
            label = f"{case['id']} {case['tool']} {case['profile']} {case['workload']}"
            print(f"{label}: {case['status']}")
            if fatal:
                report["abort"] = {
                    "error": f"Run {case['id']} left later runs unsafe",
                    "status": "cleanup-error"
                    if server.cleanup_errors
                    else case["status"],
                }
                return
            _save_report(output, report)


def _check_capability(
    case: dict[str, Any], discovery: adapters.Discovery, private: tuple[Path, ...]
) -> None:
    """Settle what can't run before allocating a database for it."""
    tool = case["tool"]
    if tool in discovery.failures:
        error = BenchmarkError(discovery.failures[tool])
        case |= {"error": _public(error, private), "status": "adapter-error"}
        return
    try:
        plan = discovery.adapters[tool].plan(
            case["workload"], case["profile"], _PREVIEW_DSN
        )
    except adapters.Unsupported as exc:
        case |= {"error": _public(exc, private), "status": "unsupported"}
    except (BenchmarkError, KeyError, OSError, ValueError) as exc:
        case |= {"error": _public(exc, private), "status": "adapter-error"}
    else:
        case["stages"] = [stage.name for stage in plan.stages]


def _run(
    case: dict[str, Any],
    adapter: adapters.Adapter,
    server: postgres.Cluster,
    path: Path,
    max_workspace_mib: int,
    private: tuple[Path, ...],
    suite: qualification.Suite | None,
) -> tuple[dict[str, Any], bool]:
    """Record one outcome on ``case``. Return its stage measurements and whether the experiment must stop."""
    observed: dict[str, Any] = {}
    stages: dict[str, Any] = {}
    fatal = False
    case["status"] = "running"
    try:
        stages = adapters.run_case(
            adapter,
            server,
            path,
            inputs=suite.inputs(case) if suite else None,
            max_workspace_mib=max_workspace_mib,
            observations=observed,
            probe=partial(qualification.inspect, case, path) if suite else None,
            profile=case["profile"],
            timeout=case["timeout_seconds"],
            workload=case["workload"],
        )
        case["status"] = "completed"
    except _ERRORS as exc:
        # Only cleanup may have failed, after every stage was measured.
        stages = observed.get("measurements", {})
        if measured := _measured(exc):
            case["stage"], stages = measured.stage, measured.measurements
        case["status"], fatal = (
            ("cleanup-error", True) if exc in server.cleanup_errors else _failure(exc)
        )
        case["error"] = _public(exc, private)
    if server.cleanup_errors:
        fatal = True
        case["cleanup_errors"] = [
            _public(error, private) for error in server.cleanup_errors
        ]
        if case["status"] == "completed":
            case["status"] = "cleanup-error"
    case |= {name: observed.get(name) for name in _MEASUREMENTS}
    case["commands"] = observed.get("commands", [])
    case["verified"] = observed.get("verified", False)
    return stages, fatal


def _measured(
    exc: BaseException | None,
) -> adapters.CaseError | adapters.InfrastructureError | None:
    """Cleanup can raise over the failure that carries the measurements."""
    seen = set()
    while exc and exc not in seen:
        if isinstance(exc, (adapters.CaseError, adapters.InfrastructureError)):
            return exc
        seen.add(exc)
        exc = exc.__context__
    return None


def _failure(exc: Exception) -> tuple[str, bool]:
    """The outcome of a failure, and whether later runs can't be trusted after it."""
    if isinstance(exc, postgres.StorageLimit) or isinstance(
        exc.__cause__, postgres.StorageLimit
    ):
        return "resource-limit", True
    if isinstance(exc, (adapters.CaseError, adapters.InfrastructureError)):
        return exc.status, isinstance(exc, adapters.InfrastructureError)
    if isinstance(exc, isolation.CaseTimeout):
        return "timeout", False
    if isinstance(exc, (TimeoutError, subprocess.TimeoutExpired)):
        return "timeout", True
    if isinstance(exc, adapters.Unsupported):
        return "unsupported", False
    if isinstance(exc, adapters.AdapterError):
        return "adapter-error", False
    if isinstance(exc, adapters.VerificationError):
        return "verification-error", False
    return "infrastructure-error", True


def _public(exc: BaseException, private: tuple[Path, ...]) -> str:
    """An error message without credentials or local paths."""
    text = "\n".join([str(exc) or type(exc).__name__, *getattr(exc, "__notes__", ())])
    for path in private:
        text = text.replace(str(path), "<local>")
    return prepare.diagnostic(RuntimeError(text), private[0])


def _save_case(output: Path, case: dict[str, Any], stages: dict[str, Any]) -> None:
    path = output / "runs" / case["id"]
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if case.get("verified"):
        verification = "passed"
    else:
        verification = (
            "failed" if case["status"] == "verification-error" else "not-reached"
        )
    results.save(path / "stages.json", stages)
    verification_result = {"status": verification}
    if "assessment" in case:
        verification_result = {"basic": verification, "status": case["assessment"]}
    results.save(path / "verification.json", verification_result)
    results.save(path / "result.json", case)


def _save_report(output: Path, report: dict[str, Any]) -> None:
    results.save(output / "results.json", report)
    lines = ["# Comparison", "", f"Status: {report['status']}"]
    if abort := report["abort"]:
        lines.append(f"Stopped early: {abort['status']}")
    lines += [
        "",
        "`completed` means the workflow ran and passed basic verification, not that it is qualified.",
        "Measurements are diagnostics, not a ranking. Client and PostgreSQL memory peaks are not combined.",
        "Upstream SQL scripts run through `psql` with `ON_ERROR_STOP=1`.",
        "Keep raw logs and any input samples private. Publish only the reviewed reports.",
        "",
        "| Run | Tool | Profile | Workload | Corpus | Status | Assessment | Stage | Seconds | Database bytes |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for case in report["cases"]:
        cells = [case[name] for name in ("id", "tool", "profile", "workload")]
        cells += [
            case.get(name)
            for name in (
                "corpus",
                "status",
                "assessment",
                "stage",
                "wall_seconds",
                "database_bytes",
            )
        ]
        lines.append(
            "| " + " | ".join("-" if c is None else str(c) for c in cells) + " |"
        )
    (output / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
