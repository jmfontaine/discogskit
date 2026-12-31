"""C1: replay the standard release workload in a private cluster, with no reuse of XML or databases."""

from __future__ import annotations

import shutil
import time
from functools import partial
from pathlib import Path
from typing import Any

from ...ci import BenchmarkError
from .. import dataset, environment, plan, results
from .. import runner as study
from . import (
    adapters,
    objects,
    postgres,
    prepare,
    qualification,
    regression_results,
    release_validation,
    runner,
)

TOOLS = ("discogskit-stable", "discogskit-main", "discogskit-previous")
_LIMITS = {
    "max_cluster_mib": 49152,
    "max_gz_mib": 1024,
    "max_seconds": 10800,
    "max_workspace_mib": 8192,
    "max_xml_mib": 6144,
    "timeout_seconds": 1800,
}


class _RegressionError(BenchmarkError):
    """A diagnostic generated here, not a server or subprocess log."""


def bounds(spec: dict[str, Any], manifest: dict[str, Any]) -> dict[str, int]:
    """Check the exact input and storage budget before installing or executing anything."""
    fields = ("dataset_sha256", "execution", "records")
    plan._fields(spec, fields, fields)
    limits = spec["execution"]
    plan._fields(limits, tuple(_LIMITS), tuple(_LIMITS))
    for key, maximum in _LIMITS.items():
        plan._number(key, limits[key], maximum)
    records = plan._number("records", spec["records"], 1_000_000)
    if manifest.get("records") != records or [
        f["entity"] for f in manifest["files"]
    ] != ["releases"]:
        raise ValueError(f"Expected a subset of {records} releases only")
    if dataset.dataset_id(manifest) != spec["dataset_sha256"]:
        raise ValueError("The release subset does not match the pinned dataset")
    item = manifest["files"][0]
    for kind in ("gz", "xml"):
        if item[f"{kind}_bytes"] > limits[f"max_{kind}_mib"] << 20:
            raise ValueError(f"Release subset exceeds max_{kind}_mib")
    if item["gz_bytes"] + item["xml_bytes"] > limits["max_workspace_mib"] << 20:
        raise ValueError("Not enough workspace for the release archive and XML")
    return limits


def _qualify(
    directory: Path,
    source: Path,
    output: Path,
    server: postgres.Cluster,
    discovery: adapters.Discovery,
    deadline: float,
) -> None:
    # Repeat the small release gate on this installation and server, not a verdict from another host.
    suite = qualification.Suite(
        directory, source, {"max_gz_mib": 32, "max_xml_mib": 64}, releases_only=True
    )
    matrix = runner._matrix(
        {"tools": TOOLS, "profiles": ["standard"], "workloads": ["releases"]}
    )
    cases = suite.expand(matrix)
    evidence: dict[str, Any] = {
        "cases": [],
        "eligibility": {},
        "inputs": suite.inventory,
    }
    for case in cases:
        tool = case["tool"]
        path = output / "private" / f"qualification-{case['id']}"
        case["timeout_seconds"] = min(60, _remaining(deadline))
        stages, fatal = runner._run(
            case,
            discovery.adapters[tool],
            server,
            path,
            512,
            (output, directory),
            suite,
        )
        case["assessment"] = qualification.assess(case, stages, path)
        public = {
            k: case[k]
            for k in (
                "tool",
                "corpus",
                "status",
                "assessment",
                "objects_valid",
                "core_mismatch",
                "coverage",
                "stage",
            )
            if k in case
        }
        if (path / "coverage.json").is_file():
            public["fields"] = results.read(path / "coverage.json")
        evidence["cases"].append(public)
        if fatal:
            results.save(output / "qualification.json", evidence)
            raise _RegressionError(f"Unsafe qualification run: {tool} {case['status']}")
    for tool in TOOLS:
        group = [case for case in cases if case["tool"] == tool]
        evidence["eligibility"][tool] = qualification._eligibility(group)
    results.save(output / "qualification.json", evidence)
    study._upload(output)
    for tool, verdict in evidence["eligibility"].items():
        if verdict == "qualified" or (
            tool == "discogskit-previous" and verdict == "reference only"
        ):
            continue
        raise _RegressionError(f"{tool}: {verdict}; no timings admitted")


def _remaining(deadline: float) -> int:
    seconds = int(deadline - time.monotonic())
    if seconds < 1:
        raise TimeoutError("Regression deadline reached")
    return seconds


def _validate(
    row: dict[str, Any],
    expected: release_validation.Reference,
    fingerprints: dict[str, Any],
    deadline: float,
    workflow: adapters.Plan,
    db: postgres.Database,
) -> None:
    row["objects"] = objects.inspect(workflow, db)
    if not row["objects"]["valid"]:
        raise adapters.VerificationError("Incorrect native tables, keys or indexes")
    checks = release_validation.inspect(db, expected, workflow.tool, deadline=deadline)
    row["validation"] = checks
    if not checks["verified"]:
        raise adapters.VerificationError(
            "Release contents did not pass independent verification"
        )
    # Previous is a different representation. Check its repeatability, never compare it with stable.
    group = "reference" if workflow.tool == "discogskit-previous" else "headline"
    if checks["tables"] != fingerprints.setdefault(group, checks["tables"]):
        raise adapters.VerificationError(
            "Release table fingerprints differ from the warmup"
        )


def _measure(
    row: dict[str, Any],
    adapter: adapters.Adapter,
    server: postgres.Cluster,
    output: Path,
    release: adapters.ReleaseLoad,
    limits: dict[str, int],
    deadline: float,
) -> None:
    path = output / "runs" / row["id"]
    path.mkdir(parents=True)
    row.update(cache="staged", status="interrupted", verified=False)
    try:
        stages = adapters.run_case(
            adapter,
            server,
            output / "private" / row["id"],
            max_workspace_mib=limits["max_workspace_mib"],
            observations=row,
            profile="standard",
            release=release,
            timeout=min(limits["timeout_seconds"], _remaining(deadline)),
            workload="releases",
        )
        row.update(
            status="completed",
            peak_bytes=stages["load"]["peak_bytes"],
            peak_method=stages["load"]["peak_method"],
        )
    except runner._ERRORS as exc:
        row["status"] = (
            "cleanup-error" if server.cleanup_errors else runner._failure(exc)[0]
        )
        if measured := runner._measured(exc):
            row["stage"] = measured.stage
        raise
    finally:
        results.save(path / "result.json", row)


def _execute(
    spec: dict[str, Any],
    manifest: dict[str, Any],
    source: Path,
    directory: Path,
    output: Path,
    binaries: Path,
    rows: list[dict[str, Any]],
    deadline: float,
) -> None:
    limits = spec["execution"]
    item = manifest["files"][0]
    archive = source / item["file"]
    expected = release_validation.reference(archive, item, deadline=deadline)
    discovery = adapters.discover(directory, list(TOOLS), deadline=deadline)
    if discovery.failures:
        raise _RegressionError(
            f"Cannot run prepared subjects: {sorted(discovery.failures)}"
        )
    subjects = runner._subjects(directory, [*TOOLS, "xml2db-python"])
    if "xml2db-python" not in subjects["tools"]:
        raise ValueError("Prepare xml2db-python for the pinned upstream fixtures")
    scheduled = regression_results.schedule()
    results.save(
        output / "plan.json",
        {
            "archive": {
                k: item[k]
                for k in ("file", "gz_bytes", "gz_sha256", "xml_bytes", "xml_sha256")
            },
            "ids_sha256": expected.ids_sha256,
            "runs": scheduled,
            "sample_ids": expected.sample.ids,
            "spec": spec,
            "subjects": subjects,
        },
    )
    results.save(
        output / "environment.json",
        environment.discover(output) | {"harness": study._revision()},
    )
    (output / "private").mkdir(mode=0o700)
    fingerprints: dict[str, Any] = {}
    with postgres.cluster(
        output / "private", binaries=binaries, max_cluster_mib=limits["max_cluster_mib"]
    ) as server:
        results.save(output / "postgresql.json", server.inventory)
        _qualify(directory, source, output, server, discovery, deadline)
        for slot in scheduled:
            row = dict(slot)
            rows.append(row)
            release = adapters.ReleaseLoad(
                archive,
                item["gz_sha256"],
                partial(_validate, row, expected, fingerprints, deadline),
            )
            print(f"C1 block {row['block']}: {row['tool']}", flush=True)
            _measure(
                row,
                discovery.adapters[row["tool"]],
                server,
                output,
                release,
                limits,
                deadline,
            )
            if len(rows) % len(TOOLS) == 0:
                study._upload(output)
    # A changed installation invalidates all measurements, including earlier blocks.
    prepare.verify(directory)
    if results.read(directory / "tools.json") != subjects["manifest"]:
        raise _RegressionError("Prepared installation changed during the regression")


def run(
    experiment: Path, source: Path, tools: Path, output: Path, *, binaries: Path | None
) -> bool:
    start = time.monotonic()
    spec = plan.load(experiment)
    source = source.resolve(strict=True)
    manifest = dataset.read_manifest(source, verify=False)
    limits = bounds(spec, manifest)
    directory = prepare.prepared_directory(tools)
    output = output.resolve()
    if any(
        output.is_relative_to(root) or root.is_relative_to(output)
        for root in (source, directory)
    ):
        raise ValueError("Regression output must not overlap tools or dataset")
    if binaries is None:
        if not (executable := shutil.which("postgres")):
            raise BenchmarkError("PostgreSQL 18 binaries not found")
        binaries = Path(executable).resolve().parent
    rows: list[dict[str, Any]] = []
    with study.checkout_lock():
        output.mkdir(mode=0o700, parents=True)
        try:
            with study._deadline(
                output, limits["max_seconds"], start, False
            ) as deadline:
                _execute(
                    spec, manifest, source, directory, output, binaries, rows, deadline
                )
        except BaseException as exc:
            _report(output, rows, abort=exc)
            raise
        return _report(output, rows, abort=None)


def _report(
    output: Path, rows: list[dict[str, Any]], *, abort: BaseException | None
) -> bool:
    summary = regression_results.summarize(rows)
    if abort is not None:
        status = (
            runner._failure(abort)[0] if isinstance(abort, Exception) else "interrupted"
        )
        reason = f"Experiment aborted: {status} ({type(abort).__name__})"
        # PostgreSQL failures can carry server logs both directly and in cleanup notes.
        # Redact only the primary message of known harness errors. Never publish the notes.
        if isinstance(abort, (_RegressionError, adapters.CaseError, ValueError)):
            message = prepare.diagnostic(RuntimeError(str(abort)), output)
            reason += ": " + " ".join(message.splitlines())
        summary.update(status="inconclusive", comparison=None)
        summary["reasons"].insert(0, reason)
    if (output / "plan.json").is_file():
        subjects = results.read(output / "plan.json")["subjects"]["tools"]
        summary["subjects"] = {tool: subjects[tool] for tool in TOOLS}
        summary["notes"].extend(
            f"{tool}: {subjects[tool]['ref']} at {subjects[tool]['commit']}"
            for tool in TOOLS
        )
    results.save(output / "summary.json", summary)
    (output / "summary.md").write_text(regression_results.markdown(summary))
    return summary["status"] == "completed"
