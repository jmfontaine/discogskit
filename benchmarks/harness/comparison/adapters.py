"""Translate a comparison case to native commands. Only the harness runs them."""

from __future__ import annotations

import shutil
import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Protocol

from ...ci import BenchmarkError
from . import fixtures, isolation, postgres, prepare


class AdapterError(BenchmarkError):
    """The tool's command interface could not be established."""


class _MeasuredError(BenchmarkError):
    """Keep observations even when a later operation raises instead of returning a result."""

    def __init__(
        self,
        message: str,
        *,
        measurements: dict[str, dict[str, Any]],
        stage: str,
        status: str,
    ) -> None:
        super().__init__(message)
        self.measurements = measurements
        self.stage = stage
        self.status = status


class CaseError(_MeasuredError):
    """A failure specific to the case being run."""


class InfrastructureError(_MeasuredError):
    """The harness could not run the case safely. Stop the experiment."""


class Unsupported(BenchmarkError):
    """A valid profile is not available for this tool or workload."""


class VerificationError(BenchmarkError):
    """The command succeeded but did not produce the requested load."""


@dataclass(frozen=True)
class Stage:
    command: tuple[str, ...]
    database: bool
    name: str
    readonly: tuple[Path, ...]


@dataclass(frozen=True)
class Plan:
    inputs: tuple[fixtures.Dump, ...]
    profile: str
    stages: tuple[Stage, ...]
    tool: str
    workload: str


class Adapter(Protocol):
    def plan(self, workload: str, profile: str, dsn: str) -> Plan: ...

    def verify(self, plan: Plan, db: postgres.Database) -> None: ...


@dataclass(frozen=True)
class Discovery:
    adapters: dict[str, Adapter]
    failures: dict[str, str]


def discover(directory: Path, tools: list[str]) -> Discovery:
    """Inspect each selected, frozen installation once, before allocating any databases."""
    from . import discogskit

    registry = {
        "discogskit-main": discogskit.inspect,
        "discogskit-previous": discogskit.inspect,
        "discogskit-stable": discogskit.inspect,
    }
    directory = prepare.prepared_directory(directory)
    limits, pins = prepare.verify(directory)
    if not tools or len(tools) != len(set(tools)):
        raise ValueError("Select distinct comparison tools")
    available: dict[str, Adapter] = {}
    failures = {}
    for tool in tools:
        if tool not in registry or tool not in pins["tools"]:
            failures[tool] = f"No prepared adapter for {tool}"
            continue
        try:
            available[tool] = registry[tool](directory / "installed" / tool, limits)
        except AdapterError as exc:
            # Only CLI incompatibilities are local to a tool. Isolation failures must stop discovery.
            failures[tool] = str(exc)
    return Discovery(available, failures)


@contextmanager
def _retain_measurements(
    stage: str, measurements: dict[str, dict[str, Any]]
) -> Generator[None, None, None]:
    """Don't invent a measurement for a stage that never started."""
    try:
        yield
    except (BenchmarkError, OSError, subprocess.SubprocessError) as exc:
        failure: type[_MeasuredError] = CaseError
        if isinstance(exc, (isolation.CaseTimeout, subprocess.TimeoutExpired)):
            status = "timeout"
        elif isinstance(exc, isolation.WorkspaceLimit):
            status = "workspace-limit"
        elif isinstance(exc, VerificationError):
            status = "verification-error"
        else:
            failure = InfrastructureError
            status = "infrastructure-error"
        raise failure(
            str(exc), measurements=measurements, stage=stage, status=status
        ) from exc


def run_case(
    adapter: Adapter,
    server: postgres.Cluster,
    output: Path,
    *,
    max_workspace_mib: int,
    profile: str,
    timeout: int,
    workload: str,
) -> dict[str, dict[str, Any]]:
    """Run a single case, returning stage measurements only after independent verification."""
    output.mkdir(mode=0o700)
    measurements = {}
    work = output / "work"
    work.mkdir(mode=0o700)
    with (
        server.cleanup(partial(shutil.rmtree, work), resource="Workspace"),
        server.database() as db,
    ):
        plan = adapter.plan(workload, profile, db.dsn)
        workspace = isolation.Workspace(
            work, max_workspace_mib=max_workspace_mib, timeout=timeout
        )
        # Private writable siblings for XML, locks and cache markers. No reused decompression.
        for dump in plan.inputs:
            (workspace.path / dump.filename).write_bytes(dump.payload)
        for stage in plan.stages:
            log = output / f"{stage.name}.log"
            with _retain_measurements(stage.name, measurements):
                result = workspace.run(
                    list(stage.command),
                    database=db if stage.database else None,
                    log=log,
                    readonly=list(stage.readonly),
                )
            measurements[stage.name] = result
            if result["status"] != "ok":
                raise CaseError(
                    f"{plan.tool} {stage.name}: {result['status']} (see {log})",
                    measurements=measurements,
                    stage=stage.name,
                    status=result["status"],
                )
        with _retain_measurements("verification", measurements):
            for dump in plan.inputs:
                path = workspace.path / dump.filename
                if (
                    path.is_symlink()
                    or not path.is_file()
                    or path.stat().st_size != len(dump.payload)
                    or path.read_bytes() != dump.payload
                ):
                    raise VerificationError(f"Input changed: {dump.filename}")
            adapter.verify(plan, db)
    return measurements
