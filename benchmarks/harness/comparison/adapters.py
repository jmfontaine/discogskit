"""Translate a comparison case to native commands. Only the harness runs them."""

from __future__ import annotations

import secrets
import shutil
import subprocess
import time
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol

from ...ci import BenchmarkError
from .. import metrics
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
    resolve: Callable[[Path, postgres.Database], tuple[str, ...]] | None = None


@dataclass(frozen=True)
class Plan:
    inputs: tuple[fixtures.Dump, ...]
    profile: str
    stages: tuple[Stage, ...]
    tool: str
    workload: str
    setup: Callable[[Path, postgres.Database], None] | None = None


class Adapter(Protocol):
    def plan(self, workload: str, profile: str, dsn: str) -> Plan: ...

    def verify(self, plan: Plan, db: postgres.Database) -> None: ...


@dataclass(frozen=True)
class Discovery:
    adapters: dict[str, Adapter]
    failures: dict[str, str]


def discover(
    directory: Path, tools: list[str], *, deadline: float | None = None
) -> Discovery:
    """Inspect each selected, frozen installation once, before allocating any databases."""
    from . import discogskit, xml2db

    registry = {
        "discogskit-main": discogskit.inspect,
        "discogskit-previous": discogskit.inspect,
        "discogskit-stable": discogskit.inspect,
        "xml2db-dotnet": xml2db.inspect,
        "xml2db-python": xml2db.inspect,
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
        budget = limits
        if deadline is not None:
            remaining = int(deadline - time.monotonic())
            if remaining < 1:
                raise isolation.CaseTimeout(
                    "Experiment deadline reached during discovery"
                )
            budget = limits | {
                "timeout_seconds": min(limits["timeout_seconds"], remaining)
            }
        try:
            available[tool] = registry[tool](directory / "installed" / tool, budget)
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
        if isinstance(
            exc, (isolation.CaseTimeout, subprocess.TimeoutExpired, TimeoutError)
        ):
            status = "timeout"
            if isinstance(exc, TimeoutError):
                # The experiment alarm is one-shot. Never continue after it fires.
                failure = InfrastructureError
        elif isinstance(exc, isolation.WorkspaceLimit):
            status = "resource-limit"
        elif isinstance(exc, AdapterError):
            status = "adapter-error"
        elif isinstance(exc, VerificationError):
            status = "verification-error"
        else:
            failure = InfrastructureError
            status = "infrastructure-error"
        # A subprocess timeout carries its private command, possibly including SQL.
        reason = f"{stage} timed out" if status == "timeout" else str(exc)
        raise failure(
            reason, measurements=measurements, stage=stage, status=status
        ) from exc


def _launch(
    workspace: isolation.Workspace,
    command: tuple[str, ...],
    log: Path,
    readonly: list[Path],
    database: postgres.Database | None,
) -> dict[str, Any]:
    # Mark entry inside the sandbox so an isolation failure cannot look like a tool rejecting its input.
    marker = f".entered-{secrets.token_hex(12)}"
    result = workspace.run(
        ["/bin/bash", "-c", ': > "$0" && exec "$@"', marker, *command],
        database=database,
        log=log,
        readonly=readonly,
    )
    entered = workspace.path / marker
    if entered.is_file():
        entered.unlink()
    elif result["status"] not in ("timeout", "workspace-limit", "oom"):
        result["status"] = "isolation-error"
    return result


def probe(
    tool: str,
    command: tuple[str, ...],
    limits: dict[str, int],
    readonly: tuple[Path, ...],
) -> str:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        work = root / "work"
        work.mkdir()
        log = root / "probe.log"
        workspace = isolation.Workspace(
            work,
            max_workspace_mib=limits["max_workspace_mib"],
            timeout=limits["timeout_seconds"],
        )
        result = _launch(workspace, command, log, list(readonly), None)
        if result["status"] in ("leaked-process", "isolation-error"):
            raise BenchmarkError(f"{tool}: isolation failed during discovery")
        if result["status"] != "ok" or result["diagnostics"]["output_truncated"]:
            raise AdapterError(
                f"{tool}: failed to read complete probe output ({result['status']})"
            )
        return log.read_text()


def _public_command(command: tuple[str, ...], db: postgres.Database) -> list[str]:
    """Keep reproducible arguments, not ephemeral connection details or installation paths."""
    return [
        "<database>"
        if arg == db.dsn
        else Path(arg).name
        if arg.startswith("/")
        else arg
        for arg in command
    ]


def _execute_stage(
    stage: Stage,
    workspace: isolation.Workspace,
    db: postgres.Database,
    config: Path | None,
    log: Path,
    observations: dict[str, Any],
) -> dict[str, Any]:
    work = workspace.path
    command = stage.resolve(work, db) if stage.resolve else stage.command
    readonly = list(stage.readonly)
    if stage.database:
        readonly.append(db.psql)
        if config:
            readonly.append(config)
    observations["commands"].append(
        {"stage": stage.name, "argv": _public_command(command, db)}
    )
    return _launch(workspace, command, log, readonly, db if stage.database else None)


@dataclass(frozen=True)
class ReleaseLoad:
    """A file-backed standard load. Its verifier must check the full archive, not the adapter fixture."""

    archive: Path
    digest: str
    verify: Callable[[Plan, postgres.Database], None]


def run_case(
    adapter: Adapter,
    server: postgres.Cluster,
    output: Path,
    *,
    inputs: tuple[fixtures.Dump, ...] | None = None,
    max_workspace_mib: int,
    observations: dict[str, Any] | None = None,
    probe: Callable[[Plan, postgres.Database], None] | None = None,
    profile: str,
    release: ReleaseLoad | None = None,
    timeout: int,
    workload: str,
) -> dict[str, dict[str, Any]]:
    """Run a single case, returning stage measurements only after independent verification."""
    output.mkdir(mode=0o700)
    measurements: dict[str, dict[str, Any]] = {}
    if observations is None:
        observations = {}
    observations.update(commands=[], measurements=measurements, verified=False)
    work = output / "work"
    work.mkdir(mode=0o700)
    with (
        server.cleanup(partial(shutil.rmtree, work), resource="Workspace"),
        server.database() as db,
        ExitStack() as stack,
    ):
        plan = adapter.plan(workload, profile, db.dsn)
        if inputs is not None:
            if [d.filename for d in inputs] != [d.filename for d in plan.inputs]:
                raise AdapterError("Fixture files differ from the planned workload")
            plan = replace(plan, inputs=inputs)
        config = None
        if plan.setup:
            config = output.resolve() / "config"
            config.mkdir(mode=0o700)
            stack.enter_context(
                server.cleanup(partial(shutil.rmtree, config), resource="Configuration")
            )
            with _retain_measurements("setup", measurements):
                plan.setup(config, db)
        workspace = isolation.Workspace(
            work, max_workspace_mib=max_workspace_mib, timeout=timeout
        )
        # Private writable siblings for XML, locks and cache markers. No reused decompression.
        if release is not None:
            if workload != "releases" or profile != "standard" or inputs or probe:
                raise AdapterError("Expected only a standard release archive")
            staged = workspace.path / plan.inputs[0].filename
            shutil.copyfile(release.archive, staged)
            if prepare.sha256(staged) != release.digest:
                raise VerificationError("Staged archive differs from the manifest")
        else:
            for dump in plan.inputs:
                (workspace.path / dump.filename).write_bytes(dump.payload)
        with server.measure(observations):
            for stage in plan.stages:
                log = output / f"{stage.name}.log"
                with _retain_measurements(stage.name, measurements):
                    result = _execute_stage(
                        stage, workspace, db, config, log, observations
                    )
                measurements[stage.name] = result
                observations["peak_workspace_bytes"] = max(
                    observations.get("peak_workspace_bytes", 0),
                    result["peak_workspace_bytes"],
                )
                status = result["status"]
                if status != "ok":
                    failure: type[_MeasuredError] = CaseError
                    if status in ("leaked-process", "isolation-error"):
                        failure, status = InfrastructureError, "isolation-error"
                    elif status in ("workspace-limit", "oom"):
                        status = "resource-limit"
                    elif status == "failed":
                        status = (
                            "sql-error"
                            if stage.name.startswith("create-")
                            else "execution-error"
                        )
                    raise failure(
                        f"{plan.tool} {stage.name}: {status} (see {log})",
                        measurements=measurements,
                        stage=stage.name,
                        status=status,
                    )
        with _retain_measurements("verification", measurements):
            observations["final_workspace_bytes"] = metrics._allocated_bytes(work)
            if release is not None:
                if (
                    staged.is_symlink()
                    or not staged.is_file()
                    or prepare.sha256(staged) != release.digest
                ):
                    raise VerificationError("Input changed during release load")
                release.verify(plan, db)
            else:
                for dump in plan.inputs:
                    path = workspace.path / dump.filename
                    if (
                        path.is_symlink()
                        or not path.is_file()
                        or path.stat().st_size != len(dump.payload)
                        or path.read_bytes() != dump.payload
                    ):
                        raise VerificationError(f"Input changed: {dump.filename}")
                if probe:
                    probe(plan, db)
                adapter.verify(plan, db)
            try:
                observations["database_bytes"] = int(
                    db.query("SELECT pg_database_size(current_database())")
                )
            except (RuntimeError, ValueError) as exc:
                raise VerificationError("Cannot measure loaded database") from exc
            observations["verified"] = True
    return measurements
