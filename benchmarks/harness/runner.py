"""One study per output directory. Nothing here provisions a machine or owns the source data."""

from __future__ import annotations

import fcntl
import hashlib
import os
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

from filelock import FileLock

from discogskit import detect_entity
from discogskit.decompress import ensure_xml

from . import dataset, environment, metrics, plan, validation
from .command import invocation
from .results import observations, read, run_fingerprint, save, summarize

ROOT = Path(__file__).resolve().parents[2]


def _revision() -> dict[str, str]:
    commit = os.environ.get("DISCOGSKIT_BENCH_COMMIT")
    if not commit:
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
    # A local study may include uncommitted work. Hash what will actually run, not just HEAD.
    digest = hashlib.sha256()
    for directory in (
        "src/discogskit",
        "benchmarks",
        "benchmarks/harness",
        "benchmarks/harness/comparison",
        "benchmarks/harness/gzip",
    ):
        pattern = "**/*.py" if directory.startswith("src/") else "*.py"
        for path in sorted((ROOT / directory).glob(pattern)):
            digest.update(str(path.relative_to(ROOT)).encode())
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    digest.update((ROOT / "uv.lock").read_bytes())
    source = digest.hexdigest()
    # The installed entry point can include a machine-specific interpreter path.
    digest.update(Path(sys.executable).with_name("discogskit").read_bytes())
    return {
        "commit": commit,
        "execution_sha256": digest.hexdigest(),
        "source_sha256": source,
    }


def _database(case: dict[str, Any]) -> str | None:
    if case["target"] != "postgresql":
        return None
    key = "DISCOGSKIT_BENCH_REMOTE_DSN" if case["remote"] else "DISCOGSKIT_BENCH_DSN"
    dsn = os.environ.get(key, "")
    if not dsn.startswith(("postgresql://", "postgres://")):
        raise ValueError(
            f"Set {key} to a PostgreSQL URL for {validation.DATABASE_NAME}"
        )
    return dsn


def _command(
    case: dict[str, Any],
    work: Path,
    paths: list[Path],
    schema: str | None,
    dsn: str | None,
) -> tuple[list[str], dict[str, str]]:
    command, env = invocation(
        case["target"], paths, work / "output", dsn or str(work / "output.db")
    )
    env["SQLITE_TMPDIR"] = str(work)
    if case["mode"] == "diagnostic":
        request = work / "request.json"
        save(
            request,
            {
                **case,
                "input": paths[0].name,
                "entity": detect_entity(paths[0].name),
                "schema": schema,
            },
        )
        env["DISCOGSKIT_BENCH_DIAGNOSTIC"] = "1"
        return [
            sys.executable,
            "-m",
            "benchmarks.harness.diagnostic",
            str(request),
        ], env
    if schema:
        command.extend(["--pg-schema", schema])
    for setting, value in case["settings"].items():
        if value != plan.defaults(case["target"])[setting]:
            command.extend(["--" + setting.replace("_", "-"), str(value)])
    return command, env


def _inspect(
    work: Path,
    case: dict[str, Any],
    files: list[dict[str, Any]],
    schema: str | None,
    dsn: str | None,
    deep: bool,
) -> dict[str, Any]:
    tables = {}
    size = 0
    for item in files:
        entity = item["entity"]
        checked = validation.inspect_output(
            work, case["target"], entity, schema, dsn, deep
        )
        if checked["tables"][entity]["rows"] != item["records"]:
            raise ValueError(f"Wrong {entity} count")
        # The SQLite size is the entire database, not just this entity.
        size = (
            checked["output_bytes"]
            if case["target"] == "sqlite"
            else size + checked["output_bytes"]
        )
        tables.update(checked["tables"])
    return {"output_bytes": size, "tables": tables}


def _one(
    case: dict[str, Any],
    execution: dict[str, Any],
    directory: Path,
    source: Path,
    files: list[dict[str, Any]],
    reference: dict[str, Any] | None,
    deadline: float,
) -> dict[str, Any]:
    start = time.monotonic()
    dsn = _database(case)
    result: dict[str, Any] = {
        "id": case["id"],
        "started": datetime.now(UTC).isoformat(),
    }
    with (
        TemporaryDirectory(prefix="study-", dir=directory) as tmp,
        validation.isolated_schema(dsn) as schema,
    ):
        work = Path(tmp)
        paths = []
        for item in files:
            # Only the compressed input is shared. A failed run can leave reusable XML behind.
            path = work / item["file"]
            path.symlink_to(source / item["file"])
            paths.append(path)
            if case["reuse_xml"]:
                ensure_xml(
                    path, path.with_suffix(""), case["settings"]["parse_workers"]
                ).release(remove_xml=False)
        command, env = _command(case, work, paths, schema, dsn)
        before = (
            validation.server_counters(
                dsn, checkpoint=os.environ.get("DISCOGSKIT_BENCH_DEDICATED") == "1"
            )
            if dsn
            else {}
        )
        result["cache"] = metrics.prepare_cache(execution["cache"])
        result["prepare_seconds"] = time.monotonic() - start
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Study deadline reached")
        result.update(
            metrics.measure(
                command,
                env,
                work,
                directory / "output.log",
                min(execution["timeout_seconds"], remaining),
                case["limits"],
            )
        )
        validate_start = time.monotonic()
        if dsn:
            after = validation.server_counters(dsn)
            result["database_counters"] = {
                k: v - before[k] for k, v in after.items() if v >= before[k]
            }
        if result["status"] == "ok":
            try:
                if case["mode"] == "diagnostic":
                    result["timings"] = read(work / "timings.json")
                result.update(
                    _inspect(work, case, files, schema, dsn, execution["deep"])
                )
                result["records_per_second"] = (
                    sum(item["records"] for item in files) / result["wall_seconds"]
                )
                result["xml_mib_per_second"] = (
                    sum(item["xml_bytes"] for item in files)
                    / 2**20
                    / result["wall_seconds"]
                )
                if reference is not None and reference["tables"] != result["tables"]:
                    result.update(
                        status="invalid",
                        error="Table counts, columns or content differ from reference",
                    )
                result["reference_id"] = reference["id"] if reference else case["id"]
            except TimeoutError:
                raise
            except (KeyError, OSError, ValueError, sqlite3.Error) as exc:
                result.update(
                    status="invalid", error=type(exc).__name__ if dsn else str(exc)
                )
        end = time.monotonic()
        result["validation_seconds"] = end - validate_start
    result["cleanup_seconds"] = time.monotonic() - end
    result["elapsed_seconds"] = time.monotonic() - start
    return result


@contextmanager
def _deadline(
    output: Path, max_seconds: int, start: float, resume: bool
) -> Generator[float, None, None]:
    """Charge the entire active session, including verification, uploads and unfinished work."""

    def expired(_signal: int, _frame: object) -> None:
        raise TimeoutError("Study deadline reached")

    path = output / "budget.json"
    spent = 0.0
    if resume:
        saved = read(path)
        spent = saved["elapsed_seconds"]
        if "active_since" in saved:
            # No clean exit (e.g. SIGKILL). There is no reliable stop time.
            spent += max(0.0, time.time() - saved["active_since"])
    deadline = start + max_seconds - spent
    save(
        path,
        {
            "active_since": time.time(),
            "elapsed_seconds": spent + time.monotonic() - start,
        },
    )
    previous = signal.signal(signal.SIGALRM, expired)
    try:
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError("Study deadline reached")
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield deadline
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        save(path, {"elapsed_seconds": spent + time.monotonic() - start})


def _upload(output: Path) -> None:
    hook = os.environ.get("DISCOGSKIT_BENCH_UPLOAD")
    if hook:
        subprocess.run([hook, str(output)], check=True, timeout=120)


def _execute(
    output: Path,
    source: Path,
    manifest: dict[str, Any],
    schedule: dict[str, Any],
    campaign: dict[str, Any],
    completed: dict[str, dict[str, Any]],
    deadline: float,
) -> bool:
    references: dict[str, dict[str, Any]] = {}
    files = [f for f in manifest["files"] if f["entity"] in schedule["entities"]]
    success = True
    baselines = {c["target"] for c in schedule["runs"] if c["baseline"]}
    for case in schedule["runs"]:
        directory = output / "runs" / case["id"]
        directory.mkdir(exist_ok=True, parents=True)
        result_path = directory / "result.json"
        target = case["target"]
        if case["id"] in completed:
            result = completed[case["id"]]
        elif target in baselines and target not in references and not case["baseline"]:
            print(
                f"{case['id']}: skipped {target}, no successful default for comparison",
                flush=True,
            )
            success = False
            continue
        else:
            print(
                f"{case['id']}/{len(schedule['runs'])} {target} {case['name']}",
                flush=True,
            )
            result = _one(
                case,
                schedule["execution"],
                directory,
                source,
                files,
                references.get(target),
                deadline,
            )
            result["dataset_id"] = campaign["dataset_id"]
            result["study_id"] = campaign["study_id"]
            result["run_sha256"] = run_fingerprint(case, schedule, campaign)
            save(result_path, result)
            _upload(output)
            print(f"  {result['status']}: {result['wall_seconds']:.2f}s", flush=True)
        if result["status"] == "ok":
            if case["baseline"] or target not in baselines:
                references.setdefault(target, result)
        else:
            success = False
    return success


@contextmanager
def checkout_lock() -> Generator[None, None, None]:
    """Keep studies in this checkout from contending even with distinct output paths."""
    with Path(__file__).open() as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another study is running") from exc
        yield


def run(
    output: Path, *, experiment: Path | None = None, source: Path | None = None
) -> bool:
    """Create a new study or resume by re-deriving and checking every immutable input."""
    start = time.monotonic()
    output = output.resolve()
    resume = experiment is None
    if resume:
        saved = read(output / "campaign.json")
        source = Path(saved["dataset"])
        experiment = Path(saved["experiment"])
        study_id = saved["study_id"]
    else:
        study_id = uuid4().hex
    assert source is not None and experiment is not None
    source = source.resolve()
    spec = plan.load(experiment)
    machine = environment.discover(output)
    machine["study_id"] = study_id
    manifest = dataset.read_manifest(source, verify=False)
    schedule = plan.build(
        spec, machine["cpus"], manifest, host_cpus=machine["cpus_logical"]
    )
    for case in schedule["runs"]:
        _database(case)
        if case["limits"] and sys.platform != "linux":
            raise ValueError("Resource limits require Linux")
        if case["limits"].keys() - {"affinity"} and not os.environ.get(
            "DISCOGSKIT_BENCH_CGROUP"
        ):
            raise ValueError("Resource limits require DISCOGSKIT_BENCH_CGROUP")
    with checkout_lock():
        if not resume:
            output.mkdir(parents=True, exist_ok=False)
        try:
            with FileLock(output / ".lock", timeout=0):
                return _run_locked(
                    output,
                    experiment,
                    source,
                    spec,
                    machine,
                    manifest,
                    schedule,
                    start,
                    resume,
                )
        finally:
            # Preflight (including the timed database probe) can fail before the
            # first study file is saved. Leave the path available for another run.
            if not resume and all(
                p.name in (".lock", "budget.json") for p in output.iterdir()
            ):
                (output / ".lock").unlink(missing_ok=True)
                (output / "budget.json").unlink(missing_ok=True)
                output.rmdir()


def _run_locked(
    output: Path,
    experiment: Path,
    source: Path,
    spec: dict[str, Any],
    machine: dict[str, Any],
    manifest: dict[str, Any],
    schedule: dict[str, Any],
    start: float,
    resume: bool,
) -> bool:
    with _deadline(
        output, schedule["execution"]["max_seconds"], start, resume
    ) as deadline:
        for warning in schedule["warnings"]:
            print("Warning:", warning, file=sys.stderr)
        servers = {}
        for case in schedule["runs"]:
            dsn = _database(case)
            role = "remote" if case["remote"] else "local"
            if dsn and role not in servers:
                servers[role] = validation.postgres_environment(dsn)
        machine["postgresql"] = servers
        machine["dedicated"] = os.environ.get("DISCOGSKIT_BENCH_DEDICATED") == "1"
        machine["cgroup"] = bool(os.environ.get("DISCOGSKIT_BENCH_CGROUP"))
        machine["defaults"] = {target: plan.defaults(target) for target in plan.TARGETS}
        campaign = {
            "dataset": str(source),
            "dataset_id": dataset.dataset_id(manifest),
            "environment_sha256": environment.fingerprint(machine),
            "experiment": str(experiment.resolve()),
            "revision": _revision(),
            "spec": spec,
            "study_id": machine["study_id"],
            "version": 3,
        }
        # The dataset comes first, so that resuming on other data says so.
        metadata = {
            "dataset": manifest,
            "campaign": campaign,
            "plan": schedule,
            "environment": machine,
        }
        for key, value in metadata.items():
            file = output / f"{key}.json"
            if resume:
                original = read(file)
                if key == "environment":
                    original = environment.identity(original)
                    value = environment.identity(value)
                if original != value:
                    raise ValueError(f"{key} changed; start a new study")
            else:
                save(file, value)
        completed = observations(output, campaign, schedule) if resume else {}
        # Save the immutable inputs first so even an interrupted scan can resume.
        dataset.verify_files(source, manifest)
        _upload(output)
        try:
            return _execute(
                output, source, manifest, schedule, campaign, completed, deadline
            )
        finally:
            summarize(output)
            _upload(output)
