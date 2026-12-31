"""Tests for benchmarks/harness/comparison/isolation.py: what a command run in its sandbox can reach and fill."""

import gzip
import json
import shutil
import socket
import subprocess
import sys
import threading
from concurrent.futures import Future
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any

import pytest

from benchmarks.ci import BenchmarkError
from benchmarks.harness import metrics, results
from benchmarks.harness.comparison import (
    adapters,
    discogskit,
    fixtures,
    isolation,
    postgres,
    prepare,
    runner,
    xml2db,
)
from tests.conftest import require_or_skip

# Exits 0 and writes what it could do to ``seen.json``; its arguments are a file it may read, one it may not and the
# port of a listener outside the sandbox.
_PROBE = """
import json, multiprocessing, os, socket, sys

def attempt(action):
    try:
        action()
    except OSError:
        return False
    return True

allowed, secret, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
with multiprocessing.get_context("spawn").Pool(1) as pool:
    workers = pool.map(abs, [-1])
seen = {
    "connect": attempt(lambda: socket.create_connection(("127.0.0.1", port), 2).close()),
    "environment": dict(os.environ),
    "read_allowed": attempt(lambda: open(allowed).read()),
    "read_secret": attempt(lambda: open(secret).read()),
    "workers": workers,
    "write_allowed": attempt(lambda: open(allowed, "a").write("changed")),
    "write_beside_work": attempt(lambda: open("../beside", "w").write("x")),
}
with open("seen.json", "w") as file:
    json.dump(seen, file)
"""


def _sandbox_available() -> bool:
    commands = {
        "darwin": [
            "/usr/bin/sandbox-exec",
            "-p",
            "(version 1)(allow default)",
            "/usr/bin/true",
        ],
        "linux": ["bwrap", "--unshare-all", "--ro-bind", "/", "/", "true"],
    }
    try:
        return (
            subprocess.run(
                commands[sys.platform], capture_output=True, check=False
            ).returncode
            == 0
        )
    except (FileNotFoundError, KeyError):
        return False


@pytest.fixture(scope="module")
def sandbox() -> None:
    if not _sandbox_available():
        require_or_skip("no usable sandbox-exec or bwrap", "DISCOGSKIT_REQUIRE_BWRAP")


needs_sandbox = pytest.mark.usefixtures("sandbox")


def run_python(
    tmp_path: Path, script: str, *args: str, readonly: tuple[Path, ...] = ()
) -> tuple[dict[str, Any], str]:
    log = tmp_path / "run.log"
    work = tmp_path / "work"
    work.mkdir(mode=0o700)
    workspace = isolation.Workspace(work, max_workspace_mib=1, timeout=20)
    result = workspace.run(
        [str(Path(sys.executable).resolve()), "-c", script, *args],
        log=log,
        readonly=[Path(sys.base_prefix), *readonly],
    )
    return result, log.read_text()


@needs_sandbox
def test_the_command_reaches_only_what_it_is_given(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not-for-the-command")
    allowed = tmp_path / "input"
    secret = tmp_path / "secret"
    allowed.write_text("input")
    secret.write_text("secret")

    with socket.create_server(("127.0.0.1", 0)) as listener:
        result, log = run_python(
            tmp_path,
            _PROBE,
            str(allowed),
            str(secret),
            str(listener.getsockname()[1]),
            readonly=(allowed,),
        )

    assert result["status"] == "ok", log
    seen = json.loads((tmp_path / "work" / "seen.json").read_text())
    environment = seen.pop("environment")
    assert seen == {
        "connect": False,
        "read_allowed": True,
        "read_secret": False,
        "workers": [1],
        "write_allowed": False,
        "write_beside_work": False,
    }
    assert "AWS_SECRET_ACCESS_KEY" not in environment
    assert environment["HOME"] == str((tmp_path / "work").resolve())
    assert allowed.read_text() == "input"


@needs_sandbox
def test_sandbox_launches_a_uv_virtual_environment(tmp_path: Path) -> None:
    uv = shutil.which("uv")
    if not uv:
        require_or_skip("uv is unavailable", "DISCOGSKIT_REQUIRE_BWRAP")
    tool = tmp_path.resolve() / "tool"
    venv = tool / "venv"
    prepare.execute(
        [
            uv,
            "venv",
            "--offline",
            "--no-project",
            "--python",
            str(Path(sys.executable).resolve()),
            str(venv),
        ],
        cwd=tmp_path,
        env=prepare._environment(tmp_path),
        timeout=10,
    )
    work = tmp_path / "work"
    work.mkdir()
    log = tmp_path / "run.log"
    workspace = isolation.Workspace(work, max_workspace_mib=1, timeout=10)
    result = workspace.run(
        [str(venv / "bin/python"), "-I", "-c", "import sys; print(sys.prefix)"],
        log=log,
        readonly=[tool, Path(sys.base_prefix)],
    )
    assert result["status"] == "ok", log.read_text()
    assert log.read_text().strip() == str(venv)


@needs_sandbox
def test_no_file_grows_beyond_the_limit(tmp_path: Path) -> None:
    result, _ = run_python(tmp_path, "open('big', 'wb').write(bytes(2 * 1024**2))")

    assert result["status"] == "failed"
    assert (tmp_path / "work" / "big").stat().st_size <= 1024**2


@needs_sandbox
def test_a_workspace_beyond_the_limit_ends_the_run(tmp_path: Path) -> None:
    script = """
import time
for name in "abc":
    with open(name, "wb") as file:
        file.write(bytes(512 * 1024))
time.sleep(60)
"""

    result, _ = run_python(tmp_path, script)

    assert result["status"] == "workspace-limit"
    assert result["peak_workspace_bytes"] > 1024**2


@pytest.mark.parametrize("readonly", [".", "work"])
def test_read_only_paths_must_be_apart_from_the_work_directory(
    tmp_path: Path, readonly: str
) -> None:
    work = tmp_path / "work"
    work.mkdir()

    workspace = isolation.Workspace(work, max_workspace_mib=1, timeout=20)
    with pytest.raises(BenchmarkError, match="overlaps"):
        workspace.run(
            ["/usr/bin/true"],
            log=tmp_path / "run.log",
            readonly=[tmp_path / readonly],
        )


@needs_sandbox
def test_stages_share_files_and_storage_but_cannot_resume_a_failed_case(
    tmp_path: Path,
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    case = isolation.Workspace(work, max_workspace_mib=1, timeout=10)

    def stage(name: str, script: str) -> str:
        return case.run(
            [str(Path(sys.executable).resolve()), "-c", script],
            log=tmp_path / name,
            readonly=[Path(sys.base_prefix)],
        )["status"]

    assert stage("export", "open('first', 'wb').write(b'a' * 700000)") == "ok"
    with pytest.raises(BenchmarkError, match="isn't empty"):
        isolation.Workspace(work, max_workspace_mib=1, timeout=10)
    assert (
        stage("import", "open('second', 'wb').write(open('first','rb').read())")
        == "workspace-limit"
    )
    with pytest.raises(BenchmarkError, match="failed case"):
        stage("index", "open('continued', 'w').close()")
    assert not (work / "continued").exists()


@needs_sandbox
def test_stages_share_a_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    case = isolation.Workspace(work, max_workspace_mib=1, timeout=10)
    assert (
        case.run(["/usr/bin/true"], log=tmp_path / "first", readonly=[])["status"]
        == "ok"
    )
    now = isolation.time.monotonic()
    monkeypatch.setattr(isolation.time, "monotonic", lambda: now + 11)
    with pytest.raises(BenchmarkError, match="timeout"):
        case.run(["/usr/bin/true"], log=tmp_path / "second", readonly=[])


@pytest.fixture(scope="module")
def pg_bin() -> Path:
    binary = shutil.which("postgres")
    if not binary or not subprocess.check_output(
        [binary, "--version"], env={"LC_ALL": "C"}, timeout=5
    ).startswith(b"postgres (PostgreSQL) 18."):
        require_or_skip("needs native PostgreSQL 18 on PATH", "DISCOGSKIT_REQUIRE_PG18")
    return Path(binary).resolve().parent


# Run inside the actual sandbox. A missing socket permission must not look like a rejected login.
_ACCESS = """
import json, socket, sys
from pathlib import Path
import psycopg

dsn, data, other, port = sys.argv[1:]
if sys.platform == "darwin":
    # A psycopg wheel can mask a missing native runtime. Exercise the lookup
    # that the pure-Python distribution uses, even with a bundled libpq.
    import ctypes, subprocess
    libdir = subprocess.check_output(["pg_config", "--libdir"], text=True).strip()
    assert ctypes.CDLL(str(Path(libdir) / "libpq.dylib")).PQlibVersion() > 0
def blocked(action):
    try:
        action()
    except OSError:
        return True
    return False

def denied(statement):
    try:
        conn.execute(statement)
    except psycopg.errors.InsufficientPrivilege:
        return True
    return False

def rejected(reason, **kwargs):
    try:
        with psycopg.connect(dsn, connect_timeout=2, **kwargs):
            return False
    except psycopg.OperationalError as exc:
        if reason not in str(exc):
            raise
        return True

def unix():
    with socket.socket(socket.AF_UNIX) as s:
        s.connect(other)

with psycopg.connect(dsn, autocommit=True, connect_timeout=2) as conn:
    row = conn.execute("SELECT current_user, current_schema(), current_setting('listen_addresses'), "
                       "current_setting('is_superuser'), inet_server_addr()").fetchone()
    print(json.dumps({
        "identity": row,
        "create_role_blocked": denied("CREATE ROLE forbidden"),
        "create_db_blocked": denied("CREATE DATABASE forbidden"),
        "admin_blocked": rejected('password authentication failed for user "controller"', user="controller"),
        "other_database_blocked": rejected("no pg_hba.conf entry", dbname="postgres"),
        "wrong_password_rejected": rejected("password authentication failed", password="not-the-loader-password"),
        "read_data_blocked": blocked(lambda: Path(data).read_text()),
        "other_socket_blocked": blocked(unix),
        "tcp_blocked": blocked(lambda: socket.create_connection(("127.0.0.1", int(port)), 1).close()),
    }))
"""


def _checkout_python_paths() -> tuple[Path, Path]:
    # uv may point .venv/bin/python at a minor-version directory alias. Bubblewrap
    # needs that spelling as well as the patch-version path reported by Python.
    base = Path(sys.base_prefix)
    python = Path(sys.executable)
    if python.is_symlink():
        alias = (python.parent / python.readlink()).parent.parent
        if alias.resolve() == base.resolve():
            base = alias
    return Path(sys.prefix), base


@needs_sandbox
def test_database_stage_can_reach_only_the_loader_and_private_socket(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setenv("PGSERVICE", "unconfigured")
    monkeypatch.setenv("PGPORT", "1")
    root = tmp_path / "cluster"
    root.mkdir()
    with (
        postgres.cluster(root, binaries=pg_bin, max_cluster_mib=256) as server,
        server.database() as db,
        socket.socket(socket.AF_UNIX) as other,
        socket.create_server(("127.0.0.1", 0)) as listener,
    ):
        other_path = db.socket.with_name("other")
        other.bind(str(other_path))
        other.listen()
        data = next(root.glob("pg-*/data/PG_VERSION"))
        assert data.read_text().strip() == "18"
        work = tmp_path / "work"
        work.mkdir()
        case = isolation.Workspace(work, max_workspace_mib=8, timeout=15)
        python = str(Path(sys.executable).absolute())
        paths = list(_checkout_python_paths())
        log = tmp_path / "export.log"
        first = case.run(
            [
                python,
                "-I",
                "-c",
                (
                    "import socket, sys; s = socket.socket(socket.AF_UNIX); "
                    "print(s.connect_ex(sys.argv[1]) != 0)"
                ),
                str(db.socket),
            ],
            log=log,
            readonly=paths,
        )
        assert first["status"] == "ok" and log.read_text().strip() == "True", (
            log.read_text()
        )
        log = tmp_path / "import.log"
        second = case.run(
            [
                python,
                "-I",
                "-c",
                _ACCESS,
                db.dsn,
                str(data),
                str(other_path),
                str(listener.getsockname()[1]),
            ],
            database=db,
            log=log,
            readonly=paths,
        )
        assert second["status"] == "ok", log.read_text()
        assert json.loads(log.read_text()) == {
            "admin_blocked": True,
            "create_db_blocked": True,
            "create_role_blocked": True,
            "identity": [db.user, "public", "", "off", None],
            "other_database_blocked": True,
            "other_socket_blocked": True,
            "read_data_blocked": True,
            "tcp_blocked": True,
            "wrong_password_rejected": True,
        }
    assert not db.socket.parent.exists()
    assert not any(root.iterdir())


@needs_sandbox
def test_private_server_resets_database_and_role_and_cleans_up_on_interrupt(
    tmp_path: Path, pg_bin: Path
) -> None:
    root = tmp_path / "cluster"
    root.mkdir()

    def sql(db: postgres.Database, statement: str, *, stale: bool = False) -> str:
        with TemporaryDirectory(dir=tmp_path) as work:
            case = isolation.Workspace(Path(work), max_workspace_mib=8, timeout=10)
            log = tmp_path / "psql.log"
            # On macOS the Homebrew client loads libraries from other formulae in the Cellar.
            paths = [pg_bin.parent]
            if "Cellar" in pg_bin.parts:
                paths.append(
                    next(path for path in pg_bin.parents if path.name == "Cellar")
                )
            result = case.run(
                [
                    str(db.psql),
                    "-XAtw",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-d",
                    db.dsn,
                    "-c",
                    statement,
                ],
                database=db,
                log=log,
                readonly=paths,
            )
            text = log.read_text().strip()
            if stale:
                assert result["status"] == "failed", text
                assert f'password authentication failed for user "{db.user}"' in text
            else:
                assert result["status"] == "ok", text
            return text

    with (
        pytest.raises(KeyboardInterrupt),
        postgres.cluster(root, binaries=pg_bin, max_cluster_mib=256) as server,
    ):
        assert server.inventory["settings"]["server_version"].startswith("18.")
        with (
            pytest.raises(ValueError, match="failed stage"),
            server.database() as first,
        ):
            sql(
                first,
                "CREATE TABLE artists(id int PRIMARY KEY); INSERT INTO artists VALUES (42); "
                "ALTER ROLE CURRENT_USER SET search_path = pg_catalog",
            )
            assert sql(first, "SELECT id FROM public.artists") == "42"
            raise ValueError("failed stage")
        with server.database() as second:
            sql(first, "SELECT 1", stale=True)
            assert (
                sql(
                    second,
                    "SELECT current_schema(), to_regclass('public.artists') IS NULL",
                )
                == "public|t"
            )
            raise KeyboardInterrupt
    assert not second.socket.parent.exists()
    assert not any(root.iterdir())


@needs_sandbox
def test_incompatible_help_is_local_but_failed_isolation_stops_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Replay two help transcripts through the sandbox, without requiring historical packages in CI.
    tools = ["discogskit-previous", "discogskit-main"]
    installed = tmp_path / "installed"
    for tool, text in zip(
        tools,
        [
            "Unrecognized usage",
            "Usage: discogskit load [OPTIONS] PATHS...\n  --dsn TEXT\n  --help",
        ],
        strict=True,
    ):
        executable = installed / tool / "venv/bin/discogskit"
        executable.parent.mkdir(parents=True)
        executable.write_text(f"#!/bin/bash\nprintf '%s\\n' '{text}'\n")
        executable.chmod(0o700)
    selection = {
        "tools": tools,
        "sources": {
            tools[0]: {"commit": "a" * 40, "ref": "v0.1.0"},
            tools[1]: {"commit": "b" * 40, "ref": "main"},
        },
    }
    (tmp_path / prepare.MARKER).touch()
    results.save(tmp_path / "sources.json", selection)
    results.save(tmp_path / "pins.json", selection | {"runtime": prepare.runtime()})
    results.save(
        tmp_path / "plan.json",
        {
            "spec": {
                "tools": tools,
                "execution": {"timeout_seconds": 10, "max_workspace_mib": 4},
            }
        },
    )
    results.save(
        tmp_path / "tools.json",
        {
            "installed_sha256": prepare.tree_hash(installed),
            **{
                f"{name}_sha256": prepare.sha256(tmp_path / f"{name}.json")
                for name in ("plan", "pins", "sources")
            },
        },
    )
    found = adapters.discover(tmp_path, tools)
    assert list(found.failures) == [tools[0]]
    assert "Unrecognized" in found.failures[tools[0]]
    assert list(found.adapters) == [tools[1]]
    # The sandbox command itself exits nonzero, before the client starts.
    monkeypatch.setattr(isolation, "_SANDBOX_EXEC", "/usr/bin/false")
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/false")
    with pytest.raises(BenchmarkError, match="isolation failed"):
        adapters.discover(tmp_path, tools)


class _TwoStages(discogskit.Discogskit):
    def plan(self, workload: str, profile: str, dsn: str) -> adapters.Plan:
        plan = super().plan(workload, profile, dsn)
        first = adapters.Stage(("/usr/bin/true",), False, "export", ())
        second = adapters.Stage(("/bin/bash", "-c", "exit 42"), True, "import", ())
        return replace(plan, stages=(first, second))


@needs_sandbox
def test_script_error_stops_before_the_next_statement_and_retains_evidence(
    tmp_path: Path, pg_bin: Path
) -> None:
    script = tmp_path / "upstream.sql"
    script.write_text("SELECT 1 / 0;\nSELECT 'reached final statement';\n")

    class Script(discogskit.Discogskit):
        def plan(self, workload: str, profile: str, dsn: str) -> adapters.Plan:
            stage = adapters.Stage(
                command=(),
                database=True,
                name="create-tables",
                readonly=(script,),
                resolve=lambda work, db: xml2db.Xml2db._sql_command(script, work, db),
            )
            return replace(super().plan(workload, profile, dsn), stages=(stage,))

    output = tmp_path / "case"
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        pytest.raises(adapters.CaseError) as caught,
    ):
        adapters.run_case(
            Script(Path("/usr/bin/true"), frozenset(), (), "script"),
            server,
            output,
            max_workspace_mib=8,
            profile="standard",
            timeout=10,
            workload="artists",
        )
    assert caught.value.status == "sql-error"
    assert caught.value.measurements["create-tables"]["returncode"] == 3
    log = (output / "create-tables.log").read_text()
    assert "division by zero" in log and "reached final statement" not in log


@needs_sandbox
def test_deadline_between_stages_preserves_export_without_fabricating_import(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = _TwoStages(Path("/usr/bin/true"), frozenset(), (), "two-stage")
    output = tmp_path / "case"

    # Advance only the workspace clock, once the first command has actually finished.
    def clock() -> float:
        return 11.0 if (output / "export.log").exists() else 0.0

    monkeypatch.setattr(isolation, "time", SimpleNamespace(monotonic=clock))
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        pytest.raises(adapters.CaseError) as caught,
    ):
        adapters.run_case(
            adapter,
            server,
            output,
            max_workspace_mib=8,
            profile="standard",
            timeout=10,
            workload="artists",
        )
    error = caught.value
    assert (error.stage, error.status) == ("import", "timeout")
    assert isinstance(error.__cause__, isolation.CaseTimeout)
    assert list(error.measurements) == ["export"]
    assert error.measurements["export"]["returncode"] == 0
    assert not (output / "import.log").exists()


@needs_sandbox
@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (subprocess.TimeoutExpired("psql", 15), adapters.CaseError),
        (PermissionError("cannot launch psql"), adapters.InfrastructureError),
        (KeyboardInterrupt(), KeyboardInterrupt),
    ],
    ids=["timeout", "infrastructure", "interrupt"],
)
def test_verification_exception_preserves_completed_load_or_interrupt(
    tmp_path: Path,
    pg_bin: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: BaseException,
    expected: type[BaseException],
) -> None:
    adapter = discogskit.Discogskit(Path("/usr/bin/true"), frozenset(), (), "empty")

    def fail_query(self: postgres.Database, statement: str) -> str:
        raise failure

    monkeypatch.setattr(postgres.Database, "query", fail_query)
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        pytest.raises(expected) as caught,
    ):
        adapters.run_case(
            adapter,
            server,
            tmp_path / "case",
            max_workspace_mib=8,
            profile="standard",
            timeout=10,
            workload="artists",
        )
    error = caught.value
    if isinstance(failure, KeyboardInterrupt):
        assert error is failure
        return
    assert isinstance(error, (adapters.CaseError, adapters.InfrastructureError))
    assert error.__cause__ is failure
    assert error.stage == "verification"
    assert error.status == (
        "timeout"
        if isinstance(failure, subprocess.TimeoutExpired)
        else "infrastructure-error"
    )
    assert error.measurements["load"]["returncode"] == 0
    assert error.measurements["load"]["wall_seconds"] > 0


@needs_sandbox
def test_failed_stage_retains_both_measurements_even_if_workspace_cleanup_fails(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = _TwoStages(Path("/usr/bin/true"), frozenset(), (), "two-stage")
    output = tmp_path / "case"
    remove = shutil.rmtree

    def fail_workspace(path: Path, *args: Any, **kwargs: Any) -> None:
        if path == output / "work":
            raise PermissionError("cannot remove work")
        remove(path, *args, **kwargs)

    with postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server:
        with (
            monkeypatch.context() as patch,
            pytest.raises(adapters.CaseError) as caught,
        ):
            patch.setattr(shutil, "rmtree", fail_workspace)
            adapters.run_case(
                adapter,
                server,
                output,
                max_workspace_mib=8,
                profile="standard",
                timeout=10,
                workload="artists",
            )
        error = caught.value
        assert (error.stage, error.status) == ("import", "execution-error")
        assert error.measurements["export"]["returncode"] == 0
        assert error.measurements["import"]["returncode"] == 42
        assert "Workspace cleanup failed: cannot remove work" in error.__notes__
        assert isinstance(server.cleanup_errors[0], PermissionError)
        with pytest.raises(BenchmarkError, match="failed cleanup"), server.database():
            pytest.fail("A dirty workspace must stop the experiment")


@needs_sandbox
def test_zero_exit_without_tables_retains_load_metrics(
    tmp_path: Path, pg_bin: Path
) -> None:
    adapter = discogskit.Discogskit(Path("/usr/bin/true"), frozenset(), (), "empty")
    with postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server:
        with pytest.raises(adapters.CaseError) as caught:
            adapters.run_case(
                adapter,
                server,
                tmp_path / "empty",
                max_workspace_mib=8,
                profile="standard",
                timeout=10,
                workload="artists",
            )
        error = caught.value
        assert (error.stage, error.status) == ("verification", "verification-error")
        assert isinstance(error.__cause__, adapters.VerificationError)
        assert error.measurements["load"]["returncode"] == 0
        assert error.measurements["load"]["wall_seconds"] > 0


@needs_sandbox
def test_load_from_a_private_gzip_creates_real_foreign_keys(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The checkout's editable install also needs its source. A prepared wheel does not.
    adapter = discogskit.Discogskit(
        executable=Path(sys.prefix) / "bin/discogskit",
        options=frozenset({"--fk"}),
        readonly=(*_checkout_python_paths(), Path(__file__).parents[1] / "src"),
        tool="discogskit-main",
    )
    monkeypatch.setenv("PGSERVICE", "unconfigured")
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    output = tmp_path / "case"
    observations: dict[str, Any] = {}
    with postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server:
        measurements = adapters.run_case(
            adapter,
            server,
            output,
            max_workspace_mib=32,
            observations=observations,
            profile="foreign-keys",
            timeout=45,
            workload="complete",
        )
        assert measurements["load"]["diagnostics"]["leftover_processes"] == 0
        assert observations["database_bytes"] > 0
        assert observations["wall_seconds"] >= measurements["load"]["wall_seconds"] > 0
        assert (
            observations["peak_workspace_bytes"]
            >= observations["final_workspace_bytes"]
            > 0
        )
        serialized = json.dumps(observations)
        assert "postgresql://" not in serialized and str(tmp_path) not in serialized
        assert "loader_" not in serialized and str(sys.prefix) not in serialized
        # A later case must not see any data or credentials from the first.
        with server.database() as db:
            assert db.query("SELECT to_regclass('public.artists') IS NULL") == "t"
    assert sorted(path.name for path in output.iterdir()) == ["load.log"]


@needs_sandbox
def test_qualification_checks_closed_inputs_before_dropping_the_database(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only replace discovery of the installation. Exercise the checkout's actual CLI and PostgreSQL.
    tool = "discogskit-main"
    adapter = discogskit.Discogskit(
        executable=Path(sys.prefix) / "bin/discogskit",
        options=frozenset({"--fk"}),
        readonly=(*_checkout_python_paths(), Path(__file__).parents[1] / "src"),
        tool=tool,
    )
    tools = tmp_path / "tools"
    upstream = tools / "installed/xml2db/source/tests/fixtures"
    upstream.mkdir(parents=True)
    (tools / prepare.MARKER).touch()
    results.save(
        tools / "pins.json",
        {"runtime": {}, "sources": {tool: {"ref": "checkout"}}, "tools": [tool]},
    )
    results.save(tools / "tools.json", {"entries": {}})
    monkeypatch.setattr(prepare, "verify", lambda _: ({}, {}))
    monkeypatch.setattr(
        adapters, "discover", lambda *a, **kw: adapters.Discovery({tool: adapter}, {})
    )
    for dump in fixtures.inputs("complete"):
        (tmp_path / dump.filename).write_bytes(dump.payload)
        (upstream / dump.filename.removesuffix(".gz")).write_bytes(
            gzip.decompress(dump.payload)
        )
    spec = tmp_path / "closed.json"
    results.save(
        spec,
        {
            "tools": [tool],
            "workloads": ["complete"],
            "profiles": ["foreign-keys"],
            "execution": {
                "max_cluster_mib": 512,
                "max_workspace_mib": 64,
                "max_runs": 3,
                "max_seconds": 180,
                "timeout_seconds": 45,
                "max_gz_mib": 1,
                "max_xml_mib": 1,
            },
        },
    )
    output = tmp_path / "qualification"
    assert runner.compare(spec, tools, output, binaries=pg_bin, qualify=tmp_path)
    (group,) = results.read(output / "qualification.json")["groups"]
    assert group["eligibility"] == "qualified"
    coverage = results.read(output / "coverage.json")
    by_sample = dict(zip(group["corpora"], group["cases"], strict=True))
    assert set(by_sample) == {"ordinary", "unusual", "dangling"}
    unusual = coverage[by_sample["unusual"]]
    assert unusual["releases.unknown.@custom"]["status"] == "unverified"
    assert unusual["releases.title"]["expected"] == 3
    assert unusual["releases.title"]["status"] == "preserved"
    assert (
        coverage[by_sample["dangling"]]["releases.artists.id"]["status"] == "preserved"
    )
    assert results.read(output / "runs" / by_sample["ordinary"] / "inspection.json")[
        "foreign_keys"
    ]


def test_load_verification_rejects_wrong_ids_and_wrong_profiles(
    tmp_path: Path, pg_bin: Path
) -> None:
    adapter = discogskit.Discogskit(
        executable=Path(sys.prefix) / "bin/discogskit",
        options=frozenset({"--pg-unlogged"}),
        readonly=(),
        tool="discogskit-stable",
    )
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        server.database() as db,
    ):
        standard = adapter.plan("artists", "standard", db.dsn)
        db.query(
            "CREATE TABLE artists(id int PRIMARY KEY); INSERT INTO artists VALUES (11), (13)"
        )
        with pytest.raises(adapters.VerificationError, match="artists"):
            adapter.verify(standard, db)
        db.query("UPDATE artists SET id = 12 WHERE id = 13")
        with pytest.raises(adapters.VerificationError, match="persistence"):
            adapter.verify(adapter.plan("artists", "unlogged", db.dsn), db)
        db.query("CREATE TABLE artist_aliases(artist_id int REFERENCES artists(id))")
        with pytest.raises(adapters.VerificationError, match="foreign keys"):
            adapter.verify(standard, db)


def test_foreign_keys_must_cover_every_root_and_be_enforced_and_validated(
    tmp_path: Path, pg_bin: Path
) -> None:
    adapter = discogskit.Discogskit(
        Path(sys.prefix) / "bin/discogskit",
        frozenset({"--fk", "--pg-unlogged"}),
        (),
        "discogskit-main",
    )
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        server.database() as db,
    ):
        plan = adapter.plan("complete", "foreign-keys", db.dsn)
        db.query("""
            CREATE TABLE artists(id int PRIMARY KEY);
            CREATE TABLE labels(id int PRIMARY KEY);
            CREATE TABLE masters(id int PRIMARY KEY);
            CREATE TABLE releases(id int PRIMARY KEY);
            INSERT INTO artists VALUES (11), (12);
            INSERT INTO labels VALUES (21), (22);
            INSERT INTO masters VALUES (31);
            INSERT INTO releases VALUES (41);
            CREATE TABLE artist_aliases(artist_id int);
            ALTER TABLE artist_aliases ADD CONSTRAINT link FOREIGN KEY (artist_id)
                REFERENCES artists(id) NOT VALID
        """)
        with pytest.raises(adapters.VerificationError, match="Unexpected foreign keys"):
            adapter.verify(adapter.plan("complete", "standard", db.dsn), db)
        with pytest.raises(adapters.VerificationError, match="to artists"):
            adapter.verify(plan, db)
        db.query("ALTER TABLE artist_aliases VALIDATE CONSTRAINT link")
        with pytest.raises(adapters.VerificationError, match="to labels"):
            adapter.verify(plan, db)
        db.query("""
            CREATE TABLE label_sublabels(label_id int REFERENCES labels(id));
            CREATE TABLE master_artists(master_id int REFERENCES masters(id));
            CREATE TABLE release_tracks(release_id int REFERENCES releases(id) NOT ENFORCED)
        """)
        with pytest.raises(adapters.VerificationError, match="to releases"):
            adapter.verify(plan, db)
    with (
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        server.database() as db,
    ):
        db.query("""
            CREATE UNLOGGED TABLE artists(id int PRIMARY KEY);
            INSERT INTO artists VALUES (11), (12);
            CREATE UNLOGGED TABLE artist_aliases(artist_id int);
            ALTER TABLE artist_aliases ADD FOREIGN KEY (artist_id) REFERENCES artists(id) NOT VALID
        """)
        with pytest.raises(adapters.VerificationError, match="Unexpected foreign keys"):
            adapter.verify(adapter.plan("artists", "unlogged", db.dsn), db)


def test_cluster_rejects_an_insufficient_storage_budget(
    tmp_path: Path, pg_bin: Path
) -> None:
    with (
        pytest.raises(BenchmarkError, match="storage limit"),
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=1),
    ):
        pytest.fail("an oversized cluster must not start")
    assert not any(tmp_path.iterdir())


def test_cleanup_error_does_not_replace_the_stage_failure(
    tmp_path: Path, pg_bin: Path
) -> None:
    with postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server:
        with (
            pytest.raises(ValueError, match="import failed") as caught,
            server.database() as db,
        ):
            # Leave a real dependency outside the disposable database so DROP ROLE fails.
            server._sql("postgres", f"GRANT CREATE ON SCHEMA public TO {db.user}")
            raise ValueError("import failed")
        assert len(server.cleanup_errors) == 1
        assert db.user in str(server.cleanup_errors[0])
        assert str(server.cleanup_errors[0]) in caught.value.__notes__[0]
        with pytest.raises(BenchmarkError, match="failed cleanup"), server.database():
            pytest.fail("a dirty cluster must not accept another case")
    assert not any(tmp_path.iterdir())


def test_interruption_after_monitor_submission_stops_worker_and_server(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workers: list[Future[None]] = []
    allocated = metrics._allocated_bytes
    supervisor = threading.current_thread()
    samples = 0

    def bounded_sample(path: Path) -> int:
        # A regression would leave shutdown waiting for the worker forever.
        nonlocal samples
        if threading.current_thread() is not supervisor:
            samples += 1
            if samples == 5:
                raise TimeoutError("monitor still running after interruption")
        return allocated(path)

    def interrupt(worker: Future[None], callback: object) -> None:
        workers.append(worker)
        raise KeyboardInterrupt

    monkeypatch.setattr(metrics, "_allocated_bytes", bounded_sample)
    monkeypatch.setattr(Future, "add_done_callback", interrupt)
    with (
        pytest.raises(KeyboardInterrupt),
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256),
    ):
        pytest.fail("startup was interrupted")
    (worker,) = workers
    assert worker.done() and worker.exception() is None
    assert not any(tmp_path.iterdir())


@pytest.mark.parametrize("client_failure", [False, True], ids=["status", "exception"])
@pytest.mark.parametrize("overflow", [True, False], ids=["overflow", "scan-error"])
def test_storage_monitor_stops_live_server_and_prevents_cleanup_sql(
    tmp_path: Path,
    pg_bin: Path,
    monkeypatch: pytest.MonkeyPatch,
    overflow: bool,
    client_failure: bool,
) -> None:
    # Change just the filesystem reading, after startup. Never fill the actual disk.
    active = threading.Event()
    allocated = metrics._allocated_bytes

    def sample(path: Path) -> int:
        if not active.is_set():
            return allocated(path)
        if overflow:
            return 256 * 1024**2 + 1
        raise OSError("cannot sample cluster")

    monkeypatch.setattr(metrics, "_allocated_bytes", sample)
    expected = postgres.StorageLimit if overflow else BenchmarkError
    reason = (
        "storage limit" if overflow else "storage monitor failed: cannot sample cluster"
    )
    with (
        pytest.raises(expected, match=reason) as cluster_error,
        postgres.cluster(tmp_path, binaries=pg_bin, max_cluster_mib=256) as server,
        pytest.raises(expected, match=reason) as case_error,
        server.database() as db,
    ):
        active.set()
        server._server.wait(timeout=5)
        if client_failure:
            raise ConnectionError("client lost its connection")
    assert cluster_error.value is case_error.value
    if client_failure:
        assert isinstance(case_error.value.__context__, ConnectionError)
    else:
        assert case_error.value.__context__ is None
    if not overflow:
        assert isinstance(case_error.value.__cause__, OSError)
    assert not server.cleanup_errors
    assert not db.socket.parent.exists()
    assert not any(tmp_path.iterdir())
