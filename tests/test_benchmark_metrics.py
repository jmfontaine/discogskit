"""Tests for benchmarks/harness: what a measured run leaves behind, logs and refuses to do."""

import os
import sys
from pathlib import Path
from typing import Any

import psutil
import pytest

from benchmarks.ci import BenchmarkError
from benchmarks.harness import environment, metrics

PASSWORD = "s3cr3t-p4ss"


def measure(
    tmp_path: Path,
    script: str,
    *,
    env: dict[str, str] | None = None,
    limits: dict[str, int] | None = None,
    timeout: float = 30,
) -> tuple[dict[str, Any], str]:
    log = tmp_path / "run.log"
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    result = metrics.measure(
        [sys.executable, "-c", script],
        {**os.environ, **(env or {})},
        work,
        log,
        timeout,
        limits or {},
    )
    return result, log.read_text()


@pytest.mark.parametrize(
    "printed",
    [
        "postgresql://user:{}@localhost/db",
        "host=localhost password={} dbname=db",
        "authentication failed for {}",
    ],
)
def test_log_never_holds_the_dsn_password(tmp_path: Path, printed: str) -> None:
    result, log = measure(
        tmp_path,
        f"import sys; print({printed.format(PASSWORD)!r}, file=sys.stderr); sys.exit(3)",
        env={"DATABASE_URL": f"postgresql://user:{PASSWORD}@localhost/db"},
    )

    assert (result["status"], result["returncode"]) == ("failed", 3)
    assert PASSWORD not in log
    assert "***" in log


def test_log_is_bounded_and_keeps_the_end(tmp_path: Path) -> None:
    result, log = measure(
        tmp_path, "for i in range(40_000): print(i, 'x' * 100)\nprint('the end')"
    )

    assert result["diagnostics"]["output_truncated"]
    assert len(log) < 2 * 1024 * 1024
    assert log.startswith("0 x")
    assert log.endswith("the end\n")


def _assert_exited(pid: int) -> None:
    # The system can reap the process even while status() is reading it.
    try:
        status = psutil.Process(pid).status()
    except psutil.NoSuchProcess:
        return
    assert status == psutil.STATUS_ZOMBIE


def test_timeout_kills_the_grandchildren_too(tmp_path: Path) -> None:
    pid_file = tmp_path / "grandchild.pid"
    script = f"""
import pathlib, subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
pathlib.Path({str(pid_file)!r}).write_text(str(child.pid))
time.sleep(60)
"""

    result, _ = measure(tmp_path, script, timeout=1)

    assert result["status"] == "timeout"
    assert 1 <= result["wall_seconds"] < 30
    _assert_exited(int(pid_file.read_text()))


def test_a_process_that_outlives_the_run_is_killed(tmp_path: Path) -> None:
    pid_file = tmp_path / "orphan.pid"
    script = f"""
import pathlib, subprocess, sys
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
pathlib.Path({str(pid_file)!r}).write_text(str(child.pid))
child.returncode = 0
"""

    result, _ = measure(tmp_path, script)

    assert result["status"] == "ok"
    _assert_exited(int(pid_file.read_text()))


@pytest.mark.parametrize(
    "limits", [{"memory_mib": 64}, {"cpu_percent": 50}, {"gpu": 1}, {"affinity": 0}]
)
def test_a_limit_that_cannot_be_enforced_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, limits: dict[str, int]
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    ran = tmp_path / "ran"

    with pytest.raises(BenchmarkError):
        measure(tmp_path, f"open({str(ran)!r}, 'w')", limits=limits)

    assert not ran.exists()


def test_cache_is_only_dropped_on_a_dedicated_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_DEDICATED", raising=False)

    assert metrics.prepare_cache("auto") == "natural"
    with pytest.raises(BenchmarkError):
        metrics.prepare_cache("cold")


def test_identity_ignores_what_changes_between_runs(tmp_path: Path) -> None:
    env = environment.discover(tmp_path / "not-created-yet")

    later = {**env, "available_bytes": 0, "disk_free_bytes": 0}

    assert environment.identity(later) == environment.identity(env)
    assert environment.identity({**env, "cpus": 0}) != environment.identity(env)
