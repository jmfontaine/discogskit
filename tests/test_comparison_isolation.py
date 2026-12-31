"""Tests for benchmarks/harness/comparison/isolation.py: what a command run in its sandbox can reach and fill."""

import json
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from benchmarks.ci import BenchmarkError
from benchmarks.harness.comparison import isolation, prepare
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
    result = isolation.run(
        [str(Path(sys.executable).resolve()), "-c", script, *args],
        work=work,
        readonly=[Path(sys.base_prefix), *readonly],
        log=log,
        timeout=20,
        max_workspace_mib=1,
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
    result = isolation.run(
        [str(venv / "bin/python"), "-I", "-c", "import sys; print(sys.prefix)"],
        log=log,
        max_workspace_mib=1,
        readonly=[tool, Path(sys.base_prefix)],
        timeout=10,
        work=work,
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

    with pytest.raises(BenchmarkError, match="overlaps"):
        isolation.run(
            ["/usr/bin/true"],
            work=work,
            readonly=[tmp_path / readonly],
            log=tmp_path / "run.log",
            timeout=20,
            max_workspace_mib=1,
        )
