"""Offline edge cases for multi-version preparation. No network, SDK or GitHub credentials needed."""

from __future__ import annotations

import re
import shutil
import signal
import socket
import subprocess
import sys
import urllib.request
from http.client import HTTPResponse, IncompleteRead
from pathlib import Path

import psutil
import pytest

from benchmarks.harness import results
from benchmarks.harness.comparison import adapters, dotnet, prepare, smoke, sources


def test_select_numeric_stables_and_peel_annotated_tags() -> None:
    tags = "\n".join(
        f"{str(i) * 40}\trefs/tags/{tag}"
        for i, tag in enumerate(
            ["v1.2.0", "v1.10.0", "v1.10.0^{}", "v1.11.0rc1", "v2.0.0-dev", "v1.9.0"]
        )
    )
    resolved = sources.resolve(
        list(sources.TOOLS),
        {
            "discogskit": f"{tags}\n{'b' * 40}\trefs/heads/main",
            "xml2db": f"{'c' * 40}\tHEAD",
        },
    )
    assert resolved == {
        "discogskit-main": {"ref": "main", "commit": "b" * 40},
        "discogskit-previous": {"ref": "v1.9.0", "commit": "5" * 40},
        "discogskit-stable": {"ref": "v1.10.0", "commit": "2" * 40},
        "xml2db": {"ref": "HEAD", "commit": "c" * 40},
    }


def test_no_previous_release_never_substitutes_main() -> None:
    with pytest.raises(ValueError, match="previous"):
        sources.resolve(
            ["discogskit-previous"], {"discogskit": f"{'a' * 40}\trefs/tags/v1.0.0"}
        )


@pytest.mark.parametrize("tools", [["xml2db-python"] * 2, ["/bin/sh"], []])
def test_invalid_selection_cannot_start_preparation(
    tmp_path: Path, tools: list[str]
) -> None:
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        f"tools: {tools}\nexecution: {{timeout_seconds: 5, max_workspace_mib: 2}}"
    )
    with pytest.raises(ValueError, match="tools"):
        prepare.prepare(spec, tmp_path / "out", None)
    assert not (tmp_path / "out").exists()


def test_cannot_replay_an_unresolved_branch_as_a_pin() -> None:
    with pytest.raises(ValueError, match="source pin"):
        sources.check_sources(
            ["discogskit-main"], {"discogskit-main": {"commit": "main", "ref": "main"}}
        )


def test_failed_installation_is_not_available_for_smoke(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Use an empty local Git repository as transport. No network fallback is possible.
    local = tmp_path / "local"
    local.mkdir()
    env = prepare._environment(local)
    prepare.execute(["git", "init", "--quiet", "--bare"], cwd=local, env=env)
    monkeypatch.setitem(sources.REPOSITORIES, "xml2db", str(local))
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        "tools: [xml2db-python]\nexecution: {timeout_seconds: 10, max_workspace_mib: 1}"
    )
    pins = tmp_path / "pins.json"
    uv = shutil.which("uv")
    if not uv:
        pytest.skip("needs uv")
    results.save(
        pins,
        {
            "sources": {"xml2db": {"commit": "a" * 40, "ref": "HEAD"}},
            "runtime": prepare.runtime()
            | {"uv": prepare.execute([uv, "--version"], cwd=local, env=env)},
            "tools": ["xml2db-python"],
        },
    )
    output = tmp_path / "out"
    with pytest.raises(RuntimeError, match="failed at xml2db"):
        prepare.prepare(spec, output, pins)
    failure = results.read(output / "failure.json")
    assert failure["stage"] == "xml2db"
    assert "git failed" in failure["reason"]
    assert str(local) not in failure["reason"]
    assert not (output / "installed").exists()
    assert not (output / "tools.json").exists()
    with pytest.raises(FileExistsError):
        prepare.prepare(spec, output, pins)


def test_interrupted_sdk_response_raises_preparation_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The peer closes after the first chunk instead of sending the final zero-length chunk.
    client, peer = socket.socketpair()
    with client, peer:
        peer.sendall(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n"
        )
        peer.shutdown(socket.SHUT_WR)
        with HTTPResponse(client) as response:
            response.begin()
            monkeypatch.setattr(
                urllib.request, "urlopen", lambda url, timeout: response
            )
            with pytest.raises(RuntimeError, match="cannot download") as error:
                dotnet._download(
                    "https://example.invalid/sdk", "0" * 128, tmp_path / "sdk"
                )
    assert isinstance(error.value.__cause__, IncompleteRead)


@pytest.mark.parametrize("existing", [False, True])
def test_smoke_never_writes_to_an_unrelated_directory(
    tmp_path: Path, existing: bool
) -> None:
    files = {"tools.json": b"{}"}
    if existing:
        files.update(
            {"smoke.json": b"unrelated report", "smoke.tmp": b"work in progress"}
        )
    for name, content in files.items():
        (tmp_path / name).write_bytes(content)
    with pytest.raises(ValueError, match="Not a prepared comparison directory"):
        smoke.smoke(tmp_path)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == files


@pytest.mark.parametrize("changed", ["library", "sources.json", "tools.json"])
def test_smoke_rejects_a_changed_installation(tmp_path: Path, changed: str) -> None:
    (tmp_path / prepare.MARKER).touch()
    installed = tmp_path / "installed"
    installed.mkdir()
    library = installed / "library"
    library.write_bytes(b"original")
    results.save(
        tmp_path / "plan.json",
        {
            "spec": {
                "tools": ["discogskit-main"],
                "execution": {"timeout_seconds": 10, "max_workspace_mib": 1},
            }
        },
    )
    results.save(
        tmp_path / "pins.json",
        {
            "runtime": prepare.runtime(),
            "sources": {"discogskit-main": {"commit": "a" * 40, "ref": "main"}},
        },
    )
    portable = tmp_path / "sources.json"
    selection = {
        "sources": results.read(tmp_path / "pins.json")["sources"],
        "tools": ["discogskit-main"],
    }
    results.save(portable, selection)
    results.save(
        tmp_path / "tools.json",
        {
            "installed_sha256": prepare.tree_hash(installed),
            "pins_sha256": prepare.sha256(tmp_path / "pins.json"),
            "plan_sha256": prepare.sha256(tmp_path / "plan.json"),
            "sources_sha256": prepare.sha256(portable),
        },
    )
    summary = tmp_path / "smoke.json"
    results.save(summary, {"status": "ok"})
    if changed == "library":
        library.write_bytes(b"modified")
        reason = "Installed tools changed"
    elif changed == "sources.json":
        selection["sources"]["discogskit-main"]["commit"] = "b" * 40
        results.save(portable, selection)
        reason = "sources.json changed"
    else:
        (tmp_path / "tools.json").unlink()
        reason = "tools.json"
    with pytest.raises((FileNotFoundError, ValueError), match=re.escape(reason)):
        smoke.smoke(tmp_path)
    failure = results.read(summary)
    assert failure["status"] == "failed"
    assert reason in failure["reason"]
    with pytest.raises((FileNotFoundError, ValueError), match=re.escape(reason)):
        adapters.discover(tmp_path, ["discogskit-main"])


@pytest.mark.parametrize("signum", [signal.SIGHUP, signal.SIGTERM])
def test_portable_source_install_cleans_up_on_termination(
    tmp_path: Path, signum: signal.Signals
) -> None:
    # A loopback-only Git transport holds the fetch open until the supervisor is interrupted.
    uv = shutil.which("uv")
    if not uv:
        pytest.skip("needs uv")
    output = tmp_path / "out"
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        "tools: [xml2db-python]\nexecution: {timeout_seconds: 10, max_workspace_mib: 1}"
    )
    selection = {
        "sources": {"xml2db": {"commit": "a" * 40, "ref": "HEAD"}},
        "tools": ["xml2db-python"],
    }
    portable = tmp_path / "sources.json"
    results.save(portable, selection)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(10)
        script = """
import sys
from benchmarks import study
from benchmarks.harness.comparison import sources
sources.REPOSITORIES = {"xml2db": sys.argv.pop(1)}
sys.exit(study.main())
"""
        env = prepare._environment(tmp_path)
        env["PATH"] = f"{Path(uv).parent}:{env['PATH']}"
        with subprocess.Popen(
            [
                sys.executable,
                "-B",
                "-c",
                script,
                f"git://127.0.0.1:{listener.getsockname()[1]}/local",
                "prepare",
                str(spec),
                "--output",
                str(output),
                "--sources",
                str(portable),
            ],
            cwd=Path(__file__).parents[1],
            env=env,
            start_new_session=True,
        ) as supervisor:
            try:
                connection, _ = listener.accept()
                with connection:
                    # ls-remote would reach this listener before the pinned source was recorded.
                    assert results.read(output / "sources.json") == selection
                    assert (output / "installed/xml2db/source/.git").is_dir()
                    children = psutil.Process(supervisor.pid).children(recursive=True)
                    assert children
                    supervisor.send_signal(signum)
                    assert supervisor.wait(timeout=5) == 128 + signum
                    assert not any(
                        child.is_running() and child.status() != psutil.STATUS_ZOMBIE
                        for child in children
                    )
            finally:
                if supervisor.poll() is None:
                    supervisor.kill()
    failure = results.read(output / "failure.json")
    assert failure["stage"] == "xml2db"
    assert "Interrupted" in failure["reason"]
    assert not any(path.is_dir() for path in output.iterdir())
    assert not (output / "tools.json").exists()


def test_platform_replay_rejects_a_foreign_runtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not shutil.which("uv"):
        pytest.skip("needs uv")
    monkeypatch.setattr(sources, "REPOSITORIES", {})
    spec = tmp_path / "spec.yaml"
    spec.write_text(
        "tools: [discogskit-main]\nexecution: {timeout_seconds: 10, max_workspace_mib: 1}"
    )
    pins = tmp_path / "pins.json"
    results.save(
        pins, {"runtime": prepare.runtime() | {"machine": "other", "uv": "other"}}
    )
    with pytest.raises(RuntimeError, match="Runtime differs"):
        prepare.prepare(spec, tmp_path / "out", pins)


def test_diagnostic_keeps_cause_without_credentials_or_local_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TEST_TOKEN", "synthetic-secret")
    error = RuntimeError(
        "x" * 3000 + f" {tmp_path}/file https://example.invalid/?key=private-key "
        "password=private-password synthetic-secret\nAuthorization: Bearer private-header\n"
        "No matching wheel"
    )
    reason = prepare.diagnostic(error, tmp_path)
    assert len(reason) <= 2000
    assert reason.endswith("No matching wheel")
    assert "private-" not in reason and "synthetic-secret" not in reason
    assert str(tmp_path) not in reason


def test_dotnet_requires_shared_importer_and_rejects_nonversion_output(
    tmp_path: Path,
) -> None:
    pins = {
        "dependencies": {"xml2db": {"packages": {"psycopg2-binary": "2.9.13"}}},
        "sources": {"xml2db": {"ref": "HEAD", "commit": "a" * 40}},
        "tools": ["xml2db-dotnet"],
    }
    postgres = tmp_path / "xml2db/source/postgresql"
    (postgres / "sql").mkdir(parents=True)
    for name in smoke._IMPORT_FILES:
        (postgres / name).write_text("content")
    _, pattern = smoke._commands(tmp_path, pins)["xml2db-dotnet"]
    assert re.fullmatch(pattern, "1.0.0+" + "a" * 40)
    assert not re.fullmatch(pattern, "1.0.0+" + "b" * 40)
    assert not re.fullmatch(pattern, "1.0.0")
    assert not re.fullmatch(pattern, "Could not load runtime 10.0.16")
    (postgres / "sql/CreateIndexes.sql").write_bytes(b"")
    with pytest.raises(ValueError, match="CreateIndexes.sql"):
        smoke._commands(tmp_path, pins)
    (postgres / "importcsv.py").unlink()
    with pytest.raises(ValueError, match="importcsv.py"):
        smoke._commands(tmp_path, pins)


def test_build_does_not_inherit_user_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://fake@invalid.invalid/")
    text = prepare.execute(
        [
            sys.executable,
            "-I",
            "-c",
            "import os; print(os.getenv('DATABASE_URL', 'absent'), os.getenv('HOME'))",
        ],
        cwd=tmp_path,
        env=prepare._environment(tmp_path),
    )
    assert text == f"absent {tmp_path}"
