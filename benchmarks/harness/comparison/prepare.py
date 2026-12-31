"""Online preparation for C0. Only a complete installation gets a tools.json."""

from __future__ import annotations

import hashlib
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import tomllib
from contextlib import suppress
from importlib.metadata import distributions
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from .. import metrics, plan, results
from . import sources

# Independent of the manifests so a failed verification can still replace an old smoke result.
MARKER = ".discogskit-comparison"


def execute(
    command: list[str], *, cwd: Path, env: dict[str, str], timeout: int = 180
) -> str:
    """Run a preparation command with bounded output and no interactive authentication."""
    output = metrics._Output()
    with subprocess.Popen(
        command,
        cwd=cwd,
        env=env,
        start_new_session=True,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
    ) as child:
        try:
            assert child.stdout
            output.start(child.stdout.fileno())
            status = child.wait(timeout=timeout)
        finally:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            output.stop()
    log = Path(env["HOME"]) / "command.log"
    output.write(log, metrics._secrets(env))
    text = log.read_text().strip()
    if status or output.truncated:
        raise RuntimeError(
            f"{Path(command[0]).name} failed or exceeded its output limit: {text}"
        )
    return text


def diagnostic(exc: BaseException, directory: Path) -> str:
    """Keep the end of an error, redacting before truncation so no partial credentials survive."""
    if isinstance(exc, SystemExit):
        return f"Interrupted (exit {exc.code})"
    if isinstance(exc, KeyboardInterrupt):
        return "Interrupted by keyboard"
    message = metrics._scrub(str(exc), metrics._secrets(dict(os.environ)))
    message = re.sub(
        r"(?i)\b(?:https?|ssh|git|postgres(?:ql)?)://\S+", "<url>", message
    )
    message = re.sub(
        r"(?i)\b(?:authorization|bearer)\s*[: ]\s*[^\r\n]+", "<redacted>", message
    )
    for path in (directory, Path.cwd(), Path.home()):
        message = message.replace(str(path), "<local>")
    message = re.sub(
        r"(?<!\w)/(?:Users|home|private|tmp|var)/[^\s'\"]+", "<path>", message
    )
    return (message.strip() or type(exc).__name__)[-2000:]


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def tree_hash(root: Path) -> str:
    """Include scripts, libraries, SQL files, and the destinations of venv symlinks."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            value = "link:" + os.readlink(path)
        elif path.is_file():
            value = sha256(path)
        else:
            continue
        digest.update(f"{path.relative_to(root)}\0{value}\0".encode())
    return digest.hexdigest()


def runtime() -> dict[str, str]:
    return {
        "machine": platform.machine(),
        "python": platform.python_version(),
        "python_sha256": sha256(Path(sys.executable)),
        "system": platform.system(),
    }


def prepared_directory(directory: Path) -> Path:
    directory = directory.resolve(strict=True)
    marker = directory / MARKER
    if marker.is_symlink() or not marker.is_file():
        raise ValueError(
            "Not a prepared comparison directory; run 'just study prepare' first"
        )
    return directory


def verify(directory: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Verify a frozen installation once before probing or running any of its tools."""
    manifest = results.read(directory / "tools.json")
    for name in ("pins", "plan", "sources"):
        if sha256(directory / f"{name}.json") != manifest[f"{name}_sha256"]:
            raise ValueError(f"{name}.json changed after preparation")
    pins = results.read(directory / "pins.json")
    spec = results.read(directory / "plan.json")["spec"]
    sources.validate(spec)
    sources.check_sources(spec["tools"], pins["sources"])
    if not runtime().items() <= pins["runtime"].items():
        raise ValueError("Platform or Python interpreter changed after preparation")
    if tree_hash(directory / "installed") != manifest["installed_sha256"]:
        raise ValueError("Installed tools changed after preparation")
    if spec["tools"] != pins["tools"]:
        raise ValueError("Prepared tools differ from the experiment")
    return spec["execution"], pins


def _environment(home: Path) -> dict[str, str]:
    return {
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "HOME": str(home),
        "LANG": "C",
        "PATH": os.defpath,
        "TMPDIR": str(home),
        "UV_CACHE_DIR": str(home / "cache"),
        "UV_LINK_MODE": "copy",
        "UV_NO_CONFIG": "1",
        "UV_NO_PROGRESS": "1",
        "UV_PYTHON_DOWNLOADS": "never",
    }


def _checkout(repo: str, commit: str, directory: Path, env: dict[str, str]) -> None:
    directory.mkdir(parents=True)
    for args in (
        ["init", "--quiet"],
        [
            "fetch",
            "--quiet",
            "--depth=1",
            "--no-tags",
            sources.REPOSITORIES[repo],
            commit,
        ],
        ["checkout", "--quiet", "--detach", commit],
    ):
        execute(["git", *args], cwd=directory, env=env)
    shutil.rmtree(directory / ".git")


def _install_python(
    name: str,
    source: Path,
    destination: Path,
    ref: str,
    uv: str,
    env: dict[str, str],
    lock: str | None,
) -> dict[str, Any]:
    python = str(Path(sys.executable).resolve())
    destination.mkdir(parents=True, exist_ok=True)
    venv = destination / "venv"
    interpreter = str(venv / "bin/python")

    def run(*args: str) -> None:
        execute(
            [uv, *args], cwd=source, env=env | {"UV_PROJECT_ENVIRONMENT": str(venv)}
        )

    if name == "xml2db":
        # The upstream importer is a script, not a Python distribution. Use the binary
        # distribution of its psycopg2 driver so every host gets the same Python API.
        if (source / "postgresql/requirements.txt").read_text().strip() != "psycopg2":
            raise ValueError("Review changed xml2db PostgreSQL requirements")
        requirements = destination / "requirements.lock"
        if lock is None:
            inputs = destination / "requirements.in"
            inputs.write_text(
                (source / "requirements.txt").read_text() + "\npsycopg2-binary\n"
            )
            run(
                "pip",
                "compile",
                "--python",
                python,
                "--generate-hashes",
                "--no-header",
                "--no-annotate",
                "-o",
                str(requirements),
                str(inputs),
            )
            inputs.unlink()
        else:
            requirements.write_text(lock)
        run("venv", "--no-project", "--python", python, str(venv))
        run(
            "pip",
            "sync",
            "--python",
            interpreter,
            "--require-hashes",
            str(requirements),
        )
        entry = source / "run.py"
        version = None
    else:
        version = tomllib.loads((source / "pyproject.toml").read_text())["project"][
            "version"
        ]
        if ref != "main" and f"v{version}" != ref:
            raise ValueError(f"{ref} contains discogskit {version}")
        requirements = source / "uv.lock"
        run(
            "sync",
            "--frozen",
            "--python",
            python,
            "--no-default-groups",
            "--no-editable",
        )
        entry = venv / "bin/discogskit"
    run("pip", "check", "--python", interpreter)
    paths = [str(path) for path in (venv / "lib").glob("python*/site-packages")]
    packages = {dist.name: dist.version for dist in distributions(path=paths)}
    if name == "xml2db" and "psycopg2-binary" not in packages:
        raise ValueError("Missing xml2db importer driver")
    if version is not None and packages.get("discogskit") != version:
        raise ValueError(f"{name} installed the wrong distribution")
    if sha256(Path(interpreter)) != sha256(Path(python)):
        raise ValueError(f"Interpreter changed during {name} installation")
    return {
        "entry_sha256": sha256(entry),
        "lock_sha256": sha256(requirements),
        "packages": packages,
    }


def prepare(
    experiment: Path,
    output: Path,
    pins: Path | None,
    *,
    source_file: Path | None = None,
) -> None:
    """Resolve once or replay a trusted local pin file. Never overlay an earlier installation."""
    spec = plan.load(experiment)
    sources.validate(spec)
    tools = spec["tools"]
    if pins is not None and source_file is not None:
        raise ValueError("Choose either --sources or --pins")
    output = output.absolute()
    output.mkdir(mode=0o700, parents=True)
    output = output.resolve()
    installed = output / "installed"
    stage = "resolution"
    try:
        with (
            metrics._exit_on_termination(),
            TemporaryDirectory(dir=output) as directory,
        ):
            uv = shutil.which("uv")
            if not uv:
                raise ValueError("uv is required for comparison preparation")
            home = Path(directory)
            env = _environment(home)
            host = runtime() | {"uv": execute([uv, "--version"], cwd=home, env=env)}
            frozen: dict[str, Any] = {"runtime": host, "tools": tools}
            if pins is None and source_file is None:
                listings = {
                    repo: execute(
                        [
                            "git",
                            "ls-remote",
                            url,
                            "HEAD",
                            "refs/heads/main",
                            "refs/tags/v*",
                        ],
                        cwd=home,
                        env=env,
                    )
                    for repo, url in sources.REPOSITORIES.items()
                    if any(tool.startswith(repo + "-") for tool in tools)
                }
                revisions = sources.resolve(tools, listings)
            else:
                if pins is not None:
                    frozen = results.read(pins)
                    if frozen["runtime"] != host:
                        raise ValueError("Runtime differs from pinned installation")
                    selection = frozen
                else:
                    assert source_file is not None
                    selection = results.read(source_file)
                    plan._fields(selection, ("sources", "tools"), ("sources", "tools"))
                if selection["tools"] != tools:
                    raise ValueError("Selected tools differ from source pins")
                revisions = selection["sources"]
                sources.check_sources(tools, revisions)
            frozen["sources"] = revisions
            results.save(
                output / "sources.json", {"sources": revisions, "tools": tools}
            )
            results.save(output / "plan.json", {"sources": revisions, "spec": spec})
            inventory: dict[str, Any] = {}
            for name, revision in revisions.items():
                stage = name
                destination = installed / name
                repo = name.split("-")[0]
                source = destination / "source" if name == "xml2db" else home / name
                _checkout(repo, revision["commit"], source, env)
                lock = frozen["requirements"] if pins and name == "xml2db" else None
                inventory[name] = _install_python(
                    name, source, destination, revision["ref"], uv, env, lock
                )
                if name == "xml2db":
                    frozen["requirements"] = (
                        destination / "requirements.lock"
                    ).read_text()
            if "xml2db-dotnet" in tools:
                from . import dotnet

                stage = "xml2db-dotnet"
                build = dotnet.build(
                    installed / "xml2db/source",
                    installed / stage,
                    env=env,
                    lock=frozen["dotnet"]["lock"] if pins else None,
                    revision=revisions["xml2db"]["commit"],
                )
                if pins and frozen["dotnet"] != build:
                    raise ValueError(
                        ".NET build dependencies differ from the pinned inventory"
                    )
                frozen["dotnet"] = build
                inventory[stage] = {
                    "entry_sha256": sha256(installed / stage / "discogs")
                }
            stage = "inventory"
            # Generated console scripts embed absolute venv paths. Their hashes belong
            # to the installation, not the portable dependency lock.
            dependencies = {
                key: {"packages": item["packages"], "lock_sha256": item["lock_sha256"]}
                for key, item in inventory.items()
                if key in revisions
            }
            if pins and dependencies != frozen["dependencies"]:
                raise ValueError("Installed dependencies differ from pins")
            frozen["dependencies"] = dependencies
            results.save(output / "pins.json", frozen)
            (output / MARKER).touch(exist_ok=False)
            results.save(
                output / "tools.json",
                {
                    "entries": {
                        name: item["entry_sha256"] for name, item in inventory.items()
                    },
                    "installed_sha256": tree_hash(installed),
                    "pins_sha256": sha256(output / "pins.json"),
                    "plan_sha256": sha256(output / "plan.json"),
                    "sources_sha256": sha256(output / "sources.json"),
                },
            )
    except (
        OSError,
        ValueError,
        RuntimeError,
        TypeError,
        KeyError,
        subprocess.SubprocessError,
        tarfile.TarError,
        KeyboardInterrupt,
        SystemExit,
    ) as exc:
        (output / "tools.json").unlink(missing_ok=True)
        (output / MARKER).unlink(missing_ok=True)
        if installed.exists():
            shutil.rmtree(installed)
        reason = diagnostic(exc, output)
        results.save(
            output / "failure.json",
            {"reason": reason, "stage": stage, "type": type(exc).__name__},
        )
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        raise RuntimeError(
            f"Comparison preparation failed at {stage}: {reason}"
        ) from exc
