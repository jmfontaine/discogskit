"""Check that the frozen installations launch independently, without loading any real data."""

from __future__ import annotations

import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ...ci import BenchmarkError
from .. import results
from . import isolation, prepare, sources

_IMPORT_FILES = (
    "dbconfig.py",
    "importcsv.py",
    "sql/CreateFKConstraints.sql",
    "sql/CreateIndexes.sql",
    "sql/CreatePrimaryKeys.sql",
    "sql/CreateTables.sql",
)


def _commands(
    installed: Path, pins: dict[str, Any]
) -> dict[str, tuple[list[str], str]]:
    commands = {}
    shared = installed / "xml2db"
    python = str(shared / "venv/bin/python")
    if "xml2db" in pins["sources"]:
        # importcsv.py opens a connection at module scope. Check its files and load its
        # dependencies separately, including when only the .NET exporter is selected.
        source = shared / "source"
        for name in _IMPORT_FILES:
            path = source / "postgresql" / name
            if not path.is_file() or not path.stat().st_size:
                raise ValueError(f"Missing or empty xml2db importer file: {name}")
        driver = pins["dependencies"]["xml2db"]["packages"]["psycopg2-binary"]
        commands["xml2db-driver"] = (
            [
                python,
                "-I",
                "-c",
                (
                    "import sys; sys.path[:0] = sys.argv[1:]; "
                    "from dbconfig import Config, connect_db; "
                    "from discogsxml2db.exporter import csv_headers; "
                    "import psycopg2; print(psycopg2.__version__)"
                ),
                str(source / "postgresql"),
                str(source),
            ],
            re.escape(driver) + r"(?: \([^)]+\))?",
        )
    for tool in pins["tools"]:
        if tool == "xml2db-python":
            commands[tool] = (
                [python, str(shared / "source/run.py"), "--help"],
                r"(?s).*--output.*",
            )
        elif tool == "xml2db-dotnet":
            # Upstream's --help exits 1 even on success.
            commands[tool] = (
                [str(installed / tool / "discogs"), "--version"],
                r"\d+\.\d+\.\d+(?:\.\d+)?(?:-[\w.-]+)?\+"
                + re.escape(pins["sources"]["xml2db"]["commit"]),
            )
        else:
            version = pins["dependencies"][tool]["packages"]["discogskit"]
            commands[tool] = (
                [str(installed / tool / "venv/bin/discogskit"), "--version"],
                re.escape(f"discogskit {version}"),
            )
    return commands


def _verify(directory: Path) -> tuple[dict[str, Any], dict[str, tuple[list[str], str]]]:
    manifest = results.read(directory / "tools.json")
    for name in ("pins", "plan", "sources"):
        if prepare.sha256(directory / f"{name}.json") != manifest[f"{name}_sha256"]:
            raise ValueError(f"{name}.json changed after preparation")
    pins = results.read(directory / "pins.json")
    spec = results.read(directory / "plan.json")["spec"]
    sources.validate(spec)
    sources.check_sources(spec["tools"], pins["sources"])
    if not prepare.runtime().items() <= pins["runtime"].items():
        raise ValueError("Platform or Python interpreter changed after preparation")
    installed = directory / "installed"
    if prepare.tree_hash(installed) != manifest["installed_sha256"]:
        raise ValueError("Installed tools changed after preparation")
    return spec["execution"], _commands(installed, pins)


def smoke(directory: Path) -> bool:
    directory = directory.resolve(strict=True)
    marker = directory / prepare.MARKER
    if marker.is_symlink() or not marker.is_file():
        raise ValueError(
            "Not a prepared comparison directory; run 'just study prepare' first"
        )
    summary = directory / "smoke.json"
    report = {"status": "running"}
    results.save(summary, report)
    try:
        report["tools_sha256"] = prepare.sha256(directory / "tools.json")
        limits, commands = _verify(directory)
    except (KeyError, OSError, TypeError, ValueError) as exc:
        results.save(
            summary,
            {
                **report,
                "reason": prepare.diagnostic(exc, directory),
                "stage": "verification",
                "status": "failed",
            },
        )
        raise
    installed = directory / "installed"
    statuses = {}
    for name, (command, expected) in commands.items():
        log = directory / f"{name}.log"
        shared = name in ("xml2db-python", "xml2db-driver")
        paths = [installed / ("xml2db" if shared else name)]
        if name != "xml2db-dotnet":
            paths.append(Path(sys.base_prefix))
        try:
            with TemporaryDirectory(dir=directory) as work:
                result = isolation.run(
                    command,
                    log=log,
                    max_workspace_mib=limits["max_workspace_mib"],
                    readonly=paths,
                    timeout=limits["timeout_seconds"],
                    work=Path(work),
                )
            status = result["status"]
            if status == "ok":
                text = log.read_text().strip()
                if not re.fullmatch(expected, text):
                    status = "unexpected-output"
        except (OSError, BenchmarkError) as exc:
            print(f"{name}: {exc}", file=sys.stderr)
            status = "isolation-error"
        statuses[name] = status
        print(f"{name}: {status}")
    passed = all(status == "ok" for status in statuses.values())
    results.save(
        summary, {**report, "checks": statuses, "status": "ok" if passed else "failed"}
    )
    return passed
