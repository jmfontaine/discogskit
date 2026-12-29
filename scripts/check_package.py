"""Check the wheel and the source archive that ``uv build`` made of this checkout, then the installed CLI.

Usage::

    python scripts/check_package.py <dist-directory>

- Both archives hold every file of ``src/discogskit``, the bundled skill included, byte for byte, and no
  other file but the packaging ones.
- Their names and metadata carry the version, the dependencies and the other fields of ``pyproject.toml``.
- The wheel installs into a new environment outside the checkout, from its own metadata as a user gets it (so this needs
  the package index), and there ``discogskit --version`` and ``discogskit skills get core`` answer with that version and
  the guide of this checkout.

It publishes nothing.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile
from collections import Counter
from email.message import Message
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
from typing import Any

PACKAGE = "src/discogskit"
ROOT = Path(__file__).resolve().parent.parent


class PackageError(Exception):
    """What is wrong with the package."""


def run(*args: str | Path, cwd: Path, env: dict[str, str] | None = None) -> bytes:
    result = subprocess.run(args, capture_output=True, check=False, cwd=cwd, env=env)
    if result.returncode != 0:
        command = " ".join(map(str, args))
        output = (result.stdout + result.stderr).decode(errors="replace")
        raise PackageError(f"{command} exited {result.returncode}:\n{output}")
    return result.stdout


def package_files() -> dict[str, bytes]:
    """The files of the package, by path from the root of the checkout."""
    return {
        path.relative_to(ROOT).as_posix(): path.read_bytes()
        for path in (ROOT / PACKAGE).rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }


def compare(archive: Path, files: dict[str, bytes], expected: dict[str, bytes]) -> None:
    for problem, names in (
        ("lacks", expected.keys() - files.keys()),
        ("should not hold", files.keys() - expected.keys()),
        ("differs in", {n for n in expected.keys() & files if files[n] != expected[n]}),
    ):
        if names:
            raise PackageError(f"{archive.name} {problem} {', '.join(sorted(names))}")


def check_metadata(archive: Path, content: bytes, project: dict[str, Any]) -> None:
    metadata: Message = BytesParser().parsebytes(content)
    # The first version with the license fields checked below.
    if not re.fullmatch(r"2\.([4-9]|[1-9][0-9])", metadata.get("Metadata-Version", "")):
        raise PackageError(f"{archive.name} has no Metadata-Version from 2.4")
    fields = {
        "Classifier": project["classifiers"],
        "License-Expression": [project["license"]],
        "License-File": project["license-files"],
        "Name": [project["name"]],
        "Requires-Dist": project["dependencies"],
        "Requires-Python": [project["requires-python"]],
        "Summary": [project["description"]],
        "Version": [project["version"]],
    }
    for field, expected in fields.items():
        found = metadata.get_all(field, [])
        if sorted(found) != sorted(expected):
            raise PackageError(
                f"{archive.name} has {field} {found} instead of {expected}"
            )
    readme = (ROOT / project["readme"]).read_text(encoding="utf-8")
    if content.decode().partition("\n\n")[2].strip() != readme.strip():
        raise PackageError(f"{archive.name} does not describe itself with the README")


def take(archive: Path, files: dict[str, bytes], name: str) -> bytes:
    """Remove a file from the ones read from an archive, and return its content."""
    if name not in files:
        raise PackageError(f"{archive.name} lacks {name}")
    return files.pop(name)


def check_names(archive: Path, names: list[str]) -> None:
    """Refuse an archive with two members of one name, of which a reader sees only one."""
    counts = Counter(name.rstrip("/") for name in names)
    if twice := sorted(name for name, count in counts.items() if count > 1):
        raise PackageError(f"{archive.name} holds twice {', '.join(twice)}")


def check_wheel(wheel: Path, project: dict[str, Any]) -> None:
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        check_names(wheel, names)
        files = {name: archive.read(name) for name in names if name[-1] != "/"}
    info = f"{project['name']}-{project['version']}.dist-info"
    check_metadata(wheel, take(wheel, files, f"{info}/METADATA"), project)
    entry_points = take(wheel, files, f"{info}/entry_points.txt").decode().split("\n")
    scripts = [f"{name} = {target}" for name, target in project["scripts"].items()]
    if [line for line in entry_points if line] != ["[console_scripts]", *scripts]:
        raise PackageError(f"{wheel.name} has the entry points {entry_points}")
    for name in ("RECORD", "WHEEL"):
        take(wheel, files, f"{info}/{name}")
    expected = {n.removeprefix("src/"): data for n, data in package_files().items()}
    for name in project["license-files"]:
        expected[f"{info}/licenses/{name}"] = (ROOT / name).read_bytes()
    compare(wheel, files, expected)


def check_sdist(sdist: Path, project: dict[str, Any]) -> None:
    root = f"{project['name']}-{project['version']}/"
    files: dict[str, bytes] = {}
    directories, parents = set(), set()
    with tarfile.open(sdist) as archive:
        check_names(sdist, archive.getnames())
        for member in archive:
            if member.isdir():
                directories.add(member.name)
                continue
            content = archive.extractfile(member) if member.isfile() else None
            if content is None or not member.name.startswith(root):
                raise PackageError(f"{sdist.name} should not hold {member.name}")
            files[member.name.removeprefix(root)] = content.read()
            parents.update(map(str, PurePosixPath(member.name).parents))
    if stray := sorted(directories - parents):
        raise PackageError(f"{sdist.name} should not hold {', '.join(stray)}")
    check_metadata(sdist, take(sdist, files, "PKG-INFO"), project)
    manifest = (ROOT / "pyproject.toml").read_bytes()
    # uv rewrites the manifest without changing what it means, and may keep the original beside it.
    if tomllib.loads(take(sdist, files, "pyproject.toml").decode()) != tomllib.loads(
        manifest.decode()
    ):
        raise PackageError(f"{sdist.name} has another pyproject.toml")
    if files.pop("pyproject.toml.orig", manifest) != manifest:
        raise PackageError(f"{sdist.name} has another pyproject.toml.orig")
    expected = package_files()
    for name in (project["readme"], *project["license-files"]):
        expected[name] = (ROOT / name).read_bytes()
    compare(sdist, files, expected)


def check_installed(wheel: Path, project: dict[str, Any]) -> None:
    env = {
        name: value
        for name, value in os.environ.items()
        if name != "VIRTUAL_ENV" and not name.startswith("PYTHON")
    }
    with tempfile.TemporaryDirectory() as directory:
        outside = Path(directory)
        venv = outside / "venv"
        python = venv / "bin" / "python"
        uv = ("uv", "--no-config")
        run(*uv, "venv", "--python", sys.executable, venv, cwd=outside, env=env)
        for command in (("install", wheel.resolve()), ("check",)):
            run(*uv, "pip", *command, "--python", python, cwd=outside, env=env)
        cli = venv / "bin" / project["name"]
        guide = (ROOT / PACKAGE / "skills" / "core" / "SKILL.md").read_bytes()
        for args, expected in (
            (("--version",), f"{project['name']} {project['version']}\n".encode()),
            (("skills", "get", "core"), guide),
        ):
            output = run(cli, *args, cwd=outside, env=env)
            if output != expected:
                raise PackageError(
                    f"the installed {project['name']} {' '.join(args)} printed"
                    f" {output[:200]!r} instead of {expected[:200]!r}"
                )


def check(args: list[str]) -> str:
    if len(args) != 1:
        raise PackageError("usage: check_package.py <dist-directory>")
    manifest = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    project = tomllib.loads(manifest)["project"]
    stem = f"{project['name']}-{project['version']}"
    dist = Path(args[0])
    wheel, sdist = dist / f"{stem}-py3-none-any.whl", dist / f"{stem}.tar.gz"
    built = {path for path in dist.iterdir() if path.suffix in {".gz", ".whl"}}
    if built != {wheel, sdist}:
        names = sorted(path.name for path in built)
        raise PackageError(f"expected {wheel.name} and {sdist.name}, found {names}")
    check_wheel(wheel, project)
    check_sdist(sdist, project)
    check_installed(wheel, project)
    return f"{wheel.name}, {sdist.name} and the installed CLI match the checkout"


def main() -> None:
    try:
        print(check(sys.argv[1:]))
    except (OSError, PackageError) as error:
        print(f"check_package: {error}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
