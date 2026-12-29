"""Tests for scripts/check_package.py: the wheel, the source archive and the installed CLI of a version bump."""

from __future__ import annotations

import subprocess
import sys
import tarfile
import tomllib
import zipfile
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest

from scripts import check_package
from scripts.check_package import PackageError

ROOT = Path(__file__).parent.parent
PROJECT: dict[str, Any] = tomllib.loads(
    (ROOT / "pyproject.toml").read_text(encoding="utf-8")
)["project"]
STEM = f"discogskit-{PROJECT['version']}"
INFO = f"{STEM}.dist-info"

Edit = Callable[[dict[str, bytes]], None]


@pytest.fixture(scope="module")
def dist(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("dist")
    subprocess.run(
        ["uv", "build", "--out-dir", str(path), str(ROOT)],
        capture_output=True,
        check=True,
    )
    return path


def _drop(name: str) -> Edit:
    return lambda files: files.__delitem__(name)


def _move(name: str, target: str) -> Edit:
    return lambda files: files.__setitem__(target, files.pop(name))


def _replace(name: str, old: bytes, new: bytes) -> Edit:
    def replace(files: dict[str, bytes]) -> None:
        assert old in files[name]
        files[name] = files[name].replace(old, new, 1)

    return replace


def _put(name: str) -> Edit:
    return lambda files: files.__setitem__(name, b"anything")


def _wheel(source: Path, target: Path, edit: Edit) -> Path:
    with zipfile.ZipFile(source) as archive:
        files = {n: archive.read(n) for n in archive.namelist() if n[-1] != "/"}
    edit(files)
    wheel = target / source.name
    with zipfile.ZipFile(wheel, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return wheel


def _sdist(source: Path, target: Path, edit: Edit) -> Path:
    files = {}
    with tarfile.open(source) as archive:
        for member in archive:
            if content := archive.extractfile(member):
                files[member.name] = content.read()
    edit(files)
    sdist = target / source.name
    with tarfile.open(sdist, "w:gz") as archive:
        for name, content in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(content)
            archive.addfile(info, BytesIO(content))
    return sdist


def test_accepts_what_uv_builds(dist: Path) -> None:
    check_package.check_wheel(dist / f"{STEM}-py3-none-any.whl", PROJECT)
    check_package.check_sdist(dist / f"{STEM}.tar.gz", PROJECT)


VERSION = f"Version: {PROJECT['version']}\n".encode()


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        (_drop("discogskit/skills/core/SKILL.md"), "lacks discogskit/skills/core"),
        (_replace("discogskit/cli.py", b"import", b"import "), "differs in"),
        (_put("tests/test_cli.py"), "should not hold tests/test_cli.py"),
        (_drop(f"{INFO}/licenses/LICENSE.txt"), "lacks"),
        (_replace(f"{INFO}/METADATA", VERSION, b"Version: 9.9.9\n"), "Version"),
        (
            _replace(f"{INFO}/METADATA", b"Requires-Dist: lxml", b"X-Other: lxml"),
            "Requires-Dist",
        ),
        (_replace(f"{INFO}/METADATA", b"# discogskit", b"# other"), "README"),
        (_replace(f"{INFO}/entry_points.txt", b"cli:app", b"cli:x"), "entry points"),
    ],
)
def test_refuses_a_wrong_wheel(
    dist: Path, tmp_path: Path, edit: Edit, message: str
) -> None:
    wheel = _wheel(dist / f"{STEM}-py3-none-any.whl", tmp_path, edit)
    with pytest.raises(PackageError, match=message):
        check_package.check_wheel(wheel, PROJECT)


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        (_drop(f"{STEM}/src/discogskit/skills/core/SKILL.md"), "lacks src/discogskit"),
        (_drop(f"{STEM}/pyproject.toml"), "lacks pyproject.toml"),
        (_put(f"{STEM}/.env"), "should not hold .env"),
        (_put("outside"), "should not hold outside"),
        (
            _move(f"{STEM}/pyproject.toml", "pyproject.toml"),
            "should not hold pyproject",
        ),
        (
            _replace(f"{STEM}/PKG-INFO", b"Metadata-Version: 2.4\n", b""),
            "Metadata-Version",
        ),
        (_replace(f"{STEM}/PKG-INFO", VERSION, b"Version: 9.9.9\n"), "Version"),
        (
            _replace(f"{STEM}/pyproject.toml", b"cli:app", b"cli:x"),
            "another pyproject.toml",
        ),
    ],
)
def test_refuses_a_wrong_source_archive(
    dist: Path, tmp_path: Path, edit: Edit, message: str
) -> None:
    sdist = _sdist(dist / f"{STEM}.tar.gz", tmp_path, edit)
    with pytest.raises(PackageError, match=message):
        check_package.check_sdist(sdist, PROJECT)


@pytest.mark.parametrize(
    ("name", "kind", "message"),
    [
        ("outside", tarfile.DIRTYPE, "should not hold outside"),
        (f"{STEM}/README.md/below", tarfile.DIRTYPE, "should not hold .*/below"),
        (f"{STEM}/link", tarfile.SYMTYPE, "should not hold .*/link"),
        (f"{STEM}/README.md", tarfile.DIRTYPE, "holds twice .*README.md"),
        (f"{STEM}/README.md", tarfile.REGTYPE, "holds twice .*README.md"),
    ],
)
def test_refuses_a_source_archive_with_a_misleading_member(
    dist: Path, tmp_path: Path, name: str, kind: bytes, message: str
) -> None:
    sdist = _sdist(dist / f"{STEM}.tar.gz", tmp_path, lambda files: None)
    with tarfile.open(sdist) as archive:
        members = [(m, archive.extractfile(m)) for m in archive]
        extra = tarfile.TarInfo(name)
        extra.type = kind
        with tarfile.open(tmp_path / "edited.tar.gz", "w:gz") as edited:
            for member, content in [(extra, None), *members]:
                edited.addfile(member, content)
    with pytest.raises(PackageError, match=message):
        check_package.check_sdist(tmp_path / "edited.tar.gz", PROJECT)


def test_refuses_a_wheel_with_two_files_of_one_name(dist: Path, tmp_path: Path) -> None:
    wheel = _wheel(
        dist / f"{STEM}-py3-none-any.whl", tmp_path, _put("discogskit/cli.py")
    )
    with zipfile.ZipFile(wheel, "a") as archive:
        content = (ROOT / "src" / "discogskit" / "cli.py").read_bytes()
        with pytest.warns(UserWarning, match="Duplicate name"):
            archive.writestr("discogskit/cli.py", content)
    with pytest.raises(PackageError, match="holds twice discogskit/cli.py"):
        check_package.check_wheel(wheel, PROJECT)


def test_refuses_the_packages_of_another_version(tmp_path: Path) -> None:
    for name in ("discogskit-9.9.9-py3-none-any.whl", "discogskit-9.9.9.tar.gz"):
        (tmp_path / name).touch()
    with pytest.raises(PackageError, match=r"found .*9\.9\.9"):
        check_package.check([str(tmp_path)])


# Stands in for uv, so that installing needs no package index: the "installed" CLI prints what the test says.
_FAKE_UV = """#!{python}
import pathlib, sys
if "venv" in sys.argv:
    cli = pathlib.Path(sys.argv[-1]) / "bin" / "discogskit"
    cli.parent.mkdir(parents=True)
    cli.write_text({cli!r})
    cli.chmod(0o755)
"""
_FAKE_CLI = """#!{python}
import pathlib, sys
if sys.argv[1:] == ["--version"]:
    print({version!r})
else:
    sys.stdout.write(pathlib.Path({guide!r}).read_text(encoding="utf-8"))
"""


@pytest.mark.parametrize(
    ("version", "guide", "message"),
    [
        (PROJECT["version"], "src/discogskit/skills/core/SKILL.md", None),
        ("9.9.9", "src/discogskit/skills/core/SKILL.md", "--version printed"),
        (PROJECT["version"], "README.md", "skills get core printed"),
    ],
)
def test_the_installed_cli_must_match_the_checkout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    version: str,
    guide: str,
    message: str | None,
) -> None:
    cli = _FAKE_CLI.format(
        guide=str(ROOT / guide),
        python=sys.executable,
        version=f"discogskit {version}",
    )
    uv = tmp_path / "uv"
    uv.write_text(_FAKE_UV.format(cli=cli, python=sys.executable))
    uv.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    if message is None:
        check_package.check_installed(tmp_path / "any.whl", PROJECT)
    else:
        with pytest.raises(PackageError, match=message):
            check_package.check_installed(tmp_path / "any.whl", PROJECT)
