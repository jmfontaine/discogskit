"""Tests for scripts/check_version_only.py: which pull requests get the short CI and no agent review.

It runs as CI runs it, on the merge commit of a pull request made in a throwaway repository from this project's own
pyproject.toml and uv.lock.
"""

from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from tests.conftest import GIT_ENV, run_git

ROOT = Path(__file__).parent.parent
SCRIPT = ROOT / "scripts" / "check_version_only.py"


class PullRequest:
    """The branch ``change`` off ``main``, in a clone whose origin has the given tags."""

    def __init__(self, path: Path, version: str, *tags: str) -> None:
        self.origin = path / "origin"
        self.path = path / "clone"
        self.path.mkdir()
        run_git(path, "init", "--quiet", "--bare", str(self.origin))
        self.git("init", "--quiet", "--initial-branch=main")
        self.git("remote", "add", "origin", str(self.origin))
        for name in ("pyproject.toml", "uv.lock"):
            (self.path / name).write_bytes((ROOT / name).read_bytes())
        self.set_version(version)
        self.commit()
        self.git("push", "--quiet", "origin", "main")
        for tag in tags:
            self.git("push", "--quiet", "origin", f"HEAD:refs/tags/{tag}")
        self.git("switch", "--quiet", "--create", "change")

    def check(self) -> subprocess.CompletedProcess[str]:
        """The script's result for the merge commit GitHub makes of ``change``."""
        return self.run(self.merge(), self.git("rev-parse", "change"))

    def commit(self) -> None:
        self.git("add", "--all")
        self.git("commit", "--quiet", "--allow-empty", "--message", "change")

    def edit(self, name: str, pattern: str, new: str) -> None:
        """Replace the first match in a file, which must change it."""
        path = self.path / name
        text = path.read_text(encoding="utf-8")
        edited = re.sub(pattern, new, text, count=1, flags=re.MULTILINE)
        assert edited != text
        path.write_text(edited, encoding="utf-8")

    def git(self, *args: str) -> str:
        return run_git(self.path, *args)

    def merge(self) -> str:
        tree = self.git("merge-tree", "--write-tree", "main", "change")
        return self.git(
            "commit-tree", tree, "-p", "main", "-p", "change", "-m", "merge"
        )

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, SCRIPT, *args],
            capture_output=True,
            check=False,
            cwd=self.path,
            env=GIT_ENV,
            text=True,
        )

    def set_version(self, version: str, *names: str) -> None:
        """What ``uv version`` changes: the line after the project's name."""
        for name in names or ("pyproject.toml", "uv.lock"):
            path = self.path / name
            text, count = re.subn(
                r'(?<=^name = "discogskit"\nversion = ")[^"]*',
                version,
                path.read_text(encoding="utf-8"),
                flags=re.MULTILINE,
            )
            assert count == 1
            path.write_text(text, encoding="utf-8")


def _refused(result: subprocess.CompletedProcess[str], reason: str) -> None:
    assert result.returncode == 1
    assert result.stdout == ""
    assert result.stderr.startswith("check_version_only: ")
    assert reason in result.stderr
    # One line: it goes into the log of a job, where a line can be a workflow command.
    assert len(result.stderr.splitlines()) == 1


@pytest.mark.parametrize(
    ("old", "new"),
    [
        # The pull requests that released 0.2.0 (#265) and opened 0.3.0 (#340).
        ("0.2.0.dev0", "0.2.0"),
        ("0.2.0", "0.3.0.dev0"),
        # `just release-prepare` from a later development version and from a release candidate.
        ("0.2.0.dev12", "0.2.0"),
        ("0.2.0rc1", "0.2.0"),
        # `just release-next patch` and `major`.
        ("0.2.0", "0.2.1.dev0"),
        ("0.2.9", "1.0.0.dev0"),
    ],
)
def test_accepts_what_the_release_recipes_change(
    tmp_path: Path, old: str, new: str
) -> None:
    change = PullRequest(tmp_path, old, "v0.1.0", f"v{old}")
    change.set_version(new)
    change.commit()
    result = change.check()
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"only the project version changes, from {old} to {new}\n"


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        ("0.2.0.dev0", "0.2.0.dev1", "no release recipe"),
        ("0.2.0.dev0", "0.2.0rc1", "no release recipe"),
        ("0.2.0.dev0", "0.2.1", "no release recipe"),
        ("0.2.0.dev0", "0.02.0", "no release recipe"),
        ("0.2.0.dev0", "nonsense", "no release recipe"),
        ("0.2.0a1", "0.2.0", "no release recipe"),
        ("0.2.0", "0.2.1", "no release recipe"),
        ("0.2.0", "0.2.0.dev0", "no release recipe"),
        ("0.2.0", "0.2.2.dev0", "no release recipe"),
        ("0.2.0", "0.3.0.dev1", "no release recipe"),
        ("0.2.0", "0.4.0.dev0", "no release recipe"),
        # Released already, and never released.
        ("0.1.0.dev0", "0.1.0", "tag v0.1.0 is already on origin"),
        ("0.1.1", "0.2.0.dev0", "tag v0.1.1 is not on origin"),
    ],
)
def test_refuses_a_transition_no_recipe_makes(
    tmp_path: Path, old: str, new: str, reason: str
) -> None:
    change = PullRequest(tmp_path, old, "v0.1.0", "v0.2.0")
    change.set_version(new)
    change.commit()
    _refused(change.check(), reason)


def _add(name: str) -> Callable[[PullRequest], None]:
    def add(change: PullRequest) -> None:
        path = change.path / name
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text("anything\n", encoding="utf-8")

    return add


def _edit(name: str, pattern: str, new: str) -> Callable[[PullRequest], None]:
    return lambda change: change.edit(name, pattern, new)


@pytest.mark.parametrize(
    ("extra", "reason"),
    [
        pytest.param(
            _edit("pyproject.toml", '"lxml>[^"]*"', '"lxml>=0"'),
            "more in pyproject.toml",
            id="dependency-range",
        ),
        pytest.param(
            _edit("pyproject.toml", r"^dependencies = \[\n", r'\g<0>  "attrs",\n'),
            "more in pyproject.toml",
            id="new-dependency",
        ),
        pytest.param(
            _edit("pyproject.toml", '"uv-build[^"]*"', '"uv-build>=0"'),
            "more in pyproject.toml",
            id="build-setting",
        ),
        pytest.param(
            _edit("pyproject.toml", '"discogskit.cli:app"', '"evil:app"'),
            "more in pyproject.toml",
            id="entry-point",
        ),
        pytest.param(
            _edit("pyproject.toml", r"\Z", "# A comment.\n"),
            "more in pyproject.toml",
            id="comment-line",
        ),
        pytest.param(
            _edit("pyproject.toml", '^version = "0.2.0"$', r"\g<0> # A comment."),
            "more in pyproject.toml",
            id="comment-beside-the-version",
        ),
        pytest.param(
            _edit("uv.lock", "sha256:[0-9a-f]+", "sha256:0"),
            "more in uv.lock",
            id="lockfile-hash",
        ),
        pytest.param(
            _edit("uv.lock", r'(^name = "lxml"\nversion = ")[^"]*', r"\g<1>0"),
            "more in uv.lock",
            id="locked-dependency",
        ),
        pytest.param(
            _add("scripts/check_version_only.py"), "a file other than", id="script"
        ),
        pytest.param(
            _add(".github/workflows/qa.yml"), "a file other than", id="workflow"
        ),
        pytest.param(
            _add("src/discogskit/new\n::file.py"), "a file other than", id="extra-file"
        ),
        pytest.param(
            lambda change: (change.path / "uv.lock").chmod(0o755),
            "more to uv.lock",
            id="file-mode",
        ),
        pytest.param(
            lambda change: (change.path / "uv.lock").unlink(),
            "more to uv.lock",
            id="file-removed",
        ),
        pytest.param(
            lambda change: (change.path / "uv.lock").write_bytes(b"\xff not TOML"),
            "uv.lock could not be read",
            id="not-toml",
        ),
    ],
)
def test_refuses_anything_beside_the_version(
    tmp_path: Path, extra: Callable[[PullRequest], None], reason: str
) -> None:
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0")
    extra(change)
    change.commit()
    _refused(change.check(), reason)


@pytest.mark.parametrize("name", ["pyproject.toml", "uv.lock"])
def test_refuses_a_change_to_one_file_alone(tmp_path: Path, name: str) -> None:
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0", name)
    change.commit()
    _refused(change.check(), "does not change both")


def test_refuses_versions_that_differ(tmp_path: Path) -> None:
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0", "pyproject.toml")
    change.set_version("0.2.1", "uv.lock")
    change.commit()
    _refused(change.check(), "do not name the same version")


def test_refuses_the_version_of_another_package(tmp_path: Path) -> None:
    """The one line that changes has the right text, in the wrong package."""
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.git("switch", "--quiet", "main")
    other = '[[package]]\nname = "other"\nversion = "0.2.0.dev0"\n\n'
    change.edit("uv.lock", r"^\[\[package\]\]\n", rf"{other}\g<0>")
    change.commit()
    change.git("push", "--quiet", "origin", "main")
    change.git("switch", "--quiet", "--force-create", "change")
    change.set_version("0.2.0", "pyproject.toml")
    change.edit("uv.lock", r'^version = "0\.2\.0\.dev0"', 'version = "0.2.0"')
    change.commit()
    _refused(change.check(), "more in uv.lock")


def test_refuses_a_package_that_is_not_the_editable_one(tmp_path: Path) -> None:
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.git("switch", "--quiet", "main")
    change.edit("uv.lock", r'editable = "\."', 'virtual = "."')
    change.commit()
    change.git("push", "--quiet", "origin", "main")
    change.git("switch", "--quiet", "--force-create", "change")
    change.set_version("0.2.0")
    change.commit()
    _refused(change.check(), "uv.lock could not be read")


def test_each_new_head_is_judged_again(tmp_path: Path) -> None:
    """The whole change counts, not the last commit, in both directions."""
    change = PullRequest(tmp_path, "0.2.0.dev0")
    _add("README.md")(change)
    change.commit()
    change.set_version("0.2.0")
    change.commit()
    _refused(change.check(), "a file other than")

    (change.path / "README.md").unlink()
    change.commit()
    assert change.check().returncode == 0

    _add("README.md")(change)
    change.commit()
    _refused(change.check(), "a file other than")


def test_a_new_base_is_judged_again(tmp_path: Path) -> None:
    """A merge into an earlier main proves nothing, and what main gained is not part of the change."""
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0")
    change.commit()
    head = change.git("rev-parse", "change")
    merge = change.merge()
    assert change.run(merge, head).returncode == 0

    change.git("switch", "--quiet", "main")
    _add("README.md")(change)
    change.commit()
    change.git("push", "--quiet", "origin", "main")
    _refused(change.run(merge, head), "not the current tip of main")
    assert change.check().returncode == 0


def test_refuses_a_change_main_holds_too(tmp_path: Path) -> None:
    """The merge hides it, until main reverts it and the same head brings it back."""
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0")
    _add("README.md")(change)
    change.commit()
    change.git("switch", "--quiet", "main")
    _add("README.md")(change)
    change.commit()
    change.git("push", "--quiet", "origin", "main")
    assert "README.md" not in change.git("diff", "--name-only", "main", change.merge())
    _refused(change.check(), "a file other than")


def test_refuses_the_merge_of_an_earlier_head(tmp_path: Path) -> None:
    change = PullRequest(tmp_path, "0.2.0.dev0")
    change.set_version("0.2.0")
    change.commit()
    merge = change.merge()
    _add("README.md")(change)
    change.commit()
    head = change.git("rev-parse", "change")
    _refused(change.run(merge, head), "is not the merge of")


class TestUnavailable:
    """What can't be read is refused, never assumed."""

    @pytest.fixture
    def change(self, tmp_path: Path) -> PullRequest:
        change = PullRequest(tmp_path, "0.2.0.dev0")
        change.set_version("0.2.0")
        change.commit()
        return change

    def test_a_commit_that_is_no_merge(self, change: PullRequest) -> None:
        head = change.git("rev-parse", "change")
        _refused(change.run(head, head), "is not the merge of")

    def test_a_shallow_clone(self, change: PullRequest) -> None:
        """Git can take the wrong commit for the one the branch started at."""
        base = change.git("rev-parse", "main")
        (change.path / ".git" / "shallow").write_text(f"{base}\n")
        _refused(change.check(), "shallow clone")

    def test_an_unknown_commit(self, change: PullRequest) -> None:
        _refused(change.run("0" * 40, "0" * 40), "git rev-list failed")

    def test_missing_arguments(self, change: PullRequest) -> None:
        _refused(change.run("HEAD"), "usage: ")

    def test_no_origin(self, change: PullRequest) -> None:
        change.git("remote", "set-url", "origin", str(change.path / "nowhere"))
        _refused(change.check(), "git ls-remote failed")
