"""Fail unless a pull request changes the project version and nothing else.

Usage::

    python scripts/check_version_only.py <merge-commit> <pull-request-head>

Exit status 0 lets a pull request skip the full QA and the agent review, so only what this script has checked passes.
Anything else exits 1 with the reason on stderr, including whatever it could not read or did not expect.

<merge-commit> is the one GitHub makes of a pull request, ``refs/pull/<n>/merge``. Its first parent must be the tip of
``main`` on ``origin`` and its second <pull-request-head>, so the merge of an earlier base or head is refused. The whole
change counts, never the last commit alone: from the base to the merge, and from the commit the branch started at to its
head. The second one shows what the first hides, a change ``main`` happens to hold too, which the pull request would
bring back if ``main`` reverted it. It needs the whole history, so a shallow clone is refused. In each of the two:

- ``pyproject.toml`` and ``uv.lock`` change, no other file does, and in each only the line of the project's own version;
- both files name the same version, before and after;
- ``just release-prepare`` or ``just release-next`` makes that change of version: ``X.Y.Z.devN`` or ``X.Y.ZrcN`` becomes
  ``X.Y.Z``, whose tag is not on ``origin``, or a release whose tag is on ``origin`` becomes the ``.dev0`` of the next
  patch, minor or major.

Run the copy of this script on the base, as ``qa.yml`` and ``just version-only`` do, so that the old one judges a pull
request that edits it. GitHub still takes ``qa.yml`` from the pull request, which can therefore change what is selected:
the review of that change must catch it. ``just version-only``, run from ``main``, refuses such a pull request.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from typing import Any

BASE = "refs/heads/main"
LOCKFILE = "uv.lock"
MANIFEST = "pyproject.toml"
# What `git diff-tree` says of a regular file whose content alone changed.
MODIFIED = re.compile(r":100644 100644 [0-9a-f]+ [0-9a-f]+ M")
PROJECT = "discogskit"

# ASCII digits without a leading zero, as `uv version` writes them.
_NUMBER = "(0|[1-9][0-9]*)"
RELEASE = re.compile(rf"{_NUMBER}\.{_NUMBER}\.{_NUMBER}")
UNRELEASED = re.compile(rf"({RELEASE.pattern})(\.dev|rc){_NUMBER}")


class NotVersionOnlyError(Exception):
    """Why the pull request does not qualify."""


def git(*args: str) -> bytes:
    result = subprocess.run(["git", *args], capture_output=True, check=False)
    if result.returncode != 0:
        raise NotVersionOnlyError(f"git {args[0]} failed: {result.stderr!r}")
    return result.stdout


def on_origin(ref: str) -> str | None:
    """The object a ref of ``origin`` points to, or None when ``origin`` has no such ref."""
    # A pattern also matches longer refs that end with it, so look for the exact name.
    lines = git("ls-remote", "origin", ref).decode(errors="replace").splitlines()
    refs = {name: sha for sha, _, name in (line.partition("\t") for line in lines)}
    return refs.get(ref)


def base_of(merge: str, head: str) -> str:
    """The base that ``merge`` merges ``head`` into."""
    commits = git("rev-list", "--no-walk", "--parents", merge, "--").decode().split()
    if len(commits) != 3 or commits[2] != head:
        raise NotVersionOnlyError(f"{merge} is not the merge of {head} into its base")
    base = commits[1]
    if on_origin(BASE) != base:
        raise NotVersionOnlyError(
            f"{merge} merges into {base}, which is not the current tip of main"
        )
    return base


def check_files(before: str, after: str) -> None:
    changes = git("diff-tree", "-r", "-z", "--no-renames", before, after)
    fields = changes.decode(errors="replace").split("\0")[:-1]
    files = dict(zip(fields[1::2], fields[::2], strict=True))
    if others := sorted(files.keys() - {MANIFEST, LOCKFILE}):
        raise NotVersionOnlyError(
            f"it changes a file other than {MANIFEST} and {LOCKFILE}: {others[0]!r}"
        )
    if len(files) != 2:
        raise NotVersionOnlyError(f"it does not change both {MANIFEST} and {LOCKFILE}")
    for name, change in files.items():
        if not MODIFIED.fullmatch(change):
            raise NotVersionOnlyError(f"it does more to {name} than edit it")


def versioned(name: str, document: dict[str, Any]) -> dict[str, Any]:
    """The table of a parsed file that holds the project's own version."""
    if name == MANIFEST:
        return document["project"]
    [package] = [p for p in document["package"] if p["name"] == PROJECT]
    if package["source"] != {"editable": "."}:
        raise ValueError(f"{PROJECT} is not the editable package")
    return package


def change_in_file(name: str, *revisions: str) -> tuple[str, str]:
    """The version a file names in each of two revisions, when that is all that differs.

    Compares the text, so that a comment counts, and what it means, so that the version is the project's own.
    """
    before, after = (git("cat-file", "blob", f"{rev}:{name}") for rev in revisions)
    try:
        document, expected = (tomllib.loads(b.decode()) for b in (after, before))
        old = versioned(name, expected)["version"]
        new = versioned(name, document)["version"]
        versioned(name, expected)["version"] = new
    except (KeyError, TypeError, ValueError) as error:
        raise NotVersionOnlyError(f"{name} could not be read: {error!r}") from error
    lines = before.split(b"\n"), after.split(b"\n")
    changed = [pair for pair in zip(*lines, strict=False) if pair[0] != pair[1]]
    line = tuple(f'version = "{version}"'.encode() for version in (old, new))
    if len(lines[0]) != len(lines[1]) or changed != [line] or document != expected:
        raise NotVersionOnlyError(
            f"it changes more in {name} than the project's version"
        )
    return old, new


def change_of_version(before: str, after: str) -> tuple[str, str]:
    """The project version in each of two commits, when that is all that differs."""
    check_files(before, after)
    manifest = change_in_file(MANIFEST, before, after)
    if change_in_file(LOCKFILE, before, after) != manifest:
        raise NotVersionOnlyError(
            f"{MANIFEST} and {LOCKFILE} do not name the same version"
        )
    return manifest


def check_transition(old: str, new: str) -> None:
    if (unreleased := UNRELEASED.fullmatch(old)) and unreleased[1] == new:
        if on_origin(f"refs/tags/v{new}"):
            raise NotVersionOnlyError(f"tag v{new} is already on origin")
        return
    if released := RELEASE.fullmatch(old):
        major, minor, patch = map(int, released.groups())
        if new in {
            f"{major}.{minor}.{patch + 1}.dev0",
            f"{major}.{minor + 1}.0.dev0",
            f"{major + 1}.0.0.dev0",
        }:
            if not on_origin(f"refs/tags/v{old}"):
                raise NotVersionOnlyError(f"tag v{old} is not on origin")
            return
    raise NotVersionOnlyError(
        f"no release recipe changes the version from {old!r} to {new!r}"
    )


def check(args: list[str]) -> str:
    if len(args) != 2:
        raise NotVersionOnlyError(
            "usage: check_version_only.py <merge-commit> <pull-request-head>"
        )
    merge, head = args
    base = base_of(merge, head)
    if git("rev-parse", "--is-shallow-repository").strip() != b"false":
        raise NotVersionOnlyError("the history is incomplete: this is a shallow clone")
    old, new = change_of_version(base, merge)
    start = git("merge-base", "--all", base, head).decode().split()
    if len(start) != 1 or change_of_version(start[0], head) != (old, new):
        raise NotVersionOnlyError(f"{head} does not make the same change on its own")
    check_transition(old, new)
    return f"only the project version changes, from {old} to {new}"


def main() -> None:
    try:
        print(check(sys.argv[1:]))
    except (NotVersionOnlyError, OSError) as error:
        print(f"check_version_only: {error}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
