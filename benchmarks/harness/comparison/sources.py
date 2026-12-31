"""Resolve moving references once per comparison. Never fetch a branch or tag by name after that."""

from __future__ import annotations

import re
from typing import Any

from .. import plan

REPOSITORIES = {
    "discogskit": "https://github.com/jmfontaine/discogskit.git",
    "xml2db": "https://github.com/philipmat/discogs-xml2db.git",
}
TOOLS = (
    "discogskit-stable",
    "discogskit-previous",
    "discogskit-main",
    "xml2db-python",
    "xml2db-dotnet",
)
_RELEASE = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


def validate(spec: dict[str, Any]) -> None:
    fields = ("tools", "execution")
    plan._fields(spec, fields, fields)
    plan._choices("tools", spec["tools"], TOOLS)
    limits = spec["execution"]
    fields = ("timeout_seconds", "max_workspace_mib")
    plan._fields(limits, fields, fields)
    plan._number("timeout_seconds", limits["timeout_seconds"], 600)
    plan._number("max_workspace_mib", limits["max_workspace_mib"], 1024)


def resolve(tools: list[str], listings: dict[str, str]) -> dict[str, dict[str, str]]:
    """Read git ls-remote output. Annotated tag objects are not their target commits."""
    sources = {}
    for repo, listing in listings.items():
        refs = {
            name: oid for oid, name in (line.split() for line in listing.splitlines())
        }
        if repo == "xml2db":
            sources[repo] = {"commit": refs["HEAD"], "ref": "HEAD"}
            continue
        releases = sorted(
            (
                tuple(map(int, match.groups())),
                name,
            )
            for name in refs
            if name.startswith("refs/tags/")
            and (match := _RELEASE.fullmatch(name.removeprefix("refs/tags/")))
        )
        for index, role in enumerate(("stable", "previous"), start=1):
            key = f"discogskit-{role}"
            if key not in tools:
                continue
            if len(releases) < index:
                raise ValueError(f"No {role} stable release of discogskit")
            tag = releases[-index][1]
            sources[key] = {
                "commit": refs.get(f"{tag}^{{}}", refs[tag]),
                "ref": tag.removeprefix("refs/tags/"),
            }
        if "discogskit-main" in tools:
            sources["discogskit-main"] = {
                "commit": refs["refs/heads/main"],
                "ref": "main",
            }
    check_sources(tools, sources)
    return sources


def check_sources(tools: list[str], sources: dict[str, dict[str, str]]) -> None:
    expected = {"xml2db" if tool.startswith("xml2db-") else tool for tool in tools}
    if set(sources) != expected:
        raise ValueError("Frozen sources do not match requested tools")
    for key, source in sources.items():
        expected_ref = {"xml2db": "HEAD", "discogskit-main": "main"}.get(key)
        ref = source["ref"]
        if not re.fullmatch("[a-f0-9]{40}", source["commit"]) or not (
            ref == expected_ref if expected_ref else _RELEASE.fullmatch(ref)
        ):
            raise ValueError(f"Invalid source pin for {key}")
