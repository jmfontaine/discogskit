"""Prepare a fixed local qualification corpus and inspect each database before it is dropped."""

from __future__ import annotations

import gzip
import hashlib
import re
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from .. import results
from . import (
    adapters,
    catalog_facts,
    corpus,
    fixtures,
    objects,
    postgres,
    release_facts,
)
from .evidence import Evidence

_VALID = ("ordinary", "unusual", "upstream", "real")
Sample = tuple[fixtures.Dump, ...]


class Suite:
    def __init__(
        self,
        directory: Path,
        source: Path,
        limits: dict[str, int],
        *,
        releases_only: bool = False,
    ) -> None:
        self.samples = corpus.synthetic()
        self.provenance: dict[str, Any] = {}
        for name, path in (
            ("upstream", directory / "installed/xml2db/source/tests/fixtures"),
            ("real", source),
        ):
            self.samples[name], self.provenance[name] = corpus.extracts(
                path, upstream=name == "upstream", releases_only=releases_only
            )
        self.inventory = {}
        for name, sample in self.samples.items():
            files = []
            remaining = limits["max_xml_mib"] * 1024**2
            if sum(len(d.payload) for d in sample) > limits["max_gz_mib"] * 1024**2:
                raise ValueError(f"{name} exceeds max_gz_mib")
            for dump in sample:
                meta: dict[str, Any] = {
                    "entity": dump.entity,
                    "filename": dump.filename,
                    "gz_bytes": len(dump.payload),
                    "gz_sha256": hashlib.sha256(dump.payload).hexdigest(),
                    "ids": list(dump.ids),
                }
                # Invalid archives are test inputs, not trusted reference documents.
                if name in _VALID or name == "dangling":
                    xml = gzip.decompress(dump.payload)
                    remaining -= len(xml)
                    if remaining < 0:
                        raise ValueError(f"{name} exceeds max_xml_mib")
                    meta.update(
                        xml_bytes=len(xml), xml_sha256=hashlib.sha256(xml).hexdigest()
                    )
                files.append(meta)
            self.inventory[name] = files

    def expand(self, matrix: list[dict[str, Any]]) -> list[dict[str, Any]]:
        cases = []
        for base in matrix:
            for name, dumps in self.samples.items():
                workload = base["workload"]
                profile = base["profile"]
                if base["status"] == "unsupported" and name != "ordinary":
                    continue
                if name == "dangling":
                    if workload != "complete":
                        continue
                elif name not in _VALID:
                    if profile != "standard" or workload != dumps[0].entity:
                        continue
                elif profile == "foreign-keys" and name not in ("ordinary", "unusual"):
                    # Extracts are not referentially closed. Use the closed synthetic case.
                    continue
                cases.append(base | {"corpus": name, "id": f"{len(cases) + 1:06d}"})
        return cases

    def inputs(self, case: dict[str, Any]) -> Sample:
        return tuple(
            d
            for d in self.samples[case["corpus"]]
            if case["workload"] in ("complete", d.entity)
        )

    def save(self, output: Path) -> None:
        # Real extracts are private; only the hashes and selection metadata belong in a report.
        for key in ("real", "upstream"):
            root = output / "samples" / key
            root.mkdir(mode=0o700, parents=True)
            for dump in self.samples[key]:
                (root / dump.filename).write_bytes(dump.payload)
        results.save(
            output / "corpus.json",
            {"inputs": self.inventory, "sources": self.provenance},
        )


def _expect_rejection(case: dict[str, Any]) -> bool:
    if case["corpus"] == "dangling":
        return case["tool"].startswith("xml2db-") and case["profile"] == "foreign-keys"
    return case["corpus"] not in _VALID


def inspect(
    case: dict[str, Any], path: Path, plan: adapters.Plan, db: postgres.Database
) -> None:
    if _expect_rejection(case):
        return
    inspection = objects.inspect(plan, db)
    results.save(path / "inspection.json", inspection)
    case["objects_valid"] = inspection["valid"]
    if not inspection["valid"]:
        return
    tables = db.rows()
    evidence = Evidence()
    for dump in plan.inputs:
        records = list(ET.fromstring(gzip.decompress(dump.payload)))
        check = (
            release_facts.check if dump.entity == "releases" else catalog_facts.check
        )
        check(dump.entity, records, tables, plan.tool, evidence)
    results.save(path / "coverage.json", evidence.fields)
    differences = {
        k: v for k, v in evidence.fields.items() if v["status"] != "preserved"
    }
    results.save(path / "differences.json", differences)
    case["coverage"] = dict(Counter(d["status"] for d in evidence.fields.values()))
    case["core_mismatch"] = any(
        d.get("core") and d["status"] == "incorrect" for d in differences.values()
    )


# Only credit a diagnostic about the defect actually supplied. A bad database
# connection or a failure to invoke a tool is not evidence it validates input.
_REJECTIONS = {
    "checksum-gzip": r"failed to decompress|bad gzip checksum",
    "dangling": r'violates foreign key constraint "release_artist_fk_artist"',
    "duplicate-id": r"duplicate releases id:\s*901|key \(id\)=\(901\) is duplicated",
    "invalid-number": r"invalid main release '12abc'|invalid input syntax for type integer: \"12abc\"",
    "malformed-xml": r"malformed artists xml",
    "missing-id": r"missing (or empty )?id",
    "overflow-number": r"invalid main release '2147483648'|2147483648. is out of range for type integer",
    "truncated-gzip": r"failed to decompress|unexpected end of file|invalid gzip: truncated",
    "truncated-xml": r"unclosed <artist>",
}


def assess(case: dict[str, Any], stages: dict[str, Any], path: Path) -> str:
    """Keep a rejection distinct from an unrecognized failure, signal or silent acceptance."""
    status = case["status"]
    negative = _expect_rejection(case)
    if status in ("execution-error", "sql-error"):
        stage = case["stage"]
        code = stages[stage]["returncode"]
        if code < 0 or code >= 128:
            return "crash"
        log = " ".join((path / f"{stage}.log").read_text(errors="replace").split())
        # The importer surfaces COPY errors as psycopg2 exceptions. Keep the
        # database rejection distinct from an exporter crashing on the XML.
        if stage == "import" and not negative:
            violation = re.search(
                r'null value in column "([a-z_]+)" of relation "([a-z_]+)" violates not-null constraint',
                log,
            )
            if violation:
                column, table = violation.groups()
                case["rejection"] = f"NOT NULL: {table}.{column}"
                return "rejected"
        diagnosed = negative and re.search(
            _REJECTIONS[case["corpus"]], log, re.IGNORECASE
        )
        if stage == "import" and diagnosed and "psycopg2.errors." in log:
            return "rejected"
        # An unhandled exporter exception is a crash even when its stack
        # trace happens to mention the defect. A controlled error is not.
        if re.search(
            r"(?i)traceback \(most recent call last\)|unhandled exception", log
        ):
            return "crash"
        if diagnosed:
            return "rejected"
        return status
    if status == "verification-error":
        return "incorrect"
    if status != "completed":
        return status
    if negative or not case.get("objects_valid") or case["core_mismatch"]:
        return "incorrect"
    coverage = case["coverage"]
    if coverage.get("incorrect") or not coverage.get("preserved"):
        return "incorrect"
    if any(coverage.get(key) for key in ("partial", "unsupported", "transformed")):
        return "difference"
    return "pass"


def _eligibility(group: list[dict[str, Any]]) -> str:
    if all(case["status"] == "unsupported" for case in group):
        return "unsupported"
    verdict = "qualified"
    for case in group:
        result = case.get("assessment", case["status"])
        if result in (
            "adapter-error",
            "infrastructure-error",
            "cleanup-error",
            "isolation-error",
            "not-run",
            "interrupted",
        ):
            return "disqualified"
        if _expect_rejection(case):
            if result != "rejected":
                verdict = "reference only"
        elif (
            case.get("core_mismatch")
            or case.get("objects_valid") is False
            or result not in ("pass", "difference", "incorrect")
        ):
            return "disqualified"
        elif result == "incorrect":
            if case["status"] != "completed":
                return "disqualified"
            verdict = "reference only"
    return verdict


def report(output: Path, run: dict[str, Any]) -> bool:
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    coverage = {}
    for case in run["cases"]:
        groups[case["tool"], case["profile"], case["workload"]].append(case)
        path = output / "runs" / case["id"] / "coverage.json"
        if path.is_file():
            coverage[case["id"]] = results.read(path)
    rows: list[dict[str, Any]] = []
    for (tool, profile, workload), group in groups.items():
        verdict = _eligibility(group)
        if run["abort"] and verdict != "unsupported":
            verdict = "disqualified"
        rows.append(
            {
                "eligibility": verdict,
                "corpora": [case["corpus"] for case in group],
                "profile": profile,
                "tool": tool,
                "workload": workload,
                "cases": [case["id"] for case in group],
            }
        )
    results.save(output / "coverage.json", coverage)
    # A qualifying platform, tool, input or harness change requires another qualification.
    artifacts = {
        name: hashlib.sha256((output / name).read_bytes()).hexdigest()
        for name in (
            "corpus.json",
            "coverage.json",
            "environment.json",
            "plan.json",
            "postgresql.json",
            "results.json",
            "tools.json",
        )
        if (output / name).is_file()
    }
    results.save(
        output / "qualification.json",
        {"artifacts": artifacts, "groups": rows, "status": run["status"]},
    )
    lines = [
        "",
        "## Qualification",
        "",
        "Only qualified standard release loads are candidates for headline timing on this platform. Requalify after changing the data, build or host. Keep samples and logs private.",
        "Foreign-key results cover synthetic inputs only, not real extracts.",
        "",
        "| Tool | Profile | Workload | Eligibility | Exceptions (run: outcome) |",
        "|---|---|---|---|---|",
    ]
    for row in rows:
        group = groups[row["tool"], row["profile"], row["workload"]]
        exceptions = [
            f"{c['id']} {c['corpus']}: {c.get('rejection', c.get('assessment', c['status']))}"
            for c in group
            if c.get("assessment") != ("rejected" if _expect_rejection(c) else "pass")
        ]
        lines.append(
            f"| {row['tool']} | {row['profile']} | {row['workload']} | {row['eligibility']} | {', '.join(exceptions) or '-'} |"
        )
    with (output / "summary.md").open("a", encoding="utf-8") as stream:
        stream.write("\n".join(lines) + "\n")
    return not run["abort"] and all(
        row["eligibility"] in ("qualified", "unsupported") for row in rows
    )
