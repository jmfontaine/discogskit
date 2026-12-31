"""One native load for any supported discogskit revision, without importing its Python API."""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from rich.text import Text

from . import fixtures, postgres
from .adapters import AdapterError, Plan, Stage, Unsupported, VerificationError, probe


def _options(help_text: str) -> frozenset[str]:
    # Only the first column declares an option. Wrapped descriptions can start
    # with another flag, but are indented beyond the border and required marker.
    text = Text.from_ansi(help_text).plain
    options = frozenset(re.findall(r"(?m)^[ \t│*]{0,8}(--[\w-]+)(?=\s|/|$)", text))
    if (
        not re.search(r"Usage:\s+discogskit load\s", text)
        or not {"--dsn", "--help"} <= options
    ):
        raise AdapterError("Unrecognized discogskit load --help output")
    if {"--fk", "--pg-fk"} <= options:
        raise AdapterError("Ambiguous discogskit foreign key options")
    return options


def inspect(installation: Path, limits: dict[str, int]) -> Discogskit:
    executable = installation / "venv/bin/discogskit"
    readonly = (installation, Path(sys.base_prefix))
    help_text = probe(
        installation.name, (str(executable), "load", "--help"), limits, readonly
    )
    return Discogskit(executable, _options(help_text), readonly, installation.name)


@dataclass(frozen=True)
class Discogskit:
    executable: Path
    options: frozenset[str]
    readonly: tuple[Path, ...]
    tool: str

    def plan(self, workload: str, profile: str, dsn: str) -> Plan:
        inputs = fixtures.inputs(workload)
        command = [str(self.executable), "load", "--dsn", dsn]
        if profile == "foreign-keys":
            if workload != "complete":
                raise Unsupported("Foreign keys require the complete workload")
            option = "--pg-fk" if "--pg-fk" in self.options else "--fk"
        elif profile == "unlogged":
            option = "--pg-unlogged"
        elif profile == "standard":
            option = None
        else:
            raise ValueError(f"Unknown comparison profile: {profile}")
        if option:
            if option not in self.options:
                raise Unsupported(f"{self.tool} does not support {profile}")
            command.append(option)
        command.extend(dump.filename for dump in inputs)
        load = Stage(
            command=tuple(command), database=True, name="load", readonly=self.readonly
        )
        return Plan(
            inputs=inputs,
            profile=profile,
            stages=(load,),
            tool=self.tool,
            workload=workload,
        )

    def verify(self, plan: Plan, db: postgres.Database) -> None:
        # Identifiers come only from the fixed fixture set. Do not infer expected rows from the installed parser.
        roots = ", ".join(
            f"'{dump.entity}', ARRAY(SELECT id FROM public.{dump.entity} ORDER BY id LIMIT {len(dump.ids) + 1})"
            for dump in plan.inputs
        )
        try:
            observed = json.loads(
                db.query(f"""
                SELECT json_build_object(
                    'roots', json_build_object({roots}),
                    'tables', (SELECT json_object_agg(relname, relpersistence)
                        FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'),
                    'foreign_keys', (SELECT json_agg(json_build_array(
                        root.relname, fk.convalidated AND fk.conenforced
                        AND root.relnamespace = 'public'::regnamespace
                        AND fk.connamespace = 'public'::regnamespace))
                        FROM pg_constraint fk JOIN pg_class root ON root.oid = fk.confrelid
                        WHERE fk.contype = 'f')
                )
            """)
            )
        except (RuntimeError, ValueError) as exc:
            raise VerificationError(f"Cannot read loaded tables: {exc}") from exc
        tables = observed["tables"] or {}
        for dump in plan.inputs:
            if dump.entity not in tables or observed["roots"][dump.entity] != list(
                dump.ids
            ):
                raise VerificationError(f"Unexpected {dump.entity} root IDs")
        persistence = "u" if plan.profile == "unlogged" else "p"
        for table, actual in tables.items():
            if actual != persistence:
                raise VerificationError(f"Unexpected persistence for {table}: {actual}")
        keys = observed["foreign_keys"] or []
        if plan.profile != "foreign-keys":
            if keys:
                raise VerificationError(f"Unexpected foreign keys for {plan.profile}")
            return
        # Check coverage by family here, not the full native constraint inventory.
        covered = {root for root, valid in keys if valid}
        for dump in plan.inputs:
            if dump.entity not in covered:
                raise VerificationError(
                    f"Missing validated, enforced foreign keys to {dump.entity}"
                )
