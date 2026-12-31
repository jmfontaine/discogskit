"""The native discogs-xml2db workflow, with its Python or .NET exporter.

One export per selection, then upstream's table script, CSV importer and constraint and index scripts, unmodified.
``psql`` runs the scripts directly because upstream's wrapper doesn't stop on SQL errors.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

from . import fixtures, postgres
from .adapters import (
    AdapterError,
    Plan,
    Stage,
    Unsupported,
    VerificationError,
    probe,
)

# What each exporter writes for an entity, the root table first. Anything else in the CSV output is an error.
_CSV_TABLES = {
    "artists": (
        "artist",
        "artist_alias",
        "artist_namevariation",
        "artist_url",
        "artist_image",
        "group_member",
    ),
    "labels": ("label", "label_url", "label_image"),
    "masters": (
        "master",
        "master_artist",
        "master_video",
        "master_genre",
        "master_style",
        "master_image",
    ),
    "releases": (
        "release",
        "release_artist",
        "release_company",
        "release_format",
        "release_genre",
        "release_identifier",
        "release_image",
        "release_label",
        "release_style",
        "release_track",
        "release_track_artist",
        "release_video",
    ),
}
# Only the Python exporter writes this one.
_PYTHON_ONLY = {"artists": ("artist_group",)}


def _declared(script: Path, statement: str) -> frozenset[str]:
    """The names an upstream script creates. Each statement must be understood, or verification would skip it."""
    try:
        text = re.sub(r"--[^\n]*", "", script.read_text(encoding="utf-8-sig"))
    except OSError as exc:
        raise AdapterError(f"Cannot read upstream {script.name}: {exc}") from exc
    names = set()
    for part in text.split(";"):
        if not part.strip():
            continue
        match = re.match(statement, part.strip(), re.IGNORECASE)
        if not match:
            raise AdapterError(f"Unrecognized statement in upstream {script.name}")
        names.add(match[1].lower())
    if not names:
        raise AdapterError(f"Upstream {script.name} is empty")
    return frozenset(names)


def _constraint(kind: str) -> str:
    return rf"ALTER\s+TABLE\s+\w+\s+ADD\s+CONSTRAINT\s+(\w+)\s+{kind}\s+KEY\b"


def _load(installation: Path) -> Xml2db:
    """Read what a prepared installation declares, without running any of it."""
    tool = installation.name
    # Both exporters share the SQL scripts and the importer of the one source tree.
    shared = installation.parent / "xml2db"
    source = shared / "source"
    python = shared / "venv/bin/python"
    python_readonly = (shared, Path(sys.base_prefix))
    if tool == "xml2db-python":
        exporter = (str(python), str(source / "run.py"))
        exporter_readonly = python_readonly
    elif tool == "xml2db-dotnet":
        exporter = (str(installation / "discogs"),)
        exporter_readonly = (installation,)
    else:
        raise ValueError(f"Unknown discogs-xml2db installation: {tool}")
    for name in (
        "discogsxml2db/exporter.py",
        "postgresql/dbconfig.py",
        "postgresql/importcsv.py",
    ):
        if not (source / name).is_file():
            raise AdapterError(f"Missing upstream {name}")
    sql = source / "postgresql/sql"
    return Xml2db(
        exporter=exporter,
        exporter_readonly=exporter_readonly,
        foreign_keys=_declared(sql / "CreateFKConstraints.sql", _constraint("FOREIGN")),
        indexes=_declared(
            sql / "CreateIndexes.sql", r"CREATE\s+(?:UNIQUE\s+)?INDEX\s+(\w+)\s+ON\b"
        ),
        primary_keys=_declared(sql / "CreatePrimaryKeys.sql", _constraint("PRIMARY")),
        python=python,
        python_readonly=python_readonly,
        source=source,
        tables=_declared(sql / "CreateTables.sql", r"CREATE\s+TABLE\s+(\w+)\s*\("),
        tool=tool,
    )


def inspect(installation: Path, limits: dict[str, int]) -> Xml2db:
    adapter = _load(installation)
    # The .NET exporter's --help exits 1, so only check that it starts.
    python = adapter.tool == "xml2db-python"
    output = probe(
        adapter.tool,
        (*adapter.exporter, "--help" if python else "--version"),
        limits,
        adapter.exporter_readonly,
    )
    expected = r"(?s).*<INPUT_FILE>.*" if python else r"\d+\.\d+\.\d+[\w.+-]*"
    if not re.fullmatch(expected, output.strip()):
        raise AdapterError(f"{adapter.tool}: unrecognized exporter output")
    return adapter


@dataclass(frozen=True)
class Xml2db:
    exporter: tuple[str, ...]
    exporter_readonly: tuple[Path, ...]
    foreign_keys: frozenset[str]
    indexes: frozenset[str]
    primary_keys: frozenset[str]
    python: Path
    python_readonly: tuple[Path, ...]
    source: Path
    tables: frozenset[str]
    tool: str

    def plan(self, workload: str, profile: str, dsn: str) -> Plan:
        inputs = fixtures.inputs(workload)
        if profile == "foreign-keys":
            if workload != "complete":
                raise Unsupported("Foreign keys require the complete workload")
        elif profile == "unlogged":
            raise Unsupported(f"{self.tool} does not support unlogged")
        elif profile != "standard":
            raise ValueError(f"Unknown comparison profile: {profile}")
        export = Stage(
            command=(*self.exporter, *(dump.filename for dump in inputs)),
            database=False,
            name="export",
            readonly=self.exporter_readonly,
        )
        load = Stage(
            command=(),
            database=True,
            name="import",
            readonly=self.python_readonly,
            resolve=partial(self._import_command, inputs),
        )
        stages = [
            export,
            self._sql_stage("create-tables", "CreateTables.sql"),
            load,
            self._sql_stage("create-primary-keys", "CreatePrimaryKeys.sql"),
        ]
        if profile == "foreign-keys":
            stages.append(
                self._sql_stage("create-foreign-keys", "CreateFKConstraints.sql")
            )
        stages.append(self._sql_stage("create-indexes", "CreateIndexes.sql"))
        return Plan(
            inputs=inputs,
            profile=profile,
            setup=self._configure,
            stages=tuple(stages),
            tool=self.tool,
            workload=workload,
        )

    def _sql_stage(self, name: str, script: str) -> Stage:
        directory = self.source / "postgresql/sql"
        return Stage(
            command=(),
            database=True,
            name=name,
            readonly=(directory,),
            resolve=partial(self._sql_command, directory / script),
        )

    @staticmethod
    def _sql_command(
        script: Path, work: Path, db: postgres.Database
    ) -> tuple[str, ...]:
        return (
            str(db.psql),
            "-X",
            "-w",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            db.dsn,
            "-f",
            str(script),
        )

    def _configure(self, config: Path, db: postgres.Database) -> None:
        """The importer only reads a configuration next to itself, so give the case its own copy."""
        shutil.copytree(
            self.source / "discogsxml2db",
            config / "discogsxml2db",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        importer = config / "postgresql"
        importer.mkdir()
        for name in ("dbconfig.py", "importcsv.py"):
            shutil.copyfile(self.source / "postgresql" / name, importer / name)
        dsn = urlsplit(db.dsn)
        query = dict(parse_qsl(dsn.query))
        # No password here: libpq takes it from PGPASSWORD.
        (importer / "postgresql.conf").write_text(
            "[DATABASE]\n"
            f"host={query['host']}\n"
            f"port={query['port']}\n"
            f"name={dsn.path.removeprefix('/')}\n"
            f"user={db.user}\n"
            "\n[schemas]\ndiscogs=public\n"
        )

    def _import_command(
        self, inputs: tuple[fixtures.Dump, ...], work: Path, db: postgres.Database
    ) -> tuple[str, ...]:
        extra = _PYTHON_ONLY if self.tool == "xml2db-python" else {}
        expected = [
            f"{table}.csv"
            for dump in inputs
            for table in (*_CSV_TABLES[dump.entity], *extra.get(dump.entity, ()))
        ]
        unexpected = sorted({path.name for path in work.glob("*.csv*")} - {*expected})
        if unexpected:
            raise VerificationError(f"Unexpected export: {', '.join(unexpected)}")
        for name in expected:
            path = work / name
            if path.is_symlink() or not path.is_file():
                raise VerificationError(f"Missing CSV export: {name}")
        importer = work.parent / "config/postgresql/importcsv.py"
        return (str(self.python), str(importer), *expected)

    def verify(self, plan: Plan, db: postgres.Database) -> None:
        # Identifiers come only from the fixed entity set. Roots of unselected entities must stay empty.
        ids = {dump.entity: list(dump.ids) for dump in plan.inputs}
        roots = ", ".join(
            f"'{entity}', ARRAY(SELECT id FROM public.{tables[0]} "
            f"ORDER BY id LIMIT {len(ids.get(entity, ())) + 1})"
            for entity, tables in _CSV_TABLES.items()
        )
        try:
            observed = json.loads(
                db.query(f"""
                SELECT json_build_object(
                    'roots', json_build_object({roots}),
                    'tables', (SELECT json_object_agg(relname, relpersistence)
                        FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'),
                    'constraints', (SELECT json_agg(json_build_array(
                        conname, contype, convalidated AND conenforced))
                        FROM pg_constraint
                        WHERE connamespace = 'public'::regnamespace AND contype IN ('p', 'f')),
                    'indexes', (SELECT json_agg(relname)
                        FROM pg_index JOIN pg_class ON pg_class.oid = indexrelid
                        WHERE relnamespace = 'public'::regnamespace AND indisvalid)
                )
            """)
            )
        except (RuntimeError, ValueError) as exc:
            raise VerificationError(f"Cannot read loaded tables: {exc}") from exc
        for entity, actual in observed["roots"].items():
            if actual != ids.get(entity, []):
                raise VerificationError(f"Unexpected {entity} root IDs")
        tables = observed["tables"] or {}
        for table, persistence in tables.items():
            if persistence != "p":
                raise VerificationError(
                    f"Unexpected persistence for {table}: {persistence}"
                )
        constraints = observed["constraints"] or []
        primary = {name for name, kind, valid in constraints if kind == "p" and valid}
        foreign = {name for name, kind, valid in constraints if kind == "f" and valid}
        for what, missing in (
            ("tables", self.tables - tables.keys()),
            ("primary keys", self.primary_keys - primary),
            ("indexes", self.indexes - set(observed["indexes"] or ())),
        ):
            if missing:
                raise VerificationError(f"Missing {what}: {', '.join(sorted(missing))}")
        if plan.profile != "foreign-keys":
            if any(kind == "f" for _, kind, _ in constraints):
                raise VerificationError(f"Unexpected foreign keys for {plan.profile}")
        elif missing := self.foreign_keys - foreign:
            raise VerificationError(
                f"Missing validated, enforced foreign keys: {', '.join(sorted(missing))}"
            )
