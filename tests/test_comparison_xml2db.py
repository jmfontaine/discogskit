"""Keep the discogs-xml2db workflow from silently skipping CSV files, SQL scripts or constraints."""

from __future__ import annotations

import configparser
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from benchmarks.harness.comparison import adapters, postgres, xml2db

_SQL = {
    "CreateTables.sql": """
        --- roots; a semicolon in a comment is not a statement
        CREATE TABLE artist (id integer);
        CREATE TABLE release (
            id integer, -- e.g. MP3; Album
            qty NUMERIC
        );
    """,
    "CreatePrimaryKeys.sql": "ALTER TABLE artist ADD CONSTRAINT artist_pkey PRIMARY KEY (id);",
    "CreateFKConstraints.sql": (
        "ALTER TABLE release ADD CONSTRAINT release_fk_artist "
        "FOREIGN KEY (id) REFERENCES artist(id);"
    ),
    "CreateIndexes.sql": "CREATE INDEX release_idx_master ON release (id);",
}
_DB = cast(
    postgres.Database,
    SimpleNamespace(
        dsn="postgresql://loader_1@/discogs?host=%2Fprivate%2Ftmp%2Fdk-1&port=5432",
        password="not-for-disk",
        psql=Path("/pg 18/bin/psql"),
        user="loader_1",
    ),
)


def _installation(root: Path, tool: str) -> Path:
    source = root / "xml2db/source"
    for name in (
        "discogsxml2db/exporter.py",
        "discogsxml2db/parser.py",
        "postgresql/dbconfig.py",
        "postgresql/importcsv.py",
    ):
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(f"# {name}\r\n".encode())
    (source / "postgresql/sql").mkdir()
    for name, text in _SQL.items():
        (source / "postgresql/sql" / name).write_text(text)
    return root / tool


def test_native_stage_order_and_sql_commands(tmp_path: Path) -> None:
    adapter = xml2db._load(_installation(tmp_path, "xml2db-dotnet"))
    plan = adapter.plan("complete", "foreign-keys", "dsn")
    assert [stage.name for stage in plan.stages] == [
        "export",
        "create-tables",
        "import",
        "create-primary-keys",
        "create-foreign-keys",
        "create-indexes",
    ]
    # One invocation for all dumps, so the .NET exporter keeps its concurrency.
    assert plan.stages[0].command == (
        str(tmp_path / "xml2db-dotnet/discogs"),
        *(dump.filename for dump in plan.inputs),
    )
    resolve = plan.stages[4].resolve
    assert resolve is not None
    assert resolve(tmp_path / "work", _DB) == (
        "/pg 18/bin/psql",
        "-X",
        "-w",
        "-v",
        "ON_ERROR_STOP=1",
        "-d",
        _DB.dsn,
        "-f",
        str(tmp_path / "xml2db/source/postgresql/sql/CreateFKConstraints.sql"),
    )
    standard = adapter.plan("complete", "standard", "dsn")
    assert "create-foreign-keys" not in {stage.name for stage in standard.stages}


def test_unsupported_profiles_never_become_standard_loads(tmp_path: Path) -> None:
    adapter = xml2db._load(_installation(tmp_path, "xml2db-python"))
    with pytest.raises(adapters.Unsupported, match="complete"):
        adapter.plan("releases", "foreign-keys", "dsn")
    with pytest.raises(adapters.Unsupported, match="unlogged"):
        adapter.plan("artists", "unlogged", "dsn")
    with pytest.raises(ValueError, match="profile"):
        adapter.plan("artists", "--fk", "dsn")


@pytest.mark.parametrize(
    ("tool", "tables"),
    [
        (
            "xml2db-python",
            "artist artist_alias artist_namevariation artist_url artist_image group_member artist_group",
        ),
        (
            "xml2db-dotnet",
            "artist artist_alias artist_namevariation artist_url artist_image group_member",
        ),
    ],
)
def test_importer_gets_exactly_the_exported_files(
    tmp_path: Path, tool: str, tables: str
) -> None:
    adapter = xml2db._load(_installation(tmp_path, tool))
    (load,) = [
        stage
        for stage in adapter.plan("artists", "standard", "dsn").stages
        if stage.name == "import"
    ]
    assert load.resolve is not None
    work = tmp_path / "case/work"
    work.mkdir(parents=True)
    names = [f"{table}.csv" for table in tables.split()]
    for name in names:
        (work / name).touch()
    (work / "discogs_20000101_artists.xml.gz").touch()
    assert load.resolve(work, _DB) == (
        str(tmp_path / "xml2db/venv/bin/python"),
        str(tmp_path / "case/config/postgresql/importcsv.py"),
        *names,
    )

    for stray in ("--help.csv", "artist.csv.bz2"):
        (work / stray).touch()
        with pytest.raises(adapters.VerificationError, match="Unexpected export"):
            load.resolve(work, _DB)
        (work / stray).unlink()
    (work / "artist_url.csv").unlink()
    with pytest.raises(adapters.VerificationError, match=r"Missing.*artist_url"):
        load.resolve(work, _DB)
    (work / "artist_url.csv").symlink_to(work / "artist.csv")
    with pytest.raises(adapters.VerificationError, match=r"Missing.*artist_url"):
        load.resolve(work, _DB)


def test_private_importer_copy_is_unmodified_and_holds_no_password(
    tmp_path: Path,
) -> None:
    adapter = xml2db._load(_installation(tmp_path, "xml2db-dotnet"))
    plan = adapter.plan("artists", "standard", "dsn")
    config = tmp_path / "config"
    config.mkdir()
    assert plan.setup is not None
    plan.setup(config, _DB)

    source = tmp_path / "xml2db/source"
    for name in (
        "discogsxml2db/exporter.py",
        "discogsxml2db/parser.py",
        "postgresql/dbconfig.py",
        "postgresql/importcsv.py",
    ):
        assert (config / name).read_bytes() == (source / name).read_bytes()
    assert not (source / "postgresql/postgresql.conf").exists()
    text = (config / "postgresql/postgresql.conf").read_text()
    assert _DB.password not in text
    parsed = configparser.RawConfigParser()
    parsed.read_string(text)
    assert dict(parsed["DATABASE"]) == {
        "host": "/private/tmp/dk-1",
        "port": "5432",
        "name": "discogs",
        "user": "loader_1",
    }
    assert dict(parsed["schemas"]) == {"discogs": "public"}


@pytest.mark.parametrize(
    "script",
    [
        "ALTER TABLE artist ADD PRIMARY KEY (id);",
        _SQL["CreatePrimaryKeys.sql"] + "\nVACUUM;",
        "-- nothing left",
    ],
)
def test_unverifiable_upstream_sql_is_an_adapter_failure(
    tmp_path: Path, script: str
) -> None:
    installation = _installation(tmp_path, "xml2db-python")
    (tmp_path / "xml2db/source/postgresql/sql/CreatePrimaryKeys.sql").write_text(script)
    with pytest.raises(adapters.AdapterError, match=r"CreatePrimaryKeys\.sql"):
        xml2db._load(installation)


def _loaded() -> dict[str, Any]:
    return {
        "roots": {"artists": [11, 12], "labels": [], "masters": [], "releases": []},
        "tables": {"artist": "p", "release": "p"},
        "constraints": [["artist_pkey", "p", True]],
        "indexes": ["artist_pkey", "release_idx_master"],
    }


def _verify(tmp_path: Path, workload: str, profile: str, observed: object) -> None:
    adapter = xml2db._load(_installation(tmp_path, "xml2db-python"))
    db = SimpleNamespace(query=lambda _: json.dumps(observed))
    adapter.verify(adapter.plan(workload, profile, "dsn"), cast(postgres.Database, db))


def test_verification_accepts_the_declared_schema(tmp_path: Path) -> None:
    _verify(tmp_path, "artists", "standard", _loaded())


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        (
            "roots",
            {"artists": [11], "labels": [], "masters": [], "releases": []},
            "artists root",
        ),
        (
            "roots",
            {"artists": [11, 12], "labels": [21], "masters": [], "releases": []},
            "labels root",
        ),
        ("tables", {"artist": "p", "release": "u"}, "persistence for release"),
        ("tables", {"artist": "p"}, "Missing tables: release"),
        ("constraints", None, "Missing primary keys: artist_pkey"),
        ("indexes", ["artist_pkey"], "Missing indexes: release_idx_master"),
        (
            "constraints",
            [["artist_pkey", "p", True], ["release_fk_artist", "f", True]],
            "Unexpected foreign keys",
        ),
    ],
)
def test_verification_rejects_partial_or_altered_loads(
    tmp_path: Path, field: str, value: object, error: str
) -> None:
    with pytest.raises(adapters.VerificationError, match=error):
        _verify(tmp_path, "artists", "standard", _loaded() | {field: value})


@pytest.mark.parametrize("keys", [[], [["release_fk_artist", "f", False]]])
def test_foreign_key_profile_requires_every_validated_key(
    tmp_path: Path, keys: list[list[object]]
) -> None:
    observed = _loaded() | {
        "roots": {
            "artists": [11, 12],
            "labels": [21, 22],
            "masters": [31],
            "releases": [41],
        },
        "constraints": [["artist_pkey", "p", True], *keys],
    }
    with pytest.raises(adapters.VerificationError, match="release_fk_artist"):
        _verify(tmp_path, "complete", "foreign-keys", observed)
