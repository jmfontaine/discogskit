"""The large-load check must see every wrong, missing, extra or repeated ID and row, and leak nothing."""

from __future__ import annotations

import gzip
import hashlib
import itertools
import os
import shutil
import struct
import subprocess
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from benchmarks.ci import BenchmarkError
from benchmarks.harness.comparison import adapters, postgres, release_validation, runner
from discogskit.cli import app
from tests.conftest import require_or_skip, write_dump

_NAME = "discogs_20240101_releases.xml.gz"


def _item(path: Path, records: int) -> dict[str, Any]:
    data = path.read_bytes()
    xml = gzip.decompress(data)
    return {
        "entity": "releases",
        "file": path.name,
        "gz_bytes": len(data),
        "gz_sha256": hashlib.sha256(data).hexdigest(),
        "records": records,
        "xml_bytes": len(xml),
        "xml_sha256": hashlib.sha256(xml).hexdigest(),
    }


def _reference(tmp_path: Path, xml: str, records: int) -> release_validation.Reference:
    path = write_dump(tmp_path / _NAME, "releases", xml)
    return release_validation.reference(
        path, _item(path, records), deadline=time.monotonic() + 30
    )


def _digest(*ids: int) -> str:
    return hashlib.sha256(struct.pack(f">{len(ids)}i", *sorted(ids))).hexdigest()


def test_sample_keeps_record_bytes_across_chunks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(release_validation, "_CHUNK_BYTES", 7)
    records = [
        '<release id="30" status="Accepted"><title><![CDATA[A </release>]]></title></release>',
        '<release id="2"/>',
        '<release id="17"><notes>x&#13;&amp;é</notes><!-- <release id="9"> --></release>',
    ]
    reference = _reference(tmp_path, "\n".join(records), 3)

    assert reference.count == 3
    assert reference.ids_sha256 == _digest(2, 17, 30)
    assert reference.sample.ids == (30, 2, 17)
    document = gzip.decompress(reference.sample.payload)
    assert (
        document.split(b"<releases>\n")[1]
        == ("".join(f"{record}\n" for record in records) + "</releases>\n").encode()
    )


def test_sample_spreads_from_first_to_last_record(tmp_path: Path) -> None:
    xml = "".join(f'<release id="{number}"/>' for number in range(1, 251))
    ids = _reference(tmp_path, xml, 250).sample.ids
    assert len(ids) == 100
    assert (ids[0], ids[-1]) == (1, 250)
    assert max(b - a for a, b in itertools.pairwise(ids)) <= 3


@pytest.mark.parametrize(
    ("xml", "records", "message"),
    [
        ('<release id="1"/><release id="1"/>', 2, "Repeated"),
        ('<release id="1"/>', 2, "manifest"),
        ('<release id="1"/><release id="2"/>', 1, "manifest"),
        ('<release id="01"/>', 1, "non-canonical"),
        ('<release id="+1"/>', 1, "non-canonical"),
        ('<release id=" 1"/>', 1, "non-canonical"),
        ('<release id="0"/>', 1, "non-canonical"),
        ('<release id="2147483648"/>', 1, "non-canonical"),
        ("<release><id>1</id></release>", 1, "non-canonical"),
        ('<artist id="1"/>', 1, "Unexpected element"),
        ('<release id="1">', 1, "Cannot read"),
    ],
)
def test_bad_dump_is_rejected(
    tmp_path: Path, xml: str, records: int, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _reference(tmp_path, xml, records)


def test_dtd_and_other_encodings_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / _NAME
    for document, message in (
        ('<!DOCTYPE releases><releases><release id="1"/></releases>', "DTD"),
        (
            '<?xml version="1.0" encoding="ISO-8859-1"?><releases><release id="1"/></releases>',
            "UTF-8",
        ),
    ):
        path.write_bytes(gzip.compress(document.encode()))
        with pytest.raises(ValueError, match=message):
            release_validation.reference(
                path, _item(path, 1), deadline=time.monotonic() + 30
            )


def test_changed_or_truncated_dump_is_rejected_without_its_path(
    tmp_path: Path,
) -> None:
    path = write_dump(tmp_path / _NAME, "releases", '<release id="1"/>')
    item = _item(path, 1)
    for changed in (
        item | {"gz_sha256": "0" * 64},
        item | {"xml_sha256": "0" * 64},
        item | {"gz_bytes": item["gz_bytes"] + 1},
    ):
        with pytest.raises(ValueError, match="manifest|recorded size"):
            release_validation.reference(path, changed, deadline=time.monotonic() + 30)

    path.write_bytes(path.read_bytes()[:-8])
    truncated = item | {"gz_bytes": path.stat().st_size}
    with pytest.raises(ValueError, match="Cannot read") as caught:
        release_validation.reference(path, truncated, deadline=time.monotonic() + 30)
    assert str(tmp_path) not in str(caught.value)


def test_expired_deadline_stops_the_scan(tmp_path: Path) -> None:
    path = write_dump(tmp_path / _NAME, "releases", '<release id="1"/>')
    with pytest.raises(BenchmarkError, match="deadline"):
        release_validation.reference(path, _item(path, 1), deadline=time.monotonic())


@pytest.mark.parametrize("alarm", [False, True])
def test_a_validation_timeout_is_not_evidence_of_bad_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, alarm: bool
) -> None:
    reference = _reference(tmp_path, '<release id="1"/>', 1)
    db = postgres.Database(
        password="offline",
        psql=tmp_path / "psql",
        socket=tmp_path / "socket",
        user="offline",
    )

    def expire(self: postgres.Database, statement: str, *, timeout: int) -> str:
        if alarm:
            raise TimeoutError("Study deadline reached")
        raise subprocess.TimeoutExpired(["psql", "private-statement"], timeout)

    monkeypatch.setattr(postgres.Database, "query", expire)
    with (
        pytest.raises((adapters.CaseError, adapters.InfrastructureError)) as caught,
        adapters._retain_measurements("verification", {}),
    ):
        release_validation.inspect(
            db, reference, "discogskit-main", deadline=time.monotonic() + 10
        )
    assert runner._failure(caught.value) == ("timeout", alarm)
    assert "private-statement" not in str(caught.value)


@pytest.fixture(scope="module")
def pg_bin() -> Path:
    binary = shutil.which("postgres")
    if not binary or not subprocess.check_output(
        [binary, "--version"], env={"LC_ALL": "C"}, timeout=5
    ).startswith(b"postgres (PostgreSQL) 18."):
        require_or_skip("needs native PostgreSQL 18 on PATH", "DISCOGSKIT_REQUIRE_PG18")
    return Path(binary).resolve().parent


def test_native_load_is_verified_and_damage_is_found(
    tmp_path: Path, pg_bin: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    records = "".join(
        f'<release id="{number}" status="Accepted"><title>Title {number}</title>'
        "<artists><artist><id>7</id><name>River</name></artist></artists>"
        "<genres><genre>Rock</genre><genre>Pop</genre></genres>"
        "<tracklist><track><position>1</position><title>Side</title><sub_tracks>"
        "<track><position>1a</position><title>Flow</title></track>"
        "</sub_tracks></track></tracklist></release>\n"
        for number in range(1, 151)
    )
    path = write_dump(tmp_path / _NAME, "releases", records)
    reference = release_validation.reference(
        path, _item(path, 150), deadline=time.monotonic() + 60
    )
    ET.fromstring(gzip.decompress(reference.sample.payload))
    unsampled = min(set(range(1, 151)) - set(reference.sample.ids))
    root = tmp_path / "cluster"
    root.mkdir()
    for name in [name for name in os.environ if name.startswith("PG")]:
        monkeypatch.delenv(name)

    with (
        postgres.cluster(root, binaries=pg_bin, max_cluster_mib=512) as server,
        server.database() as db,
    ):
        monkeypatch.setenv("PGPASSWORD", db.password)
        loaded = CliRunner().invoke(
            app, ["load", str(path), "--dsn", db.dsn, "--parse-workers", "1"]
        )
        assert loaded.exit_code == 0, loaded.output

        def inspect(tool: str = "discogskit-main") -> dict[str, Any]:
            return release_validation.inspect(
                db, reference, tool, deadline=time.monotonic() + 60
            )

        clean = inspect()
        assert clean["verified"]
        assert clean["tables"]["releases"]["rows"] == 150
        assert clean["tables"]["release_tracks"]["rows"] == 300

        db.query("UPDATE releases SET notes = 'altered' WHERE id = 1")
        assert not inspect()["verified"]
        assert inspect("discogskit-previous")["verified"]
        db.query("UPDATE releases SET title = 'altered' WHERE id = 1")
        assert not inspect("discogskit-previous")["verified"]
        db.query("UPDATE releases SET notes = NULL, title = 'Title 1' WHERE id = 1")

        db.query(
            "WITH moved AS (DELETE FROM release_artists RETURNING *) "
            "INSERT INTO release_artists SELECT * FROM moved ORDER BY release_id DESC"
        )
        assert inspect()["tables"] == clean["tables"]

        db.query(
            "INSERT INTO release_artists "
            f"SELECT * FROM release_artists WHERE release_id = {unsampled}"
        )
        duplicated = inspect()["tables"]["release_artists"]
        assert duplicated["rows"] == 151
        assert (
            duplicated["fingerprint"]
            != clean["tables"]["release_artists"]["fingerprint"]
        )

        db.query(
            f"UPDATE release_artists SET release_id = 1000 WHERE release_id = {unsampled}"
        )
        orphaned = inspect()
        assert not orphaned["verified"]
        assert (
            orphaned["coverage"]["releases.child_release_ids"]["status"] == "incorrect"
        )
        assert orphaned["coverage"]["releases.loaded_ids"]["status"] == "preserved"

        db.query(f"UPDATE releases SET id = 1001 WHERE id = {unsampled}")
        renumbered = inspect()["coverage"]["releases.loaded_ids"]
        assert renumbered["status"] == "incorrect"
