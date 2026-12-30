"""Tests for benchmarks/subset.py: dump date resolution and cutting a dump after N records."""

import gzip
import hashlib
import io
import subprocess
import sys
from email.message import Message
from pathlib import Path
from urllib.response import addinfourl

import pytest
from typer.testing import CliRunner

from benchmarks import subset
from benchmarks.harness import dataset
from benchmarks.subset import (
    Cut,
    SubsetError,
    cut,
    cut_file,
    fetch,
    newest_complete,
    parse_listing,
    resolve,
)

FIXTURES = Path(__file__).parent / "fixtures"
PROLOG = b'<?xml version="1.0" encoding="UTF-8"?>\n<releases>\n'
# Bare and self-closing records, with ">" inside an attribute value and in text.
RECORDS = [
    b'<release id="1" status="Accepted"><title>a &gt; b</title></release>',
    b'<release id="2" status="Accepted" notes="x>y"/>',
    b'<release id="3" status="Accepted">\n  <tracklist><track><title>T</title></track></tracklist>\n</release>',
    b'<release id="4" status="Accepted" notes="&gt;"/>',
    b'<release id="5" status="Accepted"><title>Last</title></release>',
]


def _dump(separator: bytes = b"\n", records: list[bytes] = RECORDS) -> bytes:
    return PROLOG + separator.join(records) + separator + b"</releases>\n"


def _cut(
    data: bytes, records: int, chunk_size: int = 1 << 20, entity: str = "releases"
) -> tuple[bytes, Cut]:
    out = io.BytesIO()
    result = cut(io.BytesIO(data), out, entity, records, chunk_size=chunk_size)
    return out.getvalue(), result


class TestListing:
    def test_year_listing(self):
        dumps = parse_listing(
            (FIXTURES / "data_discogs_com_2026.html").read_text(), 2026
        )

        # CHECKSUM files and the parent directory link aren't dumps.
        assert sorted(dumps) == [f"2026{month:02d}01" for month in range(1, 11)]
        assert dumps["20261001"] == {
            entity: f"data/2026/discogs_20261001_{entity}.xml.gz"
            for entity in ("artists", "labels", "masters", "releases")
        }
        assert newest_complete(dumps, ["releases"]) == "20261001"

    def test_newest_complete_skips_dumps_missing_an_entity(self):
        dumps = {
            "20260901": {"artists": "a", "releases": "r"},
            "20261001": {"releases": "r"},
        }

        assert newest_complete(dumps, ["artists", "releases"]) == "20260901"
        assert newest_complete(dumps, ["labels"]) is None

    @pytest.mark.parametrize("date", ["20260231", "2026101", "2026-10-01", "recent"])
    def test_invalid_dump_date(self, date):
        with pytest.raises(SubsetError, match="invalid dump date"):
            resolve(date, ["releases"])


class TestCut:
    @pytest.mark.parametrize("chunk_size", [1, 7, 64, 1 << 20])
    @pytest.mark.parametrize("separator", [b"\n", b"", b"\n<!-- c -->\n"])
    @pytest.mark.parametrize("records", [1, 2, 3, 5])
    def test_keeps_the_first_records_verbatim_then_closes_the_root(
        self, chunk_size, separator, records
    ):
        subset, result = _cut(_dump(separator), records, chunk_size)

        expected = PROLOG + separator.join(RECORDS[:records]) + b"\n</releases>\n"
        assert subset == expected
        assert result == Cut(
            xml_bytes=len(expected), xml_sha256=hashlib.sha256(expected).hexdigest()
        )

    def test_fewer_records_than_the_limit(self):
        with pytest.raises(SubsetError, match="only 5 records, fewer than 6"):
            _cut(_dump(), 6)

    def test_truncated_dump(self):
        with pytest.raises(SubsetError, match="invalid XML after 2 records"):
            _cut(_dump()[: len(PROLOG) + 150], 4)

    def test_wrong_root_element(self):
        with pytest.raises(
            SubsetError, match="root element is <releases>, expected <artists>"
        ):
            _cut(_dump(), 1, entity="artists")

    def test_wrong_record_element(self):
        data = _dump(records=[RECORDS[0], b"<master id='1'/>"])
        with pytest.raises(
            SubsetError, match="<releases> contains <master>, expected <release>"
        ):
            _cut(data, 2)

    def test_declared_encoding_other_than_utf8(self):
        data = _dump().replace(b"UTF-8", b"ISO-8859-1", 1)
        with pytest.raises(SubsetError, match="declares encoding 'ISO-8859-1'"):
            _cut(data, 1)


class TestFetch:
    @pytest.mark.parametrize(
        ("xfl", "level", "basis"),
        [
            (2, 9, "inferred"),
            (4, 1, "inferred"),
            (0, 6, "fallback"),
            (42, 6, "fallback"),
        ],
    )
    def test_fetch_and_cut_match_first_member_hint(
        self, tmp_path, monkeypatch, xfl, level, basis
    ):
        name = "discogs_20261001_releases.xml.gz"
        xml = _dump()
        first = bytearray(gzip.compress(xml[:70]))
        first[8] = xfl
        data = bytes(first) + gzip.compress(xml[70:], compresslevel=1)
        source = tmp_path / name
        source.write_bytes(data)
        local = tmp_path / "local"
        cut_file(source, 3, local)
        [entry] = dataset.read_manifest(local, verify=True)["files"]
        info = entry["compression"]
        assert info["source_first_xfl"] == xfl
        assert info["level_basis"] == basis
        assert info["level"] == level
        assert info["source_tool"] == "unknown"

        class Fragmented(io.BytesIO):
            def readinto(self, buffer):
                return super().readinto(memoryview(buffer)[:3])

        monkeypatch.setattr(
            subset, "_open", lambda url: addinfourl(Fragmented(data), Message(), url)
        )
        remote = tmp_path / "remote"
        remote.mkdir()
        fetched = fetch(f"data/2026/{name}", "releases", 3, remote / name)
        assert fetched["compression"] == info
        assert fetched["downloaded_bytes"] == len(data)
        expected = io.BytesIO()
        with gzip.GzipFile(
            fileobj=expected, mode="wb", mtime=0, compresslevel=level
        ) as out:
            out.write(_dump(records=RECORDS[:3]))
        assert (
            (local / name).read_bytes()
            == (remote / name).read_bytes()
            == expected.getvalue()
        )

    @pytest.mark.parametrize("failure", ["truncated download", "rename"])
    def test_failure_leaves_no_partial_file(self, tmp_path, monkeypatch, failure):
        data = gzip.compress(_dump())
        if failure == "truncated download":
            data = data[: len(data) // 2]
        else:

            def replace(self, target):
                raise PermissionError(13, "Permission denied", str(target))

            monkeypatch.setattr(Path, "replace", replace)
        # What urlopen returns for file: URLs: a file object with headers.
        monkeypatch.setattr(
            subset,
            "_open",
            lambda url: addinfourl(io.BytesIO(data), Message(), url),
        )

        with pytest.raises(SubsetError, match="fetching releases from https://"):
            fetch(
                "data/2026/discogs_20261001_releases.xml.gz",
                "releases",
                5,
                tmp_path / "discogs_20261001_releases.xml.gz",
            )
        assert list(tmp_path.iterdir()) == []

    def test_writes_a_dataset_the_harness_verifies(self, tmp_path, monkeypatch):
        key = "data/2026/discogs_20261001_releases.xml.gz"
        monkeypatch.setattr(
            subset, "resolve", lambda date, names: (date, {"releases": key})
        )
        monkeypatch.setattr(
            subset,
            "_open",
            lambda url: addinfourl(io.BytesIO(gzip.compress(_dump())), Message(), url),
        )

        result = CliRunner().invoke(
            subset.app,
            [
                "fetch",
                "--date=20261001",
                "--entities=releases,releases",
                "--records=3",
                f"--output={tmp_path}",
            ],
        )

        assert result.exit_code == 0, result.output
        manifest = dataset.read_manifest(tmp_path, verify=True)
        assert manifest["records"] == 3
        [file] = manifest["files"]
        assert file["kind"] == "subset"
        assert file["source_url"].startswith(subset.BASE_URL)
        assert (tmp_path / "subset.json").read_bytes() == dataset.canonical_bytes(
            manifest
        )


class TestCutFile:
    @pytest.fixture()
    def source(self, tmp_path):
        path = tmp_path / "full" / "discogs_20261001_releases.xml.gz"
        path.parent.mkdir()
        path.write_bytes(gzip.compress(_dump()))
        return path

    def test_writes_the_same_verifiable_dataset_every_time(self, source, tmp_path):
        before = source.read_bytes(), source.stat().st_mtime_ns

        ids = [cut_file(source, 3, tmp_path / name) for name in ("a", "b")]

        assert ids[0] == ids[1]
        assert (source.read_bytes(), source.stat().st_mtime_ns) == before
        assert list(source.parent.iterdir()) == [source]
        manifest = dataset.read_manifest(tmp_path / "a", verify=True)
        assert dataset.dataset_id(manifest) == ids[0]
        assert (manifest["dump_date"], manifest["records"]) == ("20261001", 3)
        data = (tmp_path / "a" / source.name).read_bytes()
        assert data == (tmp_path / "b" / source.name).read_bytes()
        # No file name flag and no modification time in the gzip header.
        assert data[3:8] == bytes(5)

    @pytest.mark.parametrize(
        "changes",
        [
            {"level": 2},
            {"level": True},
            {"level_basis": "fallback"},
            {"source_first_xfl": 0},
            {"source_first_xfl": 256},
            {"zlib_version": " "},
        ],
    )
    def test_rejects_contradictory_compression_provenance(
        self, source, tmp_path, changes
    ):
        source.write_bytes(gzip.compress(_dump(), compresslevel=9))
        output = tmp_path / "out"
        cut_file(source, 3, output)
        manifest = dataset.read_manifest(output, verify=False)
        manifest["files"][0]["compression"].update(changes)
        with pytest.raises(ValueError, match="Invalid subset compression"):
            dataset.canonical_bytes(manifest)

    @pytest.mark.parametrize(
        ("actual", "claimed", "xfl"), [(6, 9, 2), (9, 1, 4), (1, 6, 0)]
    )
    def test_verification_checks_writer_hint_even_with_matching_hashes(
        self, source, tmp_path, actual, claimed, xfl
    ):
        source.write_bytes(gzip.compress(_dump(), compresslevel=actual))
        output = tmp_path / "out"
        cut_file(source, 3, output)
        manifest = dataset.read_manifest(output, verify=False)
        manifest["files"][0]["compression"].update(
            level=claimed,
            level_basis="inferred" if xfl else "fallback",
            source_first_xfl=xfl,
        )
        (output / dataset.METADATA_FILE).write_bytes(dataset.canonical_bytes(manifest))
        with pytest.raises(ValueError, match=f"compression level {claimed}"):
            dataset.read_manifest(output, verify=True)

    def test_verifies_historical_fallback_and_legacy_manifest(self, tmp_path):
        # An older writer used level 1 without a source hint. The output hint is not the source hint.
        path = tmp_path / "discogs_20261001_releases.xml.gz"
        xml = _dump()
        data = gzip.compress(xml, compresslevel=1)
        path.write_bytes(data)
        entry = {
            "compression": {
                "encoder": "python-gzip",
                "level": 1,
                "level_basis": "fallback",
                "method": "gzip-deflate",
                "python_version": "3.11.0",
                "source_first_xfl": 0,
                "source_tool": "unknown",
                "zlib_version": "1.2.11",
            },
            "entity": "releases",
            "file": path.name,
            "gz_bytes": len(data),
            "gz_sha256": hashlib.sha256(data).hexdigest(),
            "kind": "subset",
            "records": 5,
            "xml_bytes": len(xml),
            "xml_sha256": hashlib.sha256(xml).hexdigest(),
        }
        manifest = {"dump_date": "20261001", "files": [entry], "records": 5}
        metadata = tmp_path / dataset.METADATA_FILE
        metadata.write_bytes(dataset.canonical_bytes(manifest))
        assert dataset.read_manifest(tmp_path, verify=True) == manifest
        del entry["compression"]
        metadata.write_bytes(dataset.canonical_bytes(manifest))
        assert dataset.read_manifest(tmp_path, verify=True) == manifest

    def test_never_replaces_existing_data(self, source, tmp_path):
        cut_file(source, 3, tmp_path / "a")
        existing = {p: p.read_bytes() for p in (tmp_path / "a").iterdir()}
        with pytest.raises(SubsetError, match="already exists"):
            cut_file(source, 2, tmp_path / "a")
        assert {p: p.read_bytes() for p in (tmp_path / "a").iterdir()} == existing

        content = source.read_bytes()
        with pytest.raises(SubsetError, match="File exists"):
            cut_file(source, 2, source.parent)
        assert source.read_bytes() == content

    @pytest.mark.parametrize(
        ("records", "content", "error"),
        [
            (6, gzip.compress(_dump()), "only 5 records"),
            (5, gzip.compress(_dump())[:40], "cutting"),
            (1, b"not gzip", "cutting"),
            (1, b"\x1f\x8b\x07" + gzip.compress(_dump())[3:], "cutting"),
            (1, b"\x1f\x8b\x08\x20" + gzip.compress(_dump())[4:], "cutting"),
        ],
    )
    def test_failure_leaves_no_dataset(self, source, tmp_path, records, content, error):
        source.write_bytes(content)
        with pytest.raises(SubsetError, match=error):
            cut_file(source, records, tmp_path / "out")
        assert list((tmp_path / "out").iterdir()) == []

    def test_runs_as_a_script_outside_the_checkout(self, source, tmp_path):
        output = tmp_path / "out"

        printed = subprocess.run(
            [
                sys.executable,
                Path(subset.__file__),
                "cut",
                f"--source={source}",
                "--records=2",
                f"--output={output}",
            ],
            capture_output=True,
            check=True,
            cwd=tmp_path,
            text=True,
        ).stdout

        manifest = dataset.read_manifest(output, verify=True)
        assert printed == dataset.dataset_id(manifest) + "\n"
