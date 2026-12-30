"""Tests for benchmarks/harness/gzip/inputs.py: gzip member validation, limits and provenance."""

import gzip
import hashlib
import io
import json
from pathlib import Path
from typing import Any

import pytest

from benchmarks.harness import dataset
from benchmarks.harness.gzip import inputs

NAME = "discogs_20260101_labels.xml.gz"
CHECKSUMS = "discogs_20260101_CHECKSUM.txt"
XML = b"<labels>" + b"<label><name>n</name></label>" * 200 + b"</labels>"


def _named_member(data: bytes) -> bytes:
    """Return a member whose header stores a file name."""
    out = io.BytesIO()
    with gzip.GzipFile(
        "/home/someone/secret.xml", "wb", fileobj=out, mtime=7
    ) as member:
        member.write(data)
    return out.getvalue()


def _inspect(
    directory: Path,
    content: bytes,
    *,
    max_gz_bytes: int = 1 << 20,
    max_xml_bytes: int = 1 << 20,
) -> dict[str, Any]:
    path = directory / NAME
    path.write_bytes(content)
    return inputs.inspect_input(
        path, max_gz_bytes=max_gz_bytes, max_xml_bytes=max_xml_bytes
    )


@pytest.mark.parametrize(
    ("read_bytes", "output_bytes"),
    [(1, 1), (7, 13), (64 * 1024, 5), (64 * 1024, 1024 * 1024)],
)
def test_concatenated_members_across_chunk_boundaries(
    tmp_path, monkeypatch, read_bytes, output_bytes
):
    monkeypatch.setattr(inputs, "_READ_BYTES", read_bytes)
    monkeypatch.setattr(inputs, "_OUTPUT_BYTES", output_bytes)
    parts = [XML[:100], b"", XML[100:]]
    members = [_named_member(parts[0]), *(gzip.compress(p, mtime=0) for p in parts[1:])]
    content = b"".join(members)

    result = _inspect(tmp_path, content)

    assert result["file"] == NAME
    assert (result["entity"], result["dump_date"]) == ("labels", "20260101")
    assert (result["kind"], result["provenance"]) == ("unverified", "none")
    assert (result["gz_bytes"], result["xml_bytes"]) == (len(content), len(XML))
    assert result["gz_sha256"] == hashlib.sha256(content).hexdigest()
    assert result["xml_sha256"] == hashlib.sha256(XML).hexdigest()
    assert result["ratio"] == len(XML) / len(content)
    gz_start = xml_start = 0
    for member, blob, part in zip(result["members"], members, parts, strict=True):
        assert (member["gz_start"], member["gz_end"]) == (
            gz_start,
            gz_start + len(blob),
        )
        assert (member["xml_start"], member["xml_end"]) == (
            xml_start,
            xml_start + len(part),
        )
        assert (member["flags"], member["os"]) == (blob[3], blob[9])
        gz_start += len(blob)
        xml_start += len(part)
    assert result["members"][0]["flags"] == 0x08
    assert result["members"][0]["mtime"] == 7
    assert "secret" not in json.dumps(result)


GOOD = gzip.compress(XML, mtime=0)


def _flip(index: int) -> bytes:
    broken = bytearray(GOOD)
    broken[index] ^= 0xFF
    return bytes(broken)


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b"", id="empty-file"),
        pytest.param(XML, id="not-gzip"),
        pytest.param(GOOD[:5], id="truncated-header"),
        pytest.param(GOOD[:-1], id="truncated-trailer"),
        pytest.param(GOOD[: len(GOOD) // 2], id="truncated-body"),
        pytest.param(_flip(-8), id="wrong-crc"),
        pytest.param(_flip(-4), id="wrong-length"),
        pytest.param(GOOD + b"garbage after the member", id="trailing-garbage"),
        pytest.param(GOOD + bytes(32), id="zero-padding"),
        pytest.param(GOOD + GOOD[:12], id="truncated-second-member"),
        pytest.param(gzip.compress(b""), id="no-data"),
    ],
)
def test_malformed_data_is_rejected(tmp_path, content):
    with pytest.raises(ValueError):
        _inspect(tmp_path, content)


def test_limits_are_inclusive(tmp_path):
    content = GOOD + GOOD
    exact = {"max_gz_bytes": len(content), "max_xml_bytes": 2 * len(XML)}

    assert _inspect(tmp_path, content, **exact)["xml_bytes"] == 2 * len(XML)
    for key, value in exact.items():
        with pytest.raises(ValueError, match="exceeds"):
            _inspect(tmp_path, content, **exact | {key: value - 1})


def test_high_expansion_stops_at_the_limit(tmp_path):
    with pytest.raises(ValueError, match="Decompressed data exceeds"):
        _inspect(tmp_path, gzip.compress(bytes(1 << 20)), max_xml_bytes=1000)


def test_member_count_is_bounded(tmp_path, monkeypatch):
    monkeypatch.setattr(inputs, "MAX_MEMBERS", 3)

    assert len(_inspect(tmp_path, GOOD * 3)["members"]) == 3
    with pytest.raises(ValueError, match="gzip members"):
        _inspect(tmp_path, GOOD * 4)


def _manifest(directory: Path, *, content: bytes = GOOD, **changes: Any) -> None:
    entry = {
        "entity": "labels",
        "file": NAME,
        "kind": "subset",
        "records": 200,
        "gz_bytes": len(content),
        "gz_sha256": hashlib.sha256(content).hexdigest(),
        "xml_bytes": len(XML),
        "xml_sha256": hashlib.sha256(XML).hexdigest(),
    }
    dataset.write_manifest(
        directory,
        {"dump_date": "20260101", "records": 200, "files": [entry | changes]},
    )


def _compression(level: int, source_xfl: int) -> dict[str, Any]:
    return {
        "encoder": "python-gzip",
        "level": level,
        "level_basis": "inferred" if source_xfl in (2, 4) else "fallback",
        "method": "gzip-deflate",
        "python_version": "3.13.0",
        "source_first_xfl": source_xfl,
        "source_tool": "unknown",
        "zlib_version": "1.2.12",
    }


@pytest.mark.parametrize(
    ("actual", "claimed", "xfl"), [(6, 9, 2), (9, 1, 4), (1, 6, 0)]
)
def test_rejects_wrong_writer_hint_with_matching_hashes(tmp_path, actual, claimed, xfl):
    content = gzip.compress(XML, compresslevel=actual)
    _manifest(tmp_path, compression=_compression(claimed, xfl), content=content)
    with pytest.raises(ValueError, match=f"compression level {claimed}") as error:
        _inspect(tmp_path, content)
    assert NAME in str(error.value)
    assert str(tmp_path) not in str(error.value)


def test_checks_the_writer_level_not_the_source_hint(tmp_path):
    content = gzip.compress(XML, compresslevel=1)
    _manifest(tmp_path, compression=_compression(1, source_xfl=0), content=content)
    result = _inspect(tmp_path, content)
    assert result["members"][0]["xfl"] == 4
    assert result["provenance"] == "manifest"


def test_manifest_entry_is_verified(tmp_path):
    _manifest(tmp_path)
    # The manifest takes precedence over a checksum file.
    (tmp_path / CHECKSUMS).write_text(f"{'0' * 64} {NAME}\n")

    result = _inspect(tmp_path, GOOD)

    assert (result["kind"], result["provenance"]) == ("subset", "manifest")


@pytest.mark.parametrize(
    "changes",
    [
        {"gz_bytes": len(GOOD) + 1},
        {"gz_sha256": "0" * 64},
        {"xml_bytes": len(XML) + 1},
        {"xml_sha256": "0" * 64},
        {"entity": "artists", "file": "discogs_20260101_artists.xml.gz"},
    ],
)
def test_manifest_mismatch_is_rejected(tmp_path, changes):
    _manifest(tmp_path, **changes)

    with pytest.raises(ValueError):
        _inspect(tmp_path, GOOD)


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (f"{hashlib.sha256(GOOD).hexdigest()} {NAME}", ("full", "publisher_checksum")),
        (f"{'0' * 64} discogs_20260101_artists.xml.gz", ("unverified", "none")),
    ],
)
def test_publisher_checksum(tmp_path, line, expected):
    (tmp_path / CHECKSUMS).write_text(line + "\n")

    result = _inspect(tmp_path, GOOD)

    assert (result["kind"], result["provenance"]) == expected


@pytest.mark.parametrize(
    "lines",
    [
        f"{'0' * 64} {NAME}\n",
        f"not-a-digest {NAME}\n",
        f"{hashlib.sha256(GOOD).hexdigest()} {NAME}\n{'0' * 64} {NAME}\n",
    ],
)
def test_bad_publisher_checksum_is_rejected(tmp_path, lines):
    (tmp_path / CHECKSUMS).write_text(lines)

    with pytest.raises(ValueError):
        _inspect(tmp_path, GOOD)


def test_only_regular_files_are_read(tmp_path):
    target = tmp_path / "target.gz"
    target.write_bytes(GOOD)
    link = tmp_path / NAME
    link.symlink_to(target)
    directory = tmp_path / "discogs_20260101_artists.xml.gz"
    directory.mkdir()

    for path in (link, directory):
        with pytest.raises(ValueError, match="Not a regular file"):
            inputs.inspect_input(path, max_gz_bytes=1 << 20, max_xml_bytes=1 << 20)
