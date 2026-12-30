"""Inspect a user-supplied dump before screening it: its gzip members, sizes, digests and provenance.

The file is read once, in bounded pieces, and nothing is written. The XML itself isn't parsed, so a manifest's record
count isn't checked.
"""

from __future__ import annotations

import hashlib
import re
import stat
import struct
import zlib
from pathlib import Path
from typing import IO, Any

MAX_MEMBERS = 10_000
_MAX_CHECKSUM_BYTES = 64 * 1024
_READ_BYTES = 64 * 1024
_OUTPUT_BYTES = 1024 * 1024
# Magic, compression method, flags, mtime, extra flags and operating system of a member (RFC 1952).
_HEADER = struct.Struct("<2s2BI2B")


def _provenance(path: Path, dump_date: str) -> tuple[str, str, dict[str, Any]]:
    """Return the dump's kind, where that's known from, and its manifest entry or publisher digest."""
    from ..dataset import METADATA_FILE, read_manifest

    directory = path.parent
    if (directory / METADATA_FILE).exists():
        for item in read_manifest(directory, verify=False)["files"]:
            if item["file"] == path.name:
                return item["kind"], "manifest", item
        raise ValueError(f"{METADATA_FILE} doesn't list {path.name}")

    checksums = directory / f"discogs_{dump_date}_CHECKSUM.txt"
    if checksums.is_file():
        with checksums.open("rb") as source:
            data = source.read(_MAX_CHECKSUM_BYTES + 1)
        if len(data) > _MAX_CHECKSUM_BYTES:
            raise ValueError(f"Oversized checksum file {checksums.name}")
        digests = {
            fields[0]
            for line in data.decode("ascii").splitlines()
            if len(fields := line.split()) == 2 and fields[1] == path.name
        }
        if digests:
            digest = digests.pop()
            if digests or not re.fullmatch("[0-9a-f]{64}", digest):
                raise ValueError(f"Invalid {checksums.name} entry for {path.name}")
            return "full", "publisher_checksum", {"gz_sha256": digest}

    return "unverified", "none", {}


def _scan(
    source: IO[bytes], max_gz_bytes: int, max_xml_bytes: int, *, crc_only: bool = False
) -> dict[str, Any]:
    """Check every member. For a decoder cross-check compute the output CRC instead of input metadata."""
    gz_digest = None if crc_only else hashlib.sha256()
    xml_digest = None if crc_only else hashlib.sha256()
    gz_read = xml_bytes = crc = 0
    members: list[dict[str, int]] = []
    pending = b""  # Read, but not yet decompressed.

    def read() -> bytes:
        nonlocal gz_read
        chunk = source.read(_READ_BYTES)
        gz_read += len(chunk)
        if gz_read > max_gz_bytes:
            raise OverflowError(f"Compressed data exceeds {max_gz_bytes} bytes")
        if gz_digest:
            gz_digest.update(chunk)
        return chunk

    while True:
        while len(pending) < _HEADER.size and (chunk := read()):
            pending += chunk
        if not pending and members:
            break
        gz_start = gz_read - len(pending)
        # Anything but another member, zero padding included, is rejected.
        if len(pending) < _HEADER.size or not pending.startswith(b"\x1f\x8b"):
            raise ValueError(f"No gzip member at byte {gz_start}")
        if len(members) == MAX_MEMBERS:
            raise OverflowError(f"More than {MAX_MEMBERS} gzip members")
        _, _, flags, mtime, xfl, os_id = _HEADER.unpack_from(pending)
        xml_start = xml_bytes
        inflate = zlib.decompressobj(31)
        more_output = False
        while not inflate.eof:
            if not pending and not more_output:
                pending = read()
                if not pending:
                    raise ValueError(f"Truncated gzip member at byte {gz_start}")
            # One byte past the limit tells an oversized dump apart. Zero would mean no limit.
            limit = min(_OUTPUT_BYTES, max_xml_bytes - xml_bytes + 1)
            data = inflate.decompress(pending, limit)
            xml_bytes += len(data)
            if xml_bytes > max_xml_bytes:
                raise OverflowError(f"Decompressed data exceeds {max_xml_bytes} bytes")
            if xml_digest:
                xml_digest.update(data)
            else:
                crc = zlib.crc32(data, crc)
            # A full buffer may leave output inside zlib with all the input consumed.
            more_output = len(data) == limit
            pending = inflate.unconsumed_tail
        pending = inflate.unused_data
        members.append(
            {
                "gz_start": gz_start,
                "gz_end": gz_read - len(pending),
                "xml_start": xml_start,
                "xml_end": xml_bytes,
                "flags": flags,
                "mtime": mtime,
                "xfl": xfl,
                "os": os_id,
            }
        )

    if crc_only:
        return {"xml_bytes": xml_bytes, "xml_crc32": crc}
    assert gz_digest and xml_digest
    if not xml_bytes:
        raise ValueError("No decompressed data")
    return {
        "gz_bytes": gz_read,
        "xml_bytes": xml_bytes,
        "gz_sha256": gz_digest.hexdigest(),
        "xml_sha256": xml_digest.hexdigest(),
        "members": members,
    }


def inspect_input(
    path: Path, *, max_gz_bytes: int, max_xml_bytes: int
) -> dict[str, Any]:
    """Validate the dump at ``path`` and describe it, rejecting it with ValueError.

    It's checked against subset.json beside it if there is one, else against the publisher's CHECKSUM file for its
    date if that lists it. ``ratio`` is decompressed over compressed size.
    """
    from ..dataset import parse_name, verify_writer_hint

    dump_date, entity = parse_name(path.name)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Not a regular file: {path.name}")
    if info.st_size > max_gz_bytes:
        raise ValueError(f"{path.name} exceeds {max_gz_bytes} compressed bytes")
    kind, provenance, expected = _provenance(path, dump_date)
    # Fail before reading the dump, which takes long.
    if expected.get("gz_bytes", info.st_size) != info.st_size:
        raise ValueError(f"Wrong size for {path.name}")
    try:
        with path.open("rb") as source:
            measured = _scan(source, max_gz_bytes, max_xml_bytes)
    except (OverflowError, zlib.error) as exc:
        raise ValueError(f"Invalid gzip data in {path.name}: {exc}") from exc
    if compression := expected.get("compression"):
        verify_writer_hint(
            path, level=compression["level"], xfl=measured["members"][0]["xfl"]
        )
    keys = ("gz_bytes", "gz_sha256", "xml_bytes", "xml_sha256")
    if wrong := [
        key for key in keys if key in expected and measured[key] != expected[key]
    ]:
        raise ValueError(f"Wrong {', '.join(wrong)} for {path.name}")
    return {
        "file": path.name,
        "entity": entity,
        "dump_date": dump_date,
        **measured,
        "ratio": measured["xml_bytes"] / measured["gz_bytes"],
        "kind": kind,
        "provenance": provenance,
    }
