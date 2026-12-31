"""Verify a releases load too big to read back whole, against its dump read independently of every parser.

The dump is scanned once, checking it against its manifest entry and reading every release ID and a sample of records.
A loaded database must then hold exactly those IDs, no child row of any other release and, for the sampled releases,
the values ``release_facts`` expects. Everything else is compared between loads, through a fingerprint of each table's
rows that PostgreSQL computes itself. Errors and results never carry record contents or full paths.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
import zlib
from array import array
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any
from xml.parsers import expat

from .. import dataset
from . import adapters, fixtures, isolation, objects, postgres, release_facts
from .evidence import Evidence

_CHILDREN = objects._DISCOGSKIT["releases"][1]
_CHUNK_BYTES = 1024 * 1024
# Bound XML retained across chunks, including any gap between two records.
_MAX_RECORD_BYTES = 64 * 1024 * 1024
_MAX_ID = 2**31 - 1
_ID = re.compile("[1-9][0-9]{0,9}")
_SAMPLES = 100
_TOOLS = ("discogskit-main", "discogskit-previous", "discogskit-stable")
# Types whose JSON form doesn't depend on a locale, time zone or other setting.
_TYPES = {"bigint", "boolean", "integer", "text", "text[]"}

_COLUMNS = """
SELECT json_object_agg(relname, columns) FROM (
    SELECT c.relname, json_object_agg(a.attname, format_type(a.atttypid, a.atttypmod)) AS columns
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
    WHERE n.nspname = 'public' AND c.relkind IN ('p', 'r')
    GROUP BY c.relname
) AS tables
"""
# Sums of two 64-bit lanes of each row's SHA-256: row order doesn't matter, duplicates do. jsonb orders the columns by
# name. OFFSET 0 keeps PostgreSQL from hashing a row once per lane.
_FINGERPRINT = """
SELECT count(*),
    coalesce(sum(('x' || substr(digest, 1, 16))::bit(64)::bigint), 0),
    coalesce(sum(('x' || substr(digest, 17, 16))::bit(64)::bigint), 0)
FROM (
    SELECT encode(sha256(convert_to(to_jsonb(t)::text, 'UTF8')), 'hex') AS digest
    FROM public."{table}" AS t
    OFFSET 0
) AS hashed
"""
# The IDs as consecutive big-endian int4 in ascending order, duplicates included.
_IDS = """
SELECT count(*), encode(sha256(coalesce(string_agg(int4send(id), ''::bytea ORDER BY id), ''::bytea)), 'hex')
FROM public.releases
"""
_ORPHANS = """
SELECT count(*) FROM public."{table}" AS t
LEFT JOIN public.releases AS r ON r.id = t.release_id
WHERE r.id IS NULL
"""


@dataclass(frozen=True)
class Reference:
    """What the dump holds: its number of releases, their IDs' digest and a small dump of sampled records."""

    count: int
    ids_sha256: str
    sample: fixtures.Dump


def _remaining(deadline: float) -> int:
    """Whole seconds left before ``deadline``, a ``time.monotonic()`` value."""
    seconds = math.floor(deadline - time.monotonic())
    if seconds < 1:
        raise isolation.CaseTimeout("Release validation deadline exceeded")
    return seconds


def reference(path: Path, item: dict[str, Any], *, deadline: float) -> Reference:
    """Check a releases dump against its manifest entry and read every ID and up to 100 evenly spread records.

    One pass makes every check ``dataset.verify_files`` makes of a dump, so callers need no other. The sample keeps the
    records' own bytes. Raises ``ValueError`` for a DTD, anything but UTF-8, a missing, non-canonical or repeated ID,
    or a dump other than the manifest entry describes.
    """
    if item["entity"] != "releases" or path.name != item["file"]:
        raise ValueError("Expected the manifest's releases dump")
    if not dataset._is_regular(path) or path.stat().st_size != item["gz_bytes"]:
        raise ValueError("Not a regular dump of the recorded size")
    count = item["records"]
    size = min(count, _SAMPLES)
    picked = {i * (count - 1) // max(size - 1, 1) for i in range(size)}
    ids = array("i")
    sampled: list[tuple[int, bytes]] = []
    # The decompressed bytes from offset ``base`` on.
    window = bytearray()
    base = boundary = depth = total = sample_bytes = 0
    pending: int | None = None
    digest = hashlib.sha256()
    parser = expat.ParserCreate()

    def mark() -> None:
        """A record or the container's end tag starts here, so a pending sample ends here."""
        nonlocal boundary, pending, sample_bytes
        index = parser.CurrentByteIndex
        if pending is not None:
            sample_bytes += index - boundary
            if sample_bytes > _MAX_RECORD_BYTES:
                raise ValueError("Release validation sample exceeds the storage limit")
            record = bytes(memoryview(window)[boundary - base : index - base]).rstrip()
            sampled.append((pending, record))
            pending = None
        boundary = index

    def start(name: str, attributes: list[str]) -> None:
        nonlocal depth, pending
        # Called for every element of the dump: do as little as possible below the records.
        if depth < 2:
            if name != ("release" if depth else "releases"):
                raise ValueError("Unexpected element in the releases dump")
            if depth:
                mark()
                text = next(
                    (
                        attributes[i + 1]
                        for i in range(0, len(attributes), 2)
                        if attributes[i] == "id"
                    ),
                    "",
                )
                if not _ID.fullmatch(text) or (release_id := int(text)) > _MAX_ID:
                    raise ValueError("Missing or non-canonical release id")
                if len(ids) in picked:
                    pending = release_id
                ids.append(release_id)
        depth += 1

    def end(_name: str) -> None:
        nonlocal depth
        depth -= 1
        if not depth:
            mark()

    def declaration(_version: str, encoding: str | None, _standalone: int) -> None:
        if encoding and encoding.lower() != "utf-8":
            raise ValueError("Expected a UTF-8 releases dump")

    def doctype(*_args: object) -> None:
        raise ValueError("DTDs are not accepted")

    parser.ordered_attributes = True
    parser.StartDoctypeDeclHandler = doctype
    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.XmlDeclHandler = declaration
    try:
        with path.open("rb") as raw:
            if compression := item.get("compression"):
                header = raw.peek(10)
                dataset.verify_writer_hint(
                    path,
                    level=compression["level"],
                    xfl=header[8] if len(header) >= 10 else None,
                )
            compressed = dataset._HashingReader(raw)
            with gzip.GzipFile(fileobj=compressed, mode="rb") as xml:
                while True:
                    _remaining(deadline)
                    chunk = xml.read(_CHUNK_BYTES)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > item["xml_bytes"]:
                        raise ValueError("Releases dump does not match its manifest")
                    digest.update(chunk)
                    window += chunk
                    parser.Parse(chunk, False)
                    # Later events come at or after the last record's start.
                    del window[: boundary - base]
                    base = boundary
                    if len(window) > _MAX_RECORD_BYTES:
                        raise ValueError("Release record is too large")
        parser.Parse(b"", True)
    except TimeoutError:
        raise
    except (EOFError, OSError, expat.ExpatError, zlib.error):
        raise ValueError("Cannot read the releases dump") from None
    measured = {
        "gz_bytes": compressed.size,
        "gz_sha256": compressed.digest.hexdigest(),
        "records": len(ids),
        "xml_bytes": total,
        "xml_sha256": digest.hexdigest(),
    }
    if any(item[key] != value for key, value in measured.items()):
        raise ValueError("Releases dump does not match its manifest")

    ordered = sorted(ids)
    if any(first == second for first, second in pairwise(ordered)):
        raise ValueError("Repeated release id")
    packed = array("i", ordered)
    if sys.byteorder == "little":
        packed.byteswap()

    document = b"".join(
        (
            b'<?xml version="1.0" encoding="UTF-8"?>\n<releases>\n',
            *(record + b"\n" for _, record in sampled),
            b"</releases>\n",
        )
    )
    # A UTF-16 dump without a declaration would give slices that don't make a document.
    try:
        ET.fromstring(document)
    except ET.ParseError:
        raise ValueError("Cannot sample the releases dump") from None
    sample = fixtures.Dump(
        "releases",
        tuple(release_id for release_id, _ in sampled),
        gzip.compress(document, mtime=0),
    )
    return Reference(count, hashlib.sha256(packed).hexdigest(), sample)


def inspect(
    db: postgres.Database, expected: Reference, tool: str, *, deadline: float
) -> dict[str, Any]:
    """Return each table's ``rows``, ``columns`` and ``fingerprint``, the ``coverage`` and whether it is ``verified``.

    Verified means no core field is incorrect and, except for the reference-only ``discogskit-previous``, no field is.
    Raises ``VerificationError`` if the database can't be read or lacks the releases tables.
    """
    if tool not in _TOOLS:
        raise ValueError(f"Unknown comparison tool: {tool}")

    def query(statement: str) -> str:
        return db.query(statement, timeout=_remaining(deadline))

    names = sorted(("releases", *_CHILDREN))
    try:
        columns = json.loads(query(_COLUMNS))
        if sorted(columns) != names or any(
            not _TYPES.issuperset(types.values()) for types in columns.values()
        ):
            raise adapters.VerificationError("Unexpected release tables or types")
        tables: dict[str, Any] = {}
        for table in names:
            rows, first, second = query(_FINGERPRINT.format(table=table)).split("|")
            tables[table] = {
                "columns": columns[table],
                "fingerprint": f"{first}:{second}",
                "rows": int(rows),
            }
        count, ids_sha256 = query(_IDS).split("|")
        orphans = [
            (table, int(query(_ORPHANS.format(table=table)))) for table in _CHILDREN
        ]
        sample = db.rows(release_ids=expected.sample.ids, timeout=_remaining(deadline))
    except (TimeoutError, subprocess.TimeoutExpired):
        raise
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        # The client's messages name private paths.
        raise adapters.VerificationError("Cannot verify loaded releases") from None

    evidence = Evidence()
    evidence.check(
        "releases.loaded_ids",
        [(expected.count, expected.ids_sha256)],
        [(int(count), ids_sha256)],
        core=True,
    )
    evidence.check(
        "releases.child_release_ids",
        [(table, 0) for table in _CHILDREN],
        orphans,
        core=True,
    )
    records = list(ET.fromstring(gzip.decompress(expected.sample.payload)))
    release_facts.check("releases", records, sample, tool, evidence)
    verified = not any(
        field["status"] == "incorrect"
        and (field.get("core") or tool != "discogskit-previous")
        for field in evidence.fields.values()
    )
    return {"coverage": evidence.fields, "tables": tables, "verified": verified}
