"""The dataset manifest, subset.json: what each dump in a directory holds, and the dataset's identity.

A dataset is either full dumps of some entities, or subsets sharing one record count, all from one dump date. Its ID
is the SHA-256 of the manifest's canonical form. Never modify an input dump.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import re
import zlib
from datetime import date
from pathlib import Path
from typing import IO, Any
from xml.parsers import expat

from discogskit import ENTITIES

METADATA_FILE = "subset.json"
_KINDS = ("full", "subset")
_DIGESTS = ("gz_sha256", "xml_sha256")
_COUNTS = ("gz_bytes", "records", "xml_bytes")
_REQUIRED = frozenset((*_COUNTS, *_DIGESTS, "entity", "file", "kind"))
# Where a dump came from, when that's known.
_PROVENANCE = frozenset(
    ("compression", "downloaded_bytes", "source_bytes", "source_url")
)


def _writer_xfl(level: int) -> int:
    """Python gzip marks only its fastest and maximum levels in the header."""
    if level == 1:
        return 4
    if level == 9:
        return 2
    return 0


def verify_writer_hint(path: Path, *, level: int, xfl: int | None) -> None:
    """Compare the subset's first member with its recorded writer level, not the source hint."""
    if xfl != _writer_xfl(level):
        raise ValueError(
            f"Gzip header does not match recorded compression level {level} for {path.name}"
        )


def _check_compression(value: Any) -> None:
    """Validate the recorded writer and source hint, not today's choice of fallback level."""
    if not isinstance(value, dict) or value.keys() != {
        "encoder",
        "level",
        "level_basis",
        "method",
        "python_version",
        "source_first_xfl",
        "source_tool",
        "zlib_version",
    }:
        raise ValueError("Invalid subset compression fields")
    xfl = value["source_first_xfl"]
    level = value["level"]
    if (
        value["method"] != "gzip-deflate"
        or value["encoder"] != "python-gzip"
        or value["source_tool"] != "unknown"
        or type(xfl) is not int
        or not 0 <= xfl <= 255
        or type(level) is not int
        or not 0 <= level <= 9
        or any(
            not isinstance(value[key], str) or not value[key].strip()
            for key in ("python_version", "zlib_version")
        )
    ):
        raise ValueError("Invalid subset compression settings")
    if xfl in (2, 4):
        if value["level_basis"] != "inferred" or _writer_xfl(level) != xfl:
            raise ValueError("Invalid subset compression for the source gzip hint")
    elif value["level_basis"] != "fallback":
        raise ValueError("Invalid subset compression without a source gzip hint")


def parse_name(name: str) -> tuple[str, str]:
    """Return the dump date and entity of a dump's file name, rejecting anything else, paths included."""
    match = re.fullmatch(r"discogs_([0-9]{8})_([a-z]+)\.xml\.gz", name)
    if not match or match[2] not in ENTITIES:
        raise ValueError(f"Expected discogs_YYYYMMDD_ENTITY.xml.gz, got {name!r}")
    date.fromisoformat(match[1])
    return match[1], match[2]


def _positive(name: str, value: Any) -> None:
    if type(value) is not int or value < 1:
        raise ValueError(f"Invalid {name}: expected a positive integer, got {value!r}")


def _entry(item: Any, dump_date: Any) -> dict[str, Any]:
    if not isinstance(item, dict) or not (
        _REQUIRED <= item.keys() <= _REQUIRED | _PROVENANCE
    ):
        raise ValueError(
            f"Expected a file with {sorted(_REQUIRED)} and optionally {sorted(_PROVENANCE)}, got {item!r}"
        )
    item = {k: v for k, v in item.items() if v is not None or k not in _PROVENANCE}
    name = item["file"]
    if not isinstance(name, str) or parse_name(name) != (dump_date, item["entity"]):
        raise ValueError("Manifest file name does not match its date and entity")
    if item["kind"] not in _KINDS:
        raise ValueError(f"Invalid kind for {name}: {item['kind']!r}")
    if "compression" in item:
        if item["kind"] != "subset":
            raise ValueError("Only subsets record compression settings")
        _check_compression(item["compression"])
    for key in _COUNTS:
        _positive(f"{key} for {name}", item[key])
    for key in _DIGESTS:
        if not isinstance(item[key], str) or not re.fullmatch(
            "[0-9a-f]{64}", item[key]
        ):
            raise ValueError(f"Invalid {key} for {name}: {item[key]!r}")
    for key in ("downloaded_bytes", "source_bytes"):
        if key in item:
            _positive(f"{key} for {name}", item[key])
    url = item.get("source_url")
    if url is not None and not (isinstance(url, str) and url.startswith("https://")):
        raise ValueError(f"Invalid source_url for {name}: {url!r}")
    return item


def _normalize(manifest: Any) -> dict[str, Any]:
    """Validate a manifest and return it with its files in entity order."""
    if not isinstance(manifest, dict) or not (
        {"dump_date", "files"} <= manifest.keys() <= {"dump_date", "files", "records"}
    ):
        raise ValueError(
            "Expected a manifest with dump_date, files and, for subsets only, records"
        )
    files = manifest["files"]
    if not isinstance(files, list) or not files:
        raise ValueError("Expected at least one file")
    dump_date = manifest["dump_date"]
    entries = sorted(
        (_entry(item, dump_date) for item in files), key=lambda e: e["entity"]
    )
    if len({e["entity"] for e in entries}) != len(entries):
        raise ValueError("Expected one file per entity")
    kinds = {e["kind"] for e in entries}
    if len(kinds) != 1:
        raise ValueError("Expected files of one kind, all full or all subsets")
    normalized = {"dump_date": dump_date, "files": entries}
    if kinds == {"subset"}:
        records = manifest.get("records")
        _positive("records", records)
        if any(e["records"] != records for e in entries):
            raise ValueError(f"Expected {records} records in every subset")
        normalized["records"] = records
    elif "records" in manifest:
        raise ValueError("Only subsets share a record count")
    return normalized


def canonical_bytes(manifest: dict[str, Any]) -> bytes:
    """The one serialization of a valid manifest: files in entity order, sorted keys, no whitespace."""
    return json.dumps(
        _normalize(manifest), separators=(",", ":"), sort_keys=True
    ).encode()


def dataset_id(manifest: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_bytes(manifest)).hexdigest()


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError(f"Duplicate key among {[key for key, _ in pairs]}")
    return result


def parse_manifest(data: bytes) -> dict[str, Any]:
    """Validate a manifest's content, without looking at the dumps it lists."""
    return _normalize(json.loads(data.decode(), object_pairs_hook=_unique))


def write_manifest(directory: Path, manifest: dict[str, Any]) -> None:
    """Write a new manifest in canonical form, never replacing one."""
    data = canonical_bytes(manifest)
    with (directory / METADATA_FILE).open("xb") as out:
        out.write(data)


class _HashingReader(io.RawIOBase):
    """Hash the compressed bytes as gzip reads them, so that a dump is read only once."""

    def __init__(self, raw: IO[bytes]) -> None:
        super().__init__()
        self.digest = hashlib.sha256()
        self.size = 0
        self._raw = raw

    def read(self, size: int = -1, /) -> bytes:
        data = self._raw.read(size)
        self.digest.update(data)
        self.size += len(data)
        return data


def _scan(path: Path, entity: str, *, level: int | None = None) -> dict[str, Any]:
    """Measure a dump in one streaming pass, checking that it's well-formed XML holding ``entity`` records."""
    definition = ENTITIES[entity]
    depth = records = size = 0
    digest = hashlib.sha256()
    parser = expat.ParserCreate()

    def start(name: str, _attrs: list[str]) -> None:
        nonlocal depth, records
        # Called for every element of the dump: do as little as possible below the records.
        if depth < 2:
            if name != (definition.root_tag if depth else definition.name):
                raise ValueError(f"Unexpected element {name!r} in {path.name}")
            records += depth
        depth += 1

    def end(_name: str) -> None:
        nonlocal depth
        depth -= 1

    parser.ordered_attributes = True
    parser.StartElementHandler = start
    parser.EndElementHandler = end
    try:
        with path.open("rb") as raw:
            if level is not None:
                header = raw.peek(10)
                verify_writer_hint(
                    path, level=level, xfl=header[8] if len(header) >= 10 else None
                )
            compressed = _HashingReader(raw)
            with gzip.GzipFile(fileobj=compressed, mode="rb") as xml:
                while chunk := xml.read(1024 * 1024):
                    parser.Parse(chunk, False)
                    digest.update(chunk)
                    size += len(chunk)
        parser.Parse(b"", True)
    except (EOFError, gzip.BadGzipFile, zlib.error, expat.ExpatError) as exc:
        raise ValueError(f"Invalid dump {path}: {exc}") from exc
    if not records:
        raise ValueError(f"No records in {path.name}")
    return {
        "gz_bytes": compressed.size,
        "gz_sha256": compressed.digest.hexdigest(),
        "records": records,
        "xml_bytes": size,
        "xml_sha256": digest.hexdigest(),
    }


def _is_regular(path: Path) -> bool:
    return path.is_file() and not path.is_symlink()


def index(directory: Path) -> None:
    """Write the manifest of the full dumps in ``directory``."""
    paths = sorted(directory.glob("*.xml.gz"))
    names = [parse_name(p.name) for p in paths]
    dates = {dump_date for dump_date, _ in names}
    if len(dates) != 1:
        raise ValueError("Expected dumps from one date in the input directory")
    # Fail before reading the dumps, which takes long.
    if (directory / METADATA_FILE).exists():
        raise FileExistsError(directory / METADATA_FILE)
    files = []
    for path, (_, entity) in zip(paths, names, strict=True):
        if not _is_regular(path):
            raise ValueError(f"Not a regular dump: {path}")
        files.append(
            {"entity": entity, "file": path.name, "kind": "full", **_scan(path, entity)}
        )
    write_manifest(directory, {"dump_date": dates.pop(), "files": files})


def read_manifest(directory: Path, *, verify: bool) -> dict[str, Any]:
    """Read the manifest; with ``verify``, also check every dump it lists against it."""
    manifest = parse_manifest((directory / METADATA_FILE).read_bytes())
    if verify:
        verify_files(directory, manifest)
    return manifest


def verify_files(directory: Path, manifest: dict[str, Any]) -> None:
    """Check every dump against a previously read manifest."""
    for item in manifest["files"]:
        path = directory / item["file"]
        if not _is_regular(path) or path.stat().st_size != item["gz_bytes"]:
            raise ValueError(f"Not a regular dump of the recorded size: {path}")
        compression = item.get("compression")
        measured = _scan(
            path, item["entity"], level=compression["level"] if compression else None
        )
        wrong = [key for key, value in measured.items() if item[key] != value]
        if wrong:
            raise ValueError(
                f"Wrong checksum, size or record count ({', '.join(wrong)}) for {path}"
            )
