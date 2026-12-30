"""Reusable benchmark inputs. The canonical manifest is the publication record, never a mutable pointer."""

from __future__ import annotations

import json
import re
import tempfile
from collections import defaultdict
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ..harness import dataset
from . import transfer

if TYPE_CHECKING:
    from .campaign import Aws

_ID = r"[0-9a-f]{64}"
_PREFIX = re.compile(rf"datasets/([0-9]{{8}})/(?:full|[a-z]+-[1-9][0-9]*)/({_ID})/")
_MANIFEST = "subset.json"


@dataclass(frozen=True)
class Dataset:
    manifest: dict[str, Any]

    @property
    def id(self) -> str:
        return dataset.dataset_id(self.manifest)

    @property
    def prefix(self) -> str:
        files = self.manifest["files"]
        label = "full"
        if files[0]["kind"] == "subset":
            entity = files[0]["entity"] if len(files) == 1 else "multi"
            label = f"{entity}-{files[0]['records']}"
        return f"datasets/{self.manifest['dump_date']}/{label}/{self.id}/"

    def describe(self) -> dict[str, Any]:
        return {
            "dataset_id": self.id,
            "gz_bytes": sum(f["gz_bytes"] for f in self.manifest["files"]),
            "prefix": self.prefix,
        }

    def verify(self, aws: Aws) -> None:
        """Match the reviewed manifest and every published object before incurring compute costs."""
        _check_removal(aws, self.id)
        transfer.verify(
            aws,
            self.prefix + _MANIFEST,
            len(dataset.canonical_bytes(self.manifest)),
            self.id,
        )
        for f in self.manifest["files"]:
            transfer.verify(aws, self.prefix + f["file"], f["gz_bytes"], f["gz_sha256"])


def _scope(aws: Aws) -> tuple[str, ...]:
    return "--bucket", aws.bucket, "--expected-bucket-owner", aws.account_id


def _objects(aws: Aws, prefix: str) -> list[dict[str, Any]]:
    return aws.json("s3api", "list-objects-v2", *_scope(aws), "--prefix", prefix).get(
        "Contents", []
    )


def _delete(aws: Aws, key: str, etag: str) -> None:
    aws.call("s3api", "delete-object", *_scope(aws), "--key", key, "--if-match", etag)


def _removal_key(identity: str) -> str:
    return f"inputs/dataset-locks/{identity}/delete"


def _check_removal(aws: Aws, identity: str) -> None:
    if _objects(aws, _removal_key(identity)):
        raise ValueError(f"Dataset {identity} is being removed")


@contextmanager
def _claim(aws: Aws, identity: str, *, deleting: bool) -> Generator[None, None, None]:
    """Announce before looking for conflicting operations. Abandoned claims expire with inputs.

    Concurrent publishers may verify each other's objects. Removal needs exclusive access.
    Launchers use their staged campaign.json instead of a short-lived publisher claim.
    """
    key = (
        _removal_key(identity)
        if deleting
        else f"inputs/dataset-locks/{identity}/publish-{uuid4().hex}"
    )
    with claim(aws, key):
        if deleting:
            if _objects(aws, f"inputs/dataset-locks/{identity}/publish-"):
                raise ValueError(f"Dataset {identity} has an unfinished publish")
            _check_campaigns(aws, identity)
        else:
            _check_removal(aws, identity)
        yield


@contextmanager
def claim(aws: Aws, key: str) -> Generator[None, None, None]:
    """Claim a key exclusively. Only release the object this operation created."""
    with tempfile.NamedTemporaryFile() as body:
        body.write(uuid4().hex.encode())
        body.flush()
        result = aws.find(
            "s3api",
            "put-object",
            *_scope(aws),
            "--key",
            key,
            "--body",
            body.name,
            "--if-none-match",
            "*",
            missing=("(PreconditionFailed)", "(ConditionalRequestConflict)"),
        )
    if result is None:
        raise ValueError(f"Another operation holds {key}; try again once it finishes")
    etag = json.loads(result)["ETag"]
    try:
        yield
    finally:
        _delete(aws, key, etag)


def _check_campaigns(aws: Aws, identity: str) -> None:
    # Protect even the interval between staging and CloudFormation creating the first worker.
    for obj in _objects(aws, "inputs/"):
        if obj["Key"].endswith("/campaign.json"):
            campaign = aws.get_json(obj["Key"])
            if campaign is not None and identity in campaign["datasets"].values():
                raise ValueError(
                    f"Dataset is referenced by {obj['Key']}; destroy that campaign first"
                )
    # A stack can outlive its expiring inputs. Check its pinned prefix independently.
    for name in aws.benchmark_stacks():
        stack = aws.stack(name)
        for option in (stack or {}).get("Parameters", []):
            if option["ParameterKey"] == "DatasetPrefix" and option[
                "ParameterValue"
            ].endswith(f"/{identity}/"):
                raise ValueError(f"Dataset is referenced by stack {name}")


def publish(aws: Aws, source: Path) -> Dataset:
    item = Dataset(dataset.read_manifest(source, verify=True))
    with _claim(aws, item.id, deleting=False):
        for f in item.manifest["files"]:
            transfer.put(
                aws, item.prefix + f["file"], source / f["file"], f["gz_sha256"]
            )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / _MANIFEST
            path.write_bytes(dataset.canonical_bytes(item.manifest))
            transfer.put(aws, item.prefix + _MANIFEST, path, item.id)
    return item


def _catalog(aws: Aws) -> dict[str, str]:
    catalog = {}
    for obj in _objects(aws, "datasets/"):
        prefix, _, name = obj["Key"].rpartition("/")
        match = _PREFIX.fullmatch(prefix + "/")
        if name == _MANIFEST and match:
            if match[2] in catalog:
                raise ValueError(f"Ambiguous dataset ID: {match[2]}")
            catalog[match[2]] = prefix + "/"
    return catalog


def _read(aws: Aws, prefix: str) -> Dataset:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / _MANIFEST
        result = aws.json(
            "s3api",
            "get-object",
            *_scope(aws),
            "--key",
            prefix + _MANIFEST,
            "--range",
            "bytes=0-65535",
            str(path),
        )
        data = path.read_bytes()
        if int(result["ContentRange"].split("/")[-1]) != len(data):
            raise ValueError("Oversized or truncated dataset manifest")
    item = Dataset(dataset.parse_manifest(data))
    if item.prefix != prefix or data != dataset.canonical_bytes(item.manifest):
        raise ValueError(f"Manifest does not match {prefix}")
    return item


def catalog(aws: Aws) -> list[dict[str, Any]]:
    return [_read(aws, prefix).describe() for prefix in _catalog(aws).values()]


def lookup(aws: Aws, identity: str) -> Dataset:
    if not re.fullmatch(_ID, identity):
        raise ValueError("Specify the full dataset SHA-256")
    prefix = _catalog(aws).get(identity)
    if not prefix:
        raise ValueError(f"No published dataset {identity}")
    return _read(aws, prefix)


def fetch(aws: Aws, identity: str, output: Path, *, manifest_only: bool) -> Dataset:
    item = lookup(aws, identity)
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise ValueError(f"{output} already exists")
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        prepared = Path(tmp) / "cache"
        prepared.mkdir()
        (prepared / _MANIFEST).write_bytes(dataset.canonical_bytes(item.manifest))
        if not manifest_only:
            for f in item.manifest["files"]:
                transfer.download(
                    aws,
                    item.prefix + f["file"],
                    prepared / f["file"],
                    f["gz_bytes"],
                    f["gz_sha256"],
                )
            dataset.read_manifest(prepared, verify=True)
        prepared.rename(output)
    return item


def delete(aws: Aws, identity: str, confirmation: str) -> None:
    if identity != confirmation:
        raise ValueError("Repeat the dataset ID with --confirm-delete")
    item = lookup(aws, identity)
    with _claim(aws, identity, deleting=True):
        objects = {obj["Key"]: obj["ETag"] for obj in _objects(aws, item.prefix)}
        # Unpublish first. If removal stops halfway, prune can collect the remaining files.
        for name in [_MANIFEST, *(f["file"] for f in item.manifest["files"])]:
            key = item.prefix + name
            if key in objects:
                _delete(aws, key, objects[key])


def _stale(prefix: str, objects: list[dict[str, Any]], cutoff: datetime) -> bool:
    match = _PREFIX.fullmatch(prefix)
    if not match or not objects:
        return False
    dump = re.compile(rf"discogs_{match[1]}_(artists|labels|masters|releases)\.xml\.gz")
    return all(
        dump.fullmatch(obj["Key"].removeprefix(prefix))
        and datetime.fromisoformat(obj["LastModified"]) < cutoff
        for obj in objects
    )


def prune(aws: Aws, *, apply: bool) -> list[str]:
    """Remove only old groups of completed files without a manifest. S3 aborts incomplete MPUs."""
    cutoff = datetime.now(UTC) - timedelta(days=7)
    groups = defaultdict(list)
    for obj in _objects(aws, "datasets/"):
        groups[obj["Key"].rpartition("/")[0] + "/"].append(obj)
    candidates = []
    for prefix, objects in groups.items():
        if not _stale(prefix, objects, cutoff):
            continue
        identity = prefix.split("/")[-2]
        if _objects(aws, f"inputs/dataset-locks/{identity}/"):
            continue
        if apply:
            with _claim(aws, identity, deleting=True):
                current = _objects(aws, prefix)
                if not _stale(prefix, current, cutoff):
                    continue
                for obj in current:
                    _delete(aws, obj["Key"], obj["ETag"])
        candidates.append(prefix)
    return candidates
