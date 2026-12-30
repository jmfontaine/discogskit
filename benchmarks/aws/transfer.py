"""Create-only S3 transfers. Verify actual bytes, not just uploader-supplied metadata.

The part layout is fixed: S3's multipart SHA-256 hashes the part digests and appends the part count.
A manifest alone cannot predict that hash. Publication checks it against the local file, preflight
checks the layout, and consumers always verify the downloaded bytes against the manifest.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import re
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

if TYPE_CHECKING:
    from .campaign import Aws

SINGLE_PUT_LIMIT = 5 * 1024**3  # S3's largest PutObject.
PART_SIZE = 64 * 1024**2  # Changing it makes stored multipart objects conflict.
ATTEMPTS = 3
_BLOCK = 1024**2
# Another writer got there first, or S3 already completed an upload whose response was lost.
_LOST_RACE = ("(PreconditionFailed)", "(ConditionalRequestConflict)", "(NoSuchUpload)")


def _b64(digest: bytes) -> str:
    return base64.b64encode(digest).decode()


def _object(aws: Aws, key: str) -> tuple[str, ...]:
    return (
        "--bucket",
        aws.bucket,
        "--key",
        key,
        "--expected-bucket-owner",
        aws.account_id,
    )


def _blocks(stream: BinaryIO, limit: int) -> Iterator[bytes]:
    """At most ``limit`` bytes from ``stream``, a block at a time."""
    while limit and (block := stream.read(min(limit, _BLOCK))):
        limit -= len(block)
        yield block


def _digests(path: Path, size: int) -> tuple[str, list[bytes]]:
    """The file's SHA-256, and each part's when it takes a multipart upload."""
    with path.open("rb") as stream:
        if size <= SINGLE_PUT_LIMIT:
            return hashlib.file_digest(stream, "sha256").hexdigest(), []
        whole, parts = hashlib.sha256(), []
        for _ in range(math.ceil(size / PART_SIZE)):
            part = hashlib.sha256()
            for block in _blocks(stream, PART_SIZE):
                whole.update(block)
                part.update(block)
            parts.append(part.digest())
    return whole.hexdigest(), parts


def _head(aws: Aws, key: str) -> dict | None:
    output = aws.find(
        "s3api", "head-object", *_object(aws, key), "--checksum-mode", "ENABLED"
    )
    return None if output is None else json.loads(output)


def _check(
    aws: Aws, key: str, head: dict, size: int, sha256: str, checksum: str
) -> None:
    """Raise ValueError unless the object matches; ``checksum`` is a pattern for S3's own SHA-256."""
    if head["ContentLength"] != size:
        problem = f"has {head['ContentLength']} bytes, not {size}"
    elif head["Metadata"].get("sha256") != sha256:
        problem = "has other sha256 metadata"
    elif not re.fullmatch(checksum, head.get("ChecksumSHA256", "")):
        problem = f"has another SHA-256 checksum: {head.get('ChecksumSHA256', 'none')}"
    else:
        return
    raise ValueError(f"s3://{aws.bucket}/{key} {problem}")


def _abort(aws: Aws, key: str, upload_id: str) -> None:
    aws.find(
        "s3api",
        "abort-multipart-upload",
        *_object(aws, key),
        "--upload-id",
        upload_id,
        missing=("(NoSuchUpload)",),
    )


def _put_multipart(
    aws: Aws,
    key: str,
    path: Path,
    size: int,
    sha256: str,
    digests: list[bytes],
) -> None:
    """One upload, aborted unless it creates the object. Losing the race isn't an error."""
    upload_id = aws.json(
        "s3api",
        "create-multipart-upload",
        *_object(aws, key),
        "--metadata",
        f"sha256={sha256}",
        "--checksum-algorithm",
        "SHA256",
        "--checksum-type",
        "COMPOSITE",
    )["UploadId"]
    try:
        parts = []
        # The CLI takes a part as a file: one at a time, so the disk holds only PART_SIZE more.
        with path.open("rb") as source, tempfile.TemporaryDirectory() as tmp:
            chunk = Path(tmp) / "part"
            for number, digest in enumerate(digests, 1):
                with chunk.open("wb") as target:
                    target.writelines(_blocks(source, PART_SIZE))
                uploaded = aws.json(
                    "s3api",
                    "upload-part",
                    *_object(aws, key),
                    "--upload-id",
                    upload_id,
                    "--part-number",
                    str(number),
                    "--body",
                    str(chunk),
                    "--checksum-sha256",
                    _b64(digest),
                )
                parts.append(
                    {
                        "ChecksumSHA256": _b64(digest),
                        "ETag": uploaded["ETag"],
                        "PartNumber": number,
                    }
                )
        completed = aws.find(
            "s3api",
            "complete-multipart-upload",
            *_object(aws, key),
            "--upload-id",
            upload_id,
            "--multipart-upload",
            json.dumps({"Parts": parts}),
            "--mpu-object-size",
            str(size),
            "--if-none-match",
            "*",
            missing=_LOST_RACE,
        )
    except BaseException as exc:
        try:
            _abort(aws, key, upload_id)
        except (OSError, RuntimeError) as abort_error:
            exc.add_note(f"upload {upload_id} wasn't aborted: {abort_error}")
        raise
    if completed is None:
        _abort(aws, key, upload_id)


def put(aws: Aws, key: str, path: Path, sha256: str) -> None:
    """Create the object from ``path``, or check that it already holds those bytes.

    Raises ValueError if ``path`` hasn't that SHA-256, or the key holds something else.
    """
    size = path.stat().st_size
    actual, parts = _digests(path, size)
    if actual != sha256:
        raise ValueError(f"{path} hasn't the SHA-256 {sha256}")
    if parts:
        checksum = f"{_b64(hashlib.sha256(b''.join(parts)).digest())}-{len(parts)}"
    else:
        checksum = _b64(bytes.fromhex(sha256))
    # What S3 holds decides, also after a write of our own: a success is checked, a lost race or response is settled.
    for attempt in range(ATTEMPTS + 1):
        head = _head(aws, key)
        if head is not None:
            _check(aws, key, head, size, sha256, re.escape(checksum))
            return
        if attempt == ATTEMPTS:
            break
        if parts:
            _put_multipart(aws, key, path, size, sha256, parts)
        else:
            aws.find(
                "s3api",
                "put-object",
                *_object(aws, key),
                "--body",
                str(path),
                "--metadata",
                f"sha256={sha256}",
                "--checksum-sha256",
                checksum,
                "--if-none-match",
                "*",
                missing=_LOST_RACE,
            )
    raise ValueError(
        f"s3://{aws.bucket}/{key}: {ATTEMPTS} conditional writes conflicted and left no object"
    )


def verify(aws: Aws, key: str, size: int, sha256: str) -> None:
    """Check an object without its file, raising ValueError if it's missing or differs.

    Above ``SINGLE_PUT_LIMIT``, this doesn't prove the content (see the module docstring).
    """
    head = _head(aws, key)
    if head is None:
        raise ValueError(f"s3://{aws.bucket}/{key} is missing")
    if size <= SINGLE_PUT_LIMIT:
        checksum = re.escape(_b64(bytes.fromhex(sha256)))
    else:
        checksum = rf"[A-Za-z0-9+/]{{43}}=-{math.ceil(size / PART_SIZE)}"
    _check(aws, key, head, size, sha256, checksum)


def download(aws: Aws, key: str, path: Path, size: int, sha256: str) -> None:
    """Download to ``path``, which must not exist, and which appears only with the expected bytes.

    Raises ValueError otherwise. The parent directory must exist, on a filesystem with hard links.
    """
    exists = f"{path} already exists"
    if os.path.lexists(path):
        raise ValueError(exists)
    # Also holds what the CLI leaves behind when it's interrupted.
    with tempfile.TemporaryDirectory(dir=path.parent, prefix=".download-") as tmp:
        partial = Path(tmp) / "object"
        aws.call(
            "s3",
            "cp",
            f"s3://{aws.bucket}/{key}",
            str(partial),
            "--only-show-errors",
        )
        if partial.stat().st_size != size:
            raise ValueError(f"s3://{aws.bucket}/{key} isn't {size} bytes")
        with partial.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
                raise ValueError(f"s3://{aws.bucket}/{key} hasn't the SHA-256 {sha256}")
        try:
            os.link(partial, path)  # Unlike a rename, never replaces a file.
        except FileExistsError:
            raise ValueError(exists) from None
