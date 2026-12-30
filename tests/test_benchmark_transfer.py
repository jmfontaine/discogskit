"""Tests for benchmarks/aws/transfer.py, offline against a stand-in for the AWS CLI."""

import base64
import hashlib
import json
import socket
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from benchmarks.aws import campaign, transfer

ACCOUNT = "123456789012"
KEY = "datasets/20261101/full/digest/discogs_20261101_releases.xml.gz"
SMALL = b"0123456789"  # One PutObject.
LARGE = b"abcdefghijklmnopqrstu"  # Six parts of 4 bytes.


def b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def composite(data: bytes, part_size: int) -> str:
    parts = [data[i : i + part_size] for i in range(0, len(data), part_size)]
    return f"{b64(b''.join(hashlib.sha256(p).digest() for p in parts))}-{len(parts)}"


class S3Error(Exception):
    pass


class FakeS3:
    """One bucket in memory, with S3's conditional writes and checksums, behind the CLI calls ``transfer`` makes."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, dict[str, Any]]] = {}
        self.uploads: dict[str, dict[str, Any]] = {}
        self.operations: list[str] = []
        self.hooks: dict[str, Callable[[dict[str, str]], object]] = {}
        self.created = 0

    def __call__(self, command: Sequence[str]) -> subprocess.CompletedProcess[str]:
        service, operation, *rest = command[5:-2]
        self.operations.append(operation)
        positional = []
        while rest and not rest[0].startswith("--"):
            positional.append(rest.pop(0))
        options = {
            rest[i]: rest[i + 1]
            for i in range(0, len(rest), 2)
            if rest[i] != "--only-show-errors"
        }
        if service == "s3api":
            assert options["--expected-bucket-owner"] == ACCOUNT
        try:
            if hook := self.hooks.get(operation):
                hook(options)
            if service == "s3":
                Path(positional[1]).write_bytes(
                    self.objects[self._key(positional[0])][0]
                )
                output = {}
            else:
                handler = {
                    "abort-multipart-upload": self.abort_multipart_upload,
                    "complete-multipart-upload": self.complete_multipart_upload,
                    "create-multipart-upload": self.create_multipart_upload,
                    "head-object": self.head_object,
                    "put-object": self.put_object,
                    "upload-part": self.upload_part,
                }[operation]
                output = handler(options)
        except S3Error as exc:
            message = (
                f"An error occurred ({exc}) when calling the {operation} operation"
            )
            return subprocess.CompletedProcess(command, 254, "", message)
        return subprocess.CompletedProcess(command, 0, json.dumps(output), "")

    @staticmethod
    def _key(uri: str) -> str:
        return uri.split("/", 3)[3]

    def store(
        self, key: str, data: bytes, *, part_size: int = 0, sha256: str = ""
    ) -> None:
        """Put an object there, as another writer would."""
        head = {
            "ChecksumSHA256": composite(data, part_size) if part_size else b64(data),
            "ContentLength": len(data),
            "Metadata": {"sha256": sha256 or sha(data)},
        }
        self.objects[key] = (data, head)

    def head_object(self, options: dict[str, str]) -> dict[str, Any]:
        assert options["--checksum-mode"] == "ENABLED"
        if options["--key"] not in self.objects:
            raise S3Error("404")
        return self.objects[options["--key"]][1]

    def _create(
        self, options: dict[str, str], data: bytes, checksum: str, metadata: str
    ) -> None:
        key = options["--key"]
        if options.get("--if-none-match") == "*" and key in self.objects:
            raise S3Error("PreconditionFailed")
        head = {
            "ChecksumSHA256": checksum,
            "ContentLength": len(data),
            "Metadata": dict([metadata.split("=", 1)]),
        }
        self.objects[key] = (data, head)

    def put_object(self, options: dict[str, str]) -> dict[str, Any]:
        data = Path(options["--body"]).read_bytes()
        if options["--checksum-sha256"] != b64(data):
            raise S3Error("BadDigest")
        self._create(options, data, b64(data), options["--metadata"])
        return {}

    def create_multipart_upload(self, options: dict[str, str]) -> dict[str, Any]:
        self.created += 1
        upload_id = f"upload-{self.created}"
        self.uploads[upload_id] = {"metadata": options["--metadata"], "parts": {}}
        return {"UploadId": upload_id}

    def _upload(self, options: dict[str, str]) -> dict[str, Any]:
        if options["--upload-id"] not in self.uploads:
            raise S3Error("NoSuchUpload")
        return self.uploads[options["--upload-id"]]

    def upload_part(self, options: dict[str, str]) -> dict[str, Any]:
        upload = self._upload(options)
        data = Path(options["--body"]).read_bytes()
        if options["--checksum-sha256"] != b64(data):
            raise S3Error("BadDigest")
        etag = f'"{sha(data)}"'
        upload["parts"][int(options["--part-number"])] = (etag, data)
        return {"ETag": etag}

    def complete_multipart_upload(self, options: dict[str, str]) -> dict[str, Any]:
        upload = self._upload(options)
        listed = json.loads(options["--multipart-upload"])["Parts"]
        assert [p["PartNumber"] for p in listed] == sorted(upload["parts"])
        chunks = []
        for part in listed:
            etag, data = upload["parts"][part["PartNumber"]]
            assert (part["ETag"], part["ChecksumSHA256"]) == (etag, b64(data))
            chunks.append(data)
        data = b"".join(chunks)
        assert int(options["--mpu-object-size"]) == len(data)
        checksum = composite(data, len(chunks[0]))
        self._create(options, data, checksum, upload["metadata"])
        del self.uploads[options["--upload-id"]]
        return {}

    def abort_multipart_upload(self, options: dict[str, str]) -> dict[str, Any]:
        self._upload(options)
        del self.uploads[options["--upload-id"]]
        return {}


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> FakeS3:
    """No process or connection can leave the tests, and parts are a few bytes."""

    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("the test reached outside the stand-in")

    monkeypatch.setattr(subprocess, "Popen", refuse)
    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(transfer, "SINGLE_PUT_LIMIT", len(SMALL))
    monkeypatch.setattr(transfer, "PART_SIZE", 4)
    return FakeS3()


@pytest.fixture
def aws(s3: FakeS3) -> campaign.Aws:
    return campaign.Aws("synthetic", ACCOUNT, s3)


def source(tmp_path: Path, data: bytes) -> Path:
    path = tmp_path / "source"
    path.write_bytes(data)
    return path


def writes(s3: FakeS3) -> list[str]:
    return [o for o in s3.operations if o != "head-object"]


both_layouts = pytest.mark.parametrize("data", [SMALL, LARGE], ids=["single", "parts"])


@pytest.mark.parametrize("data", [b"", SMALL, SMALL + b"!", LARGE[:12], LARGE], ids=len)
def test_put_creates_once_and_verify_accepts_it(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, data: bytes
) -> None:
    path = source(tmp_path, data)

    transfer.put(aws, KEY, path, sha(data))
    first = writes(s3)
    transfer.put(aws, KEY, path, sha(data))
    transfer.verify(aws, KEY, len(data), sha(data))

    assert s3.objects[KEY][0] == data
    assert writes(s3) == first
    assert s3.uploads == {}


@both_layouts
def test_put_never_replaces_other_content(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, data: bytes
) -> None:
    other = data[::-1]
    s3.store(KEY, other, part_size=4 if data == LARGE else 0)

    with pytest.raises(ValueError, match="metadata"):
        transfer.put(aws, KEY, source(tmp_path, data), sha(data))

    assert s3.objects[KEY][0] == other
    assert writes(s3) == []


@both_layouts
def test_matching_metadata_alone_is_not_proof(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, data: bytes
) -> None:
    s3.store(KEY, data[::-1], part_size=4 if data == LARGE else 0, sha256=sha(data))

    with pytest.raises(ValueError, match="checksum"):
        transfer.put(aws, KEY, source(tmp_path, data), sha(data))


@both_layouts
def test_put_refuses_a_file_with_another_digest_before_calling_s3(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, data: bytes
) -> None:
    with pytest.raises(ValueError, match="hasn't the SHA-256"):
        transfer.put(aws, KEY, source(tmp_path, data), sha(b"something else"))

    assert s3.operations == []


@pytest.mark.parametrize("operation", ["put-object", "complete-multipart-upload"])
@pytest.mark.parametrize("same", [True, False], ids=["same-bytes", "other-bytes"])
def test_the_loser_of_a_race_checks_the_winner(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, operation: str, same: bool
) -> None:
    multipart = operation == "complete-multipart-upload"
    data = LARGE if multipart else SMALL
    winner = data if same else data[::-1]
    s3.hooks[operation] = lambda _: s3.store(
        KEY, winner, part_size=4 if multipart else 0
    )
    path = source(tmp_path, data)

    if same:
        transfer.put(aws, KEY, path, sha(data))
    else:
        with pytest.raises(ValueError):
            transfer.put(aws, KEY, path, sha(data))

    assert s3.objects[KEY][0] == winner
    assert s3.uploads == {}


def fail(error: str, times: int) -> Callable[[dict[str, str]], None]:
    remaining = [error] * times

    def hook(_: dict[str, str]) -> None:
        if remaining:
            raise S3Error(remaining.pop())

    return hook


@pytest.mark.parametrize("operation", ["put-object", "complete-multipart-upload"])
def test_a_conditional_conflict_is_retried_a_bounded_number_of_times(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, operation: str
) -> None:
    data = LARGE if operation == "complete-multipart-upload" else SMALL
    path = source(tmp_path, data)

    s3.hooks[operation] = fail("ConditionalRequestConflict", transfer.ATTEMPTS)
    with pytest.raises(ValueError, match="conflicted"):
        transfer.put(aws, KEY, path, sha(data))
    assert (s3.objects, s3.uploads) == ({}, {})

    s3.hooks[operation] = fail("ConditionalRequestConflict", 1)
    transfer.put(aws, KEY, path, sha(data))
    assert s3.objects[KEY][0] == data
    assert s3.uploads == {}


def test_a_completion_whose_response_was_lost_counts(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws
) -> None:
    def complete_then_retry(options: dict[str, str]) -> None:
        s3.complete_multipart_upload(options)
        raise S3Error("NoSuchUpload")

    s3.hooks["complete-multipart-upload"] = complete_then_retry

    transfer.put(aws, KEY, source(tmp_path, LARGE), sha(LARGE))

    assert s3.objects[KEY][0] == LARGE


@pytest.mark.parametrize("operation", ["upload-part", "complete-multipart-upload"])
@pytest.mark.parametrize("error", [KeyboardInterrupt, S3Error("InternalError")])
def test_a_failed_upload_aborts_only_itself(
    tmp_path: Path,
    s3: FakeS3,
    aws: campaign.Aws,
    operation: str,
    error: BaseException | type[BaseException],
) -> None:
    s3.uploads["someone-else"] = {"metadata": "", "parts": {}}

    def hook(options: dict[str, str]) -> None:
        if options.get("--part-number", "2") == "2":
            raise error

    s3.hooks[operation] = hook
    expected = (
        KeyboardInterrupt if error is KeyboardInterrupt else campaign.CampaignError
    )

    with pytest.raises(expected):
        transfer.put(aws, KEY, source(tmp_path, LARGE), sha(LARGE))

    assert list(s3.uploads) == ["someone-else"]
    assert s3.objects == {}


def test_a_file_changed_during_the_upload_is_rejected(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws
) -> None:
    path = source(tmp_path, LARGE)
    s3.hooks["create-multipart-upload"] = lambda _: source(tmp_path, LARGE[::-1])

    with pytest.raises(campaign.CampaignError, match="BadDigest"):
        transfer.put(aws, KEY, path, sha(LARGE))

    assert (s3.objects, s3.uploads) == ({}, {})


def test_a_failed_abort_doesnt_hide_the_failure(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws
) -> None:
    s3.hooks["upload-part"] = fail("InternalError", 1)
    s3.hooks["abort-multipart-upload"] = fail("AccessDenied", 1)

    with pytest.raises(campaign.CampaignError, match="InternalError") as raised:
        transfer.put(aws, KEY, source(tmp_path, LARGE), sha(LARGE))

    assert "upload-1 wasn't aborted" in raised.value.__notes__[0]


def test_put_doesnt_write_when_it_cant_tell_whether_the_object_exists(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws
) -> None:
    s3.hooks["head-object"] = fail("403", 1)

    with pytest.raises(campaign.CampaignError, match="403"):
        transfer.put(aws, KEY, source(tmp_path, SMALL), sha(SMALL))

    assert writes(s3) == []


@pytest.mark.parametrize(
    ("data", "change", "match"),
    [
        (SMALL, {"ContentLength": 9}, "bytes"),
        (SMALL, {"Metadata": {}}, "metadata"),
        (SMALL, {"ChecksumSHA256": b64(b"other")}, "checksum"),
        (SMALL, {"ChecksumSHA256": composite(SMALL, 4)}, "checksum"),
        (SMALL, {"ChecksumSHA256": None}, "none"),
        (LARGE, {"ChecksumSHA256": composite(LARGE, 8)}, "checksum"),
        (LARGE, {"ChecksumSHA256": b64(LARGE)}, "checksum"),
        (LARGE, {"ChecksumSHA256": None}, "none"),
    ],
)
def test_verify_rejects_what_differs(
    s3: FakeS3, aws: campaign.Aws, data: bytes, change: dict[str, Any], match: str
) -> None:
    s3.store(KEY, data, part_size=4 if data == LARGE else 0)
    head = s3.objects[KEY][1]
    head.update(change)
    if head["ChecksumSHA256"] is None:
        del head["ChecksumSHA256"]

    with pytest.raises(ValueError, match=match):
        transfer.verify(aws, KEY, len(data), sha(data))


def test_verify_rejects_a_missing_object(aws: campaign.Aws) -> None:
    with pytest.raises(ValueError, match="missing"):
        transfer.verify(aws, KEY, len(SMALL), sha(SMALL))


@both_layouts
def test_download_creates_the_file_with_the_expected_bytes(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, data: bytes
) -> None:
    s3.store(KEY, data)

    transfer.download(aws, KEY, tmp_path / "file", len(data), sha(data))

    assert (tmp_path / "file").read_bytes() == data
    assert [p.name for p in tmp_path.iterdir()] == ["file"]


def cut_off(options: dict[str, str]) -> None:
    raise S3Error("RequestTimeout")


@pytest.mark.parametrize(
    ("stored", "error"),
    [
        (SMALL[::-1], ValueError),
        (SMALL[:-1], ValueError),
        (None, campaign.CampaignError),
    ],
    ids=["other-digest", "truncated", "transport"],
)
def test_a_failed_download_leaves_nothing(
    tmp_path: Path,
    s3: FakeS3,
    aws: campaign.Aws,
    stored: bytes | None,
    error: type[Exception],
) -> None:
    if stored is None:
        s3.hooks["cp"] = cut_off
    else:
        s3.store(KEY, stored)

    with pytest.raises(error):
        transfer.download(aws, KEY, tmp_path / "file", len(SMALL), sha(SMALL))

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("dangling", [False, True], ids=["file", "dangling-link"])
def test_download_refuses_an_existing_path(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws, dangling: bool
) -> None:
    path = tmp_path / "file"
    if dangling:
        path.symlink_to(tmp_path / "nowhere")
    else:
        path.write_bytes(b"mine")

    with pytest.raises(ValueError, match="already exists"):
        transfer.download(aws, KEY, path, len(SMALL), sha(SMALL))

    assert s3.operations == []
    assert path.is_symlink() if dangling else path.read_bytes() == b"mine"


def test_download_doesnt_replace_a_file_created_meanwhile(
    tmp_path: Path, s3: FakeS3, aws: campaign.Aws
) -> None:
    path = tmp_path / "file"
    s3.store(KEY, SMALL)
    s3.hooks["cp"] = lambda _: path.write_bytes(b"theirs")

    with pytest.raises(ValueError, match="already exists"):
        transfer.download(aws, KEY, path, len(SMALL), sha(SMALL))

    assert path.read_bytes() == b"theirs"
    assert [p.name for p in tmp_path.iterdir()] == ["file"]
