"""Tests for benchmarks/harness/gzip/decode.py: what each decoder path accepts, rejects and leaves running."""

import gzip
import hashlib
import importlib.util
import json
import os
import random
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from benchmarks.harness.gzip import corpus, qualification
from benchmarks.harness.gzip.decode import (
    DecoderFailure,
    InvalidData,
    OutputLimit,
    Stream,
    decode,
    reader,
)

_XML = random.Random(0).randbytes(4096)
_GZ = gzip.compress(_XML, mtime=0)
_REPOSITORY = Path(__file__).parents[1]


def _installed(module: str) -> bool:
    return importlib.util.find_spec(module) is not None


_DECODERS = [
    pytest.param("gzip", None, id="gzip"),
    pytest.param("rapidgzip", None, id="rapidgzip"),
    pytest.param("rapidgzip-guarded", None, id="rapidgzip-guarded"),
    pytest.param(
        "isal",
        None,
        id="isal",
        marks=pytest.mark.skipif(not _installed("isal"), reason="needs isal"),
    ),
    pytest.param(
        "zlib-ng",
        None,
        id="zlib-ng",
        marks=pytest.mark.skipif(not _installed("zlib_ng"), reason="needs zlib-ng"),
    ),
    pytest.param(
        "gnu-gzip",
        shutil.which("gzip"),
        id="system-gzip",
        marks=pytest.mark.skipif(not shutil.which("gzip"), reason="needs gzip"),
    ),
]


def _write(path: Path, content: bytes) -> Path:
    path.write_bytes(content)
    return path


def _script(tmp_path: Path, body: str) -> str:
    """An executable standing in for gzip."""
    path = tmp_path / "decoder.sh"
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)
    return str(path)


@pytest.mark.parametrize(("name", "executable"), _DECODERS)
def test_decodes_every_member(
    tmp_path: Path, name: str, executable: str | None
) -> None:
    path = _write(tmp_path / "x.gz", _GZ + _GZ)

    result = decode(name, 1, path, executable, limit=2 * len(_XML), verify=True)

    assert result["xml_bytes"] == 2 * len(_XML)
    assert result["xml_sha256"] == hashlib.sha256(_XML + _XML).hexdigest()
    assert (
        0
        < result["first_byte_seconds"]
        <= result["last_byte_seconds"]
        <= result["decode_seconds"]
    )


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b"not gzip at all, only text", id="not-gzip"),
        pytest.param(_GZ[: len(_GZ) // 2], id="cut-mid-stream"),
        pytest.param(_GZ[:10], id="cut-after-header"),
        pytest.param(_GZ[:-8] + bytes(4) + _GZ[-4:], id="wrong-crc"),
        pytest.param(_GZ + b"junk", id="trailing-junk"),
    ],
)
def test_rejects_bad_input(tmp_path: Path, content: bytes) -> None:
    # The screen tests native decoders on malformed input only in supervised subprocesses.
    path = _write(tmp_path / "x.gz", content)

    with pytest.raises(ValueError):
        decode("gzip", 1, path, None, limit=2 * len(_XML), verify=False)


@pytest.mark.parametrize(("name", "executable"), _DECODERS)
def test_empty_output_has_no_byte_times(
    tmp_path: Path, name: str, executable: str | None
) -> None:
    path = _write(tmp_path / "x.gz", gzip.compress(b"", mtime=0))

    result = decode(name, 1, path, executable, limit=0, verify=False)

    assert result["xml_bytes"] == 0
    assert result["first_byte_seconds"] is None
    assert result["last_byte_seconds"] is None
    assert "xml_sha256" not in result


@pytest.mark.parametrize(
    "content",
    [
        _GZ[10:-8],
        _GZ[:3] + b"\xe0" + _GZ[4:],
        _GZ[:10],
        _GZ + b"not gzip",
        _GZ + bytes(16),
    ],
)
def test_guarded_rapidgzip_rejects_non_gzip_framing(
    tmp_path: Path, content: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    path = _write(tmp_path / "x.gz", content)
    config = {
        "name": "rapidgzip-guarded",
        "workers": 1,
        "executable": None,
        "crc": False,
    }
    result = qualification.measure(tmp_path, config, path, len(_XML), 10, verify=True)
    assert result["status"] == "invalid-data"


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "Failed to parse gzip/zlib header (-4: Invalid gzip/zlib wrapper found)!",
            InvalidData,
        ),
        (
            "[IsalInflateWrapper][Thread 42] Decoding failed with error code -1: Invalid deflate block found! Already decoded 0 B.",
            InvalidData,
        ),
        (
            "[IsalInflateWrapper][Thread 42] Decoding failed with error code -1: Allocation failed!",
            DecoderFailure,
        ),
        ("Failed to parse gzip/zlib header (unknown error)!", DecoderFailure),
    ],
)
def test_native_format_errors_are_distinct_from_decoder_failures(message, expected):
    def read(_size: int) -> bytes:
        raise RuntimeError(message)

    with pytest.raises(expected):
        Stream(read, (RuntimeError,)).read(1)


@pytest.mark.parametrize("flag", [0x20, 0x40, 0x80])
def test_empty_prefix_cannot_hide_reserved_flags(tmp_path, flag, monkeypatch):
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    bad = _GZ[:3] + bytes([flag]) + _GZ[4:]
    path = _write(tmp_path / "two.gz", gzip.compress(b"", mtime=0) + bad)
    config = {
        "name": "rapidgzip-guarded",
        "workers": 1,
        "executable": None,
        "crc": False,
    }
    result = qualification.measure(tmp_path, config, path, len(_XML), 10, verify=True)
    assert result["status"] == "invalid-data"


@pytest.mark.parametrize("valid", [True, False])
def test_production_qualification_checks_published_bytes_in_isolation(
    tmp_path, valid, monkeypatch
):
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    source = tmp_path / "source"
    source.mkdir()
    path = _write(
        source / "test.xml.gz", _GZ if valid else _GZ[:-8] + bytes(4) + _GZ[-4:]
    )
    config = {"name": "production", "workers": 1}
    result = qualification.measure(tmp_path, config, path, len(_XML), 15, verify=True)
    assert list(source.iterdir()) == [path]
    assert not list(tmp_path.glob("*.xml"))
    assert not list(tmp_path.glob("*.partial"))
    assert not list(tmp_path.glob("*.discogskit"))
    if valid:
        assert result["status"] == "ok"
        assert result["xml_bytes"] == len(_XML)
        assert result["xml_sha256"] == hashlib.sha256(_XML).hexdigest()
    else:
        assert result["status"] == "invalid-data"


@pytest.mark.parametrize(
    "case",
    [
        case
        for case in corpus.framing_cases()
        if case.name.startswith(("reserved-", "bad-header-crc"))
    ],
    ids=lambda case: case.name,
)
def test_production_rejects_malformed_member_headers(tmp_path, monkeypatch, case):
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    path = _write(tmp_path / "test.xml.gz", case.compressed)
    config = {"name": "production", "workers": 4}
    result = qualification.measure(tmp_path, config, path, 16 << 20, 75, verify=True)
    assert result["status"] == "invalid-data", result.get("error")


def test_g0_optional_fields_and_policy(tmp_path, monkeypatch):
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    config = {
        "name": "rapidgzip-guarded",
        "workers": 1,
        "executable": None,
        "crc": False,
    }
    cases = {case.name: case for case in corpus.cases()}
    for name in ("optional-fields", "optional-later"):
        case = cases[name]
        assert gzip.decompress(case.compressed) == case.original
    for name in ("bad-header-crc", "empty-last-truncated", "inter-member-padding"):
        path = _write(tmp_path / "bad.gz", cases[name].compressed)
        result = qualification.measure(tmp_path, config, path, 1 << 20, 10, verify=True)
        assert result["status"] == "invalid-data", name
    assert corpus.requirement("bad-header-crc", False) == "strict-policy"
    assert corpus.requirement("reserved-later-40", False) == "gzip-format"


def test_gnu_gzip_rejects_bad_header_checksum_and_reserved_flags(
    tmp_path: Path,
) -> None:
    try:
        executable = qualification.inventory(["gnu-gzip"])["gnu-gzip"]["executable"]
    except ValueError as exc:
        pytest.skip(str(exc))
    for case in corpus.cases():
        if case.name == "bad-header-crc" or case.name.startswith("reserved-"):
            path = _write(tmp_path / "case.gz", case.compressed)
            with pytest.raises(InvalidData):
                decode("gnu-gzip", 1, path, executable, limit=1 << 20, verify=True)


@pytest.mark.skipif(not _installed("isal"), reason="needs isal")
def test_isal_rejects_invalid_deflate_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    # DEFLATE block type 3 is reserved. Never run a native decoder on bad input in pytest itself.
    path = _write(tmp_path / "x.gz", _GZ[:10] + b"\x07" + _GZ[11:])
    config = {"name": "isal", "workers": 0, "executable": None, "crc": False}
    result = qualification.measure(tmp_path, config, path, len(_XML), 10, verify=True)
    assert result["status"] == "invalid-data"


def test_rejects_output_past_the_limit(tmp_path: Path) -> None:
    path = _write(tmp_path / "x.gz", _GZ)

    with pytest.raises(OutputLimit, match="exceeds"):
        decode("gzip", 1, path, None, limit=len(_XML) - 1, verify=False)


@pytest.mark.parametrize("name", ["gzip", "rapidgzip", "gnu-gzip"])
def test_missing_input_is_not_a_rejection(tmp_path: Path, name: str) -> None:
    executable = _script(tmp_path, "cat")

    with pytest.raises(FileNotFoundError):
        decode(name, 1, tmp_path / "missing.gz", executable, limit=1, verify=False)


@pytest.mark.skipif(os.name != "posix", reason="needs /bin/sh")
@pytest.mark.parametrize(
    ("body", "error"),
    [
        pytest.param("cat; echo odd input >&2", DecoderFailure, id="warning-status-0"),
        pytest.param(
            "echo 'gzip: stdin: not in gzip format' >&2; exit 1",
            InvalidData,
            id="format-error",
        ),
        pytest.param("echo 'read error' >&2; exit 1", DecoderFailure, id="io-error"),
        pytest.param(
            "echo 'gzip: stdin: read error -- not supported' >&2; exit 1",
            DecoderFailure,
            id="unsupported-io",
        ),
        pytest.param(
            "head -c 1000000 /dev/zero >&2; cat", DecoderFailure, id="stderr-flood"
        ),
        pytest.param("cat; exit 2", DecoderFailure, id="silent-status-2"),
        pytest.param("cat; kill -KILL $$", ChildProcessError, id="killed"),
    ],
)
def test_process_status_and_warnings(
    tmp_path: Path, body: str, error: type[Exception]
) -> None:
    path = _write(tmp_path / "x.gz", _GZ)

    with pytest.raises(error):
        decode(
            "gnu-gzip",
            1,
            path,
            _script(tmp_path, body),
            limit=len(_GZ),
            verify=False,
        )


@pytest.mark.skipif(os.name != "posix", reason="needs /bin/sh")
def test_stopping_early_leaves_no_process(tmp_path: Path) -> None:
    path = _write(tmp_path / "x.gz", _GZ)
    pid_path = tmp_path / "pid"
    executable = _script(
        tmp_path, f"echo $$ > '{pid_path}'; printf data; exec sleep 30"
    )

    with reader("gnu-gzip", 1, path, executable) as stream:
        assert stream.read(4) == b"data"

    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_path.read_text()), 0)


@pytest.mark.parametrize(
    ("content", "returncode", "expected"),
    [
        pytest.param(_GZ, 0, {"xml_bytes": len(_XML)}, id="decoded"),
        pytest.param(_GZ[:10], 1, {"failure": "invalid-data"}, id="rejected"),
    ],
)
def test_module_writes_decoded_json(
    tmp_path: Path, content: bytes, returncode: int, expected: dict[str, object]
) -> None:
    request = tmp_path / "request.json"
    request.write_text(
        json.dumps(
            {
                "crc": True,
                "executable": None,
                "limit": len(_XML),
                "name": "gzip",
                "path": str(_write(tmp_path / "x.gz", content)),
                "verify": False,
                "workers": 1,
            }
        )
    )

    completed = subprocess.run(
        [sys.executable, "-m", "benchmarks.harness.gzip.decode", str(request)],
        cwd=_REPOSITORY,
        timeout=30,
        check=False,
    )

    assert completed.returncode == returncode
    decoded = json.loads((tmp_path / "decoded.json").read_text())
    assert decoded.items() >= expected.items()
