"""Qualify decoders and check production XML publication independently before timing."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import sys
import zlib
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from .. import metrics
from ..results import read, save
from . import corpus

DECODERS = ("rapidgzip", "gzip", "isal", "zlib-ng", "gnu-gzip", "pigz")


def inventory(names: list[str]) -> dict[str, Any]:
    """Resolve executables once. In particular, macOS gzip is not GNU gzip."""
    tools: dict[str, Any] = {}
    for name in names:
        if name == "gzip":
            tools[name] = {"zlib": zlib.ZLIB_RUNTIME_VERSION}
        elif name in ("gnu-gzip", "pigz"):
            for program in ("ggzip", "gzip") if name == "gnu-gzip" else ("pigz",):
                if not (binary := shutil.which(program)):
                    continue
                path = Path(binary).absolute()
                banner = subprocess.check_output(
                    [str(path), "--version"],
                    env={"PATH": os.defpath},
                    stderr=subprocess.STDOUT,
                    text=True,
                    timeout=5,
                )
                if name == "gnu-gzip" and "Free Software Foundation" not in banner:
                    continue
                if name == "pigz" and not banner.startswith("pigz "):
                    continue
                with path.open("rb") as stream:
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                tools[name] = {
                    "executable": str(path),
                    "sha256": digest,
                    "version": banner.splitlines()[0],
                }
                break
            else:
                raise ValueError(
                    f"{name} not found on PATH; install it or omit it from decoders"
                )
        else:
            try:
                tools[name] = {"version": version(name)}
            except PackageNotFoundError as exc:
                raise ValueError(
                    f"Missing {name}; run with --group gzip-screen"
                ) from exc
    return tools


def measure(
    directory: Path,
    candidate: dict[str, Any],
    path: Path,
    limit: int,
    timeout: int,
    *,
    verify: bool,
    diagnostic: bool = False,
) -> dict[str, Any]:
    """Never load the decoder in the supervisor. Require both a clean process and a complete reply."""
    request = directory / "request.json"
    decoded = directory / "decoded.json"
    decoded.unlink(missing_ok=True)
    save(request, {**candidate, "path": str(path), "limit": limit, "verify": verify})
    env = {k: v for k, v in os.environ.items() if k not in ("GZIP", "PIGZ")}
    env["DISCOGSKIT_BENCH_DIAGNOSTIC"] = "1" if diagnostic else "0"
    result = metrics.measure(
        [sys.executable, "-m", "benchmarks.harness.gzip.decode", str(request)],
        env,
        directory,
        directory / "output.log",
        timeout,
        {},
    )
    reply = read(decoded) if decoded.exists() else {}
    if result["diagnostics"]["leftover_processes"]:
        result["status"] = "leaked-process"
    elif result["status"] == "failed":
        if result["returncode"] < 0:
            result["status"] = "crash"
        elif result["returncode"] == 1 and reply.get("failure"):
            result["status"] = reply["failure"]
        else:
            result["status"] = "adapter-failure"
    elif result["status"] == "ok" and "xml_bytes" not in reply:
        result["status"] = "missing-result"
    return result | reply


def _verdict(result: dict[str, Any], expected: tuple[int, str] | None) -> str:
    if result["status"] == "invalid-data" and expected is None:
        return "ok"
    if result["status"] != "ok":
        return result["status"]
    if expected is None:
        return "accepted-invalid"
    if (result["xml_bytes"], result["xml_sha256"]) != expected:
        return "wrong-output"
    return "ok"


def qualify(
    output: Path,
    candidates: dict[str, dict[str, Any]],
    inputs: dict[Path, dict[str, Any]],
    timeout: int,
    *,
    production_workers: int,
) -> tuple[dict[str, dict[str, str]], bool]:
    """Record every failure. A crash, timeout or other process failure is never a successful rejection."""
    # Only production writes XML, and only one attempt runs at a time.
    largest = max((info["xml_bytes"] for info in inputs.values()), default=0)
    largest = max(largest, 4097 << 20)
    if shutil.disk_usage(output).free < largest + (512 << 20):
        raise ValueError(
            "Need space for one decompressed file and 512 MiB of G0 scratch"
        )
    candidates = {
        "production": {"name": "production", "workers": production_workers},
        **candidates,
    }
    failed: dict[str, dict[str, str]] = {label: {} for label in candidates}
    requirements: dict[str, str] = {}
    fixtures: dict[str, dict[str, Any]] = {}
    observations: dict[str, Any] = {}
    with TemporaryDirectory(dir=output) as tmp:
        work = Path(tmp)
        sample = work / "case.gz"

        def check(
            case: str,
            path: Path,
            original: tuple[int, str] | None,
            seconds: int,
            *,
            gz_sha256: str,
            reject: bool = False,
        ) -> None:
            requirements[case] = corpus.requirement(case, not reject)
            fixture: dict[str, Any] = {
                "gz_bytes": path.stat().st_size,
                "gz_sha256": gz_sha256,
                "expected": "reject" if reject else "decode",
            }
            if original is not None:
                fixture["original_xml_bytes"], fixture["original_xml_sha256"] = original
            fixtures[case] = fixture
            expected = None if reject else original
            rows = observations[case] = {}
            for label, config in candidates.items():
                # Production writes an XML, a marker and a lock. Never put them
                # beside the source or let another case reuse a previous XML.
                with TemporaryDirectory(dir=work) as attempt:
                    directory = Path(attempt)
                    result = measure(
                        directory,
                        config,
                        path,
                        expected[0] if expected else 16 << 20,
                        max(seconds, min(timeout, 75))
                        if label == "production"
                        else seconds,
                        verify=True,
                    )
                    verdict = _verdict(result, expected)
                    rows[label] = {
                        "outcome": verdict,
                        "returncode": result["returncode"],
                    }
                    for key in ("xml_bytes", "xml_sha256"):
                        if key in result:
                            rows[label][key] = result[key]
                    if verdict != "ok":
                        failed[label][case] = verdict
                        rows[label]["error"] = (
                            result.get("error")
                            or (directory / "output.log").read_text()[-2000:]
                        )
                        print(
                            f"G0 {label} {case}: {verdict} ({requirements[case]})",
                            flush=True,
                        )
            save(
                output / "qualification.json",
                {
                    "cases": observations,
                    "failed": failed,
                    "fixtures": fixtures,
                    "requirements": requirements,
                    "production_workers": production_workers,
                },
            )

        for fixture in corpus.cases():
            sample.write_bytes(fixture.compressed)
            xml = fixture.original
            original = (
                None if xml is None else (len(xml), hashlib.sha256(xml).hexdigest())
            )
            check(
                fixture.name,
                sample,
                original,
                min(timeout, 5),
                gz_sha256=hashlib.sha256(fixture.compressed).hexdigest(),
                reject=fixture.reject,
            )
        print("G0: verifying supplied inputs", flush=True)
        for path, info in inputs.items():
            check(
                path.name,
                path,
                (info["xml_bytes"], info["xml_sha256"]),
                timeout,
                gz_sha256=info["gz_sha256"],
            )
        for case, split in (("wrapped-size", False), ("multi-member-over-4gib", True)):
            print(f"G0: verifying {case}", flush=True)
            sample.unlink()
            original = corpus.wrapped_size(sample, split=split)
            with sample.open("rb") as stream:
                compressed_digest = hashlib.file_digest(stream, "sha256").hexdigest()
            check(case, sample, original, timeout, gz_sha256=compressed_digest)
    production_passed = not failed.pop("production")
    return failed, production_passed
