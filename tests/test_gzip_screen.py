"""A bad decoder must not get a speed result, even when other decoders qualify."""

from __future__ import annotations

import gzip
import hashlib
from contextlib import nullcontext
from pathlib import Path

import pytest

from benchmarks.harness import plan, results, runner
from benchmarks.harness.gzip import corpus, qualification, screen

EXPERIMENT = runner.ROOT / "benchmarks/experiments/gzip-decode.yaml"


@pytest.mark.parametrize(
    ("cpus", "workers"), [(1, 1), (4, 2), (8, 4), (12, 6), (16, 8), (24, 12), (32, 16)]
)
def test_default_comparison_is_budgeted_even_off_grid(cpus: int, workers: int) -> None:
    spec = plan.load(EXPERIMENT)
    configs = screen._configurations(
        spec,
        cpus,
        2,
        production_workers=plan.defaults("parquet", host_cpus=cpus)["parse_workers"],
    )
    assert configs[f"rapidgzip-guarded-{workers}"]["workers"] == workers
    assert configs[f"rapidgzip-raw-{workers}-crc"]["crc"]
    eligible, references, diagnostics = screen._selection(
        configs, {key: {} for key in configs}, True
    )
    runs = screen._blocks(eligible, references, diagnostics, ["subset", "full"], spec)
    assert (
        len(runs) == screen.max_runs(spec, configs, 2) <= spec["execution"]["max_runs"]
    )
    spec["execution"]["max_runs"] = len(runs) - 1
    with pytest.raises(ValueError, match="max_runs"):
        screen._configurations(spec, cpus, 2, production_workers=workers)


def test_guarded_baseline_remains_when_raw_decoder_is_omitted() -> None:
    spec = plan.load(EXPERIMENT) | {"decoders": ["gzip"]}
    configs = screen._configurations(spec, 12, 2, production_workers=6)
    assert set(configs) == {"gzip", "rapidgzip-guarded-6"}


@pytest.mark.parametrize(
    ("logical", "available", "production", "alternative"),
    [(16, 4, 8, 2), (32, 8, 16, 4), (32, 12, 16, 6)],
)
def test_constrained_screen_compares_with_actual_cli_default(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    logical: int,
    available: int,
    production: int,
    alternative: int,
) -> None:
    defaults = plan.defaults("parquet", host_cpus=logical)
    monkeypatch.setattr(plan, "defaults", lambda target: defaults)
    monkeypatch.setattr(
        screen.environment,
        "discover",
        lambda _: {"cpus": available, "cpus_logical": logical},
    )
    monkeypatch.setattr(runner, "checkout_lock", nullcontext)
    monkeypatch.setattr(runner, "_revision", dict)
    monkeypatch.delenv("DISCOGSKIT_BENCH_UPLOAD", raising=False)
    monkeypatch.setattr(
        qualification, "inventory", lambda names: {name: {} for name in names}
    )
    files = []
    checksums = []
    for entity in ("releases", "artists"):
        path = tmp_path / f"discogs_20261201_{entity}.xml.gz"
        data = gzip.compress(f"<{entity}/>".encode(), mtime=0)
        path.write_bytes(data)
        files.append(path)
        checksums.append(f"{hashlib.sha256(data).hexdigest()}  {path.name}\n")
    (tmp_path / "discogs_20261201_CHECKSUM.txt").write_text("".join(checksums))

    def qualify(_output, configs, _inputs, _timeout, *, production_workers):
        assert production_workers == production
        assert configs[f"rapidgzip-raw-{production}-crc"]["crc"]
        assert f"rapidgzip-raw-{alternative}-crc" not in configs
        return {key: {} for key in configs}, True

    monkeypatch.setattr(qualification, "qualify", qualify)

    def stop_before_decoding(*args, **kwargs):
        raise InterruptedError("captured plan")

    monkeypatch.setattr(qualification, "measure", stop_before_decoding)
    output = tmp_path / "screen"
    with pytest.raises(InterruptedError, match="captured plan"):
        screen.screen_decoders(EXPERIMENT, files, output, qualify_only=False)
    schedule = results.read(output / "plan.json")
    assert schedule["baseline"] == f"rapidgzip-guarded-{production}"
    for count in (production, alternative):
        assert (
            sum(
                row["decoder"] == f"rapidgzip-guarded-{count}"
                and row["mode"] == "standard"
                for row in schedule["runs"]
            )
            == 6
        )
    if (logical, available) == (32, 12):
        assert len(schedule["runs"]) == 146


def test_qualification_preserves_malformed_output_and_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    raw = b"<artists/>"
    compressed = gzip.compress(raw, mtime=0)
    padded = compressed + bytes(16)
    cases = [corpus.Case("zero-padding", padded, raw)]
    monkeypatch.setattr(corpus, "cases", lambda: iter(cases))

    def small_wrap(path: Path, *, split: bool) -> tuple[int, str]:
        path.write_bytes(compressed)
        return len(raw), hashlib.sha256(raw).hexdigest()

    monkeypatch.setattr(corpus, "wrapped_size", small_wrap)
    config = {"name": "gzip", "workers": 0, "crc": False, "executable": None}
    failed, _ = qualification.qualify(
        tmp_path, {"gzip": config}, {}, 10, production_workers=1
    )
    assert failed["gzip"] == {"zero-padding": "accepted-invalid"}
    report = results.read(tmp_path / "qualification.json")
    fixture = report["fixtures"]["zero-padding"]
    assert fixture["expected"] == "reject"
    assert fixture["gz_sha256"] == hashlib.sha256(padded).hexdigest()
    assert fixture["gz_bytes"] == len(padded)
    row = report["cases"]["zero-padding"]["gzip"]
    assert row["xml_bytes"] == fixture["original_xml_bytes"] == len(raw)
    assert (
        row["xml_sha256"]
        == fixture["original_xml_sha256"]
        == hashlib.sha256(raw).hexdigest()
    )
    assert (
        report["fixtures"]["wrapped-size"]["gz_sha256"]
        == hashlib.sha256(compressed).hexdigest()
    )


def test_repetition_blocks_respect_host_and_run_budget() -> None:
    spec = plan.load(EXPERIMENT)
    configs = screen._configurations(spec, 4, 2, production_workers=2)
    assert {
        row["workers"] for row in configs.values() if row["name"] == "rapidgzip"
    } == {1, 2, 4}
    files = ["subset", "full"]
    failed = {label: {} for label in configs}
    failed["isal"] = failed["pigz"] = {"junk": "accepted-invalid"}
    eligible, references, diagnostics = screen._selection(configs, failed, True)
    assert references == ["isal", "pigz"]
    runs = screen._blocks(eligible, references, diagnostics, files, spec)
    assert len(runs) == screen.max_runs(spec, configs, 2)
    assert all(row["mode"] == "diagnostic" for row in runs[-2 * len(diagnostics) :])
    timed = runs[: -2 * len(diagnostics)]
    size = len(timed) // spec["repeats"]
    for repeat in range(1, spec["repeats"] + 1):
        block = timed[(repeat - 1) * size : repeat * size]
        assert {row["repeat"] for row in block} == {repeat}
        assert sorted((row["decoder"], row["file"], row["mode"]) for row in block) == (
            sorted(
                (name, file, "reference" if name in references else "standard")
                for name in eligible + references
                for file in files
            )
        )
    spec["execution"]["max_runs"] = len(runs) - 1
    with pytest.raises(ValueError, match="max_runs"):
        screen._configurations(spec, 4, 2, production_workers=2)


@pytest.mark.parametrize(
    "status",
    [
        "decoder-failure",
        "resource-limit",
        "adapter-failure",
        "crash",
        "timeout",
        "oom",
        "leaked-process",
        "missing-result",
    ],
)
def test_process_failure_does_not_prove_rejection(status: str) -> None:
    assert qualification._verdict({"status": status}, None) != "ok"


def test_corruption_and_short_output_do_not_count_as_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    path = tmp_path / "case.gz"
    raw = b"<artists/>"
    path.write_bytes(gzip.compress(raw, mtime=0))
    config = {"name": "gzip", "workers": 0, "executable": None, "crc": False}
    result = qualification.measure(tmp_path, config, path, 1024, 10, verify=True)
    assert qualification._verdict(result, None) == "accepted-invalid"
    assert (
        qualification._verdict(
            result, (len(raw), hashlib.sha256(bytes(len(raw))).hexdigest())
        )
        == "wrong-output"
    )
    limited = qualification.measure(tmp_path, config, path, 1, 10, verify=True)
    assert qualification._verdict(limited, None) == "resource-limit"
    path.write_bytes(path.read_bytes()[:-1])
    result = qualification.measure(tmp_path, config, path, 1024, 10, verify=True)
    assert qualification._verdict(result, None) == "ok"
    assert (
        qualification._verdict(result, (len(raw), hashlib.sha256(raw).hexdigest()))
        == "invalid-data"
    )


def test_timing_discards_output_and_checks_changed_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DISCOGSKIT_BENCH_CGROUP", raising=False)
    path = tmp_path / "discogs_20261201_artists.xml.gz"
    data = b"<artist/>" * 1000
    compressed = gzip.compress(data, mtime=0)
    path.write_bytes(compressed)
    info = {
        "xml_bytes": len(data),
        "gz_bytes": len(compressed),
        "gz_sha256": hashlib.sha256(compressed).hexdigest(),
    }
    config = {"name": "gzip", "workers": 0, "executable": None, "crc": False}
    spec = plan.load(EXPERIMENT) | {"repeats": 1}
    configs = {
        "gzip": config,
        "permissive": config,
        "control": config | {"crc": True},
        "unsafe": config,
    }
    failed = {
        "gzip": {},
        "permissive": {"junk": "accepted-invalid"},
        "control": {"junk": "accepted-invalid"},
        "unsafe": {"case": "crash"},
    }
    args = ({path.name: path}, {path: info}, spec, configs, failed, "gzip")
    assert screen._timed(tmp_path, *args)
    runs = results.read(tmp_path / "plan.json")["runs"]
    measured = {
        (row["decoder"], row["mode"]): results.read(
            tmp_path / "runs" / row["id"] / "result.json"
        )
        for row in runs
    }
    assert measured.keys() == {
        ("gzip", "standard"),
        ("permissive", "reference"),
        ("gzip", "diagnostic"),
        ("permissive", "diagnostic"),
        ("control", "diagnostic"),
    }
    observation = measured["gzip", "standard"]
    assert "xml_sha256" not in observation
    assert "samples" not in observation["diagnostics"]
    assert "samples" not in measured["permissive", "reference"]["diagnostics"]
    summary = results.read(tmp_path / "summary.json")
    assert [row["decoder"] for row in summary["medians"]] == ["gzip"]
    assert summary["medians"][0]["runs"] == 1
    (reference,) = summary["references"]
    assert reference["decoder"] == "permissive"
    assert reference["eligible"] is False
    assert reference["paired_speedup"] == pytest.approx(
        observation["decode_seconds"]
        / measured["permissive", "reference"]["decode_seconds"]
    )
    diagnostic = {row["decoder"]: row for row in summary["diagnostics"]}
    assert diagnostic.keys() == {"gzip", "permissive", "control"}
    assert diagnostic["control"]["disqualified_reference"]
    assert not diagnostic["gzip"]["disqualified_reference"]
    assert "samples" in measured["gzip", "diagnostic"]["diagnostics"]
    assert observation["mib_per_second"] * observation[
        "decode_seconds"
    ] == pytest.approx(len(data) / 2**20)
    assert not list(tmp_path.rglob("*.xml"))
    info["xml_bytes"] += 1
    output = tmp_path / "short"
    output.mkdir()
    assert not screen._timed(output, *args)
    assert "mib_per_second" not in results.read(output / "summary.json")["medians"][0]
    path.write_bytes(gzip.compress(b"different", mtime=0))
    with pytest.raises(ValueError, match="changed"):
        screen._warm(path, info)


def test_references_require_all_valid_inputs_and_clean_execution() -> None:
    configs = {
        key: {"crc": False} for key in ("ok", "permissive", "wrong", "crash", "unknown")
    }
    bad = {"junk": "accepted-invalid"}
    failures = {
        "ok": {},
        "permissive": bad,
        "wrong": bad | {"full": "wrong-output"},
        "crash": bad | {"cut": "crash"},
        "unknown": bad | {"cut": "decoder-failure"},
    }
    assert screen._selection(configs, failures, True) == (
        ["ok"],
        ["permissive"],
        ["ok", "permissive"],
    )
    assert screen._selection(configs, failures, False) == (["ok"], [], ["ok"])


def test_no_eligible_decoder_fails_without_launching_references(tmp_path: Path) -> None:
    configs = {"only": {"crc": False}}
    assert not screen._timed(
        tmp_path,
        {},
        {},
        plan.load(EXPERIMENT),
        configs,
        {"only": {"bad": "accepted-invalid"}},
        "only",
    )
    assert not results.read(tmp_path / "summary.json")["completed"]
    assert not (tmp_path / "runs").exists()


def test_disqualified_baseline_is_not_compared_against(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "case.gz"
    path.write_bytes(b"compressed")
    info = {
        "xml_bytes": 1,
        "gz_bytes": 10,
        "gz_sha256": hashlib.sha256(b"compressed").hexdigest(),
    }
    measured = {
        "status": "ok",
        "xml_bytes": 1,
        "disk_io": None,
        "decode_seconds": 1.0,
        "wall_seconds": 1.0,
        "first_byte_seconds": 1.0,
        "last_byte_seconds": 1.0,
        "cpu_system_seconds": 0.0,
        "cpu_user_seconds": 1.0,
        "average_cpu_cores": 1.0,
        "peak_bytes": 1,
        "peak_method": "test",
        "diagnostics": {"samples": []},
    }
    monkeypatch.setattr(qualification, "measure", lambda *_, **__: dict(measured))
    uploaded = []

    def checkpoint(output: Path) -> None:
        uploaded.append(
            [results.read(path) for path in (output / "runs").glob("*/result.json")]
        )

    monkeypatch.setattr(runner, "_upload", checkpoint)
    configs = {label: {"crc": False} for label in ("baseline", "eligible", "other")}
    bad = {"junk": "accepted-invalid"}
    assert screen._timed(
        tmp_path,
        {path.name: path},
        {path: info},
        plan.load(EXPERIMENT),
        configs,
        {"baseline": bad, "eligible": {}, "other": bad},
        "baseline",
    )
    summary = results.read(tmp_path / "summary.json")
    assert [len(rows) for rows in uploaded] == [3, 6, 9]
    for repeat, checkpoint_rows in enumerate(uploaded, 1):
        assert {row["mode"] for row in checkpoint_rows} == {"standard", "reference"}
        assert max(row["repeat"] for row in checkpoint_rows) == repeat
    rows = summary["medians"] + summary["references"]
    assert {row["decoder"]: row.get("comparison") for row in rows} == {
        "eligible": "inconclusive",
        "baseline": None,
        "other": "inconclusive",
    }


@pytest.mark.parametrize("qualify_only", [False, True])
def test_failed_production_decoding_blocks_all_timing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    qualify_only: bool,
) -> None:
    def qualify(_output, configs, _inputs, _timeout, *, production_workers):
        assert production_workers == plan.defaults("parquet")["parse_workers"]
        results.save(
            _output / "qualification.json",
            {"failed": {"production": {"cut": "accepted-invalid"}}},
        )
        return {label: {} for label in configs}, False

    def timed(*_):
        pytest.fail("G1 ran after production failed G0")

    monkeypatch.setattr(screen.environment, "discover", lambda _: {"cpus": 4})
    monkeypatch.setattr(screen.runner, "checkout_lock", nullcontext)
    monkeypatch.setattr(
        qualification, "inventory", lambda names: {name: {} for name in names}
    )
    monkeypatch.setattr(screen, "inspect_input", lambda *_, **__: {"kind": "manifest"})
    monkeypatch.setattr(qualification, "qualify", qualify)
    uploaded = []
    monkeypatch.setattr(
        runner,
        "_upload",
        lambda path: uploaded.append(results.read(path / "qualification.json")),
    )
    monkeypatch.setattr(screen, "_timed", timed)
    assert not screen.screen_decoders(
        EXPERIMENT,
        [tmp_path / "case.gz"],
        tmp_path / "screen",
        qualify_only=qualify_only,
    )
    assert "production decoding failed" in capsys.readouterr().out
    assert uploaded == [{"failed": {"production": {"cut": "accepted-invalid"}}}]


def test_cache_evidence_and_contaminated_comparison() -> None:
    size = 200 << 20
    io = {"method": "wait4-rusage-blocks", "read_bytes": 2 << 20}
    assert screen._cache(io, size) == "warm"
    assert screen._cache(io | {"read_bytes": (2 << 20) + 1}, size) == "contaminated"
    assert screen._cache(None, size) == "unverified"
    assert screen._cache(io | {"method": "proc-rusage-sampled"}, size) == "unverified"
    dirty = [{"status": "cache-contaminated", "repeat": 1}]
    assert screen._summary("a", "x", dirty, 1)["status"] == "incomplete"
    assert "paired_speedup" not in screen._paired(dirty, dirty, 1)


def test_pairs_are_matched_by_repeat_not_run_order() -> None:
    def rows(times: list[float]) -> list[dict]:
        return [
            {"status": "ok", "repeat": i, "decode_seconds": seconds}
            for i, seconds in enumerate(times, 1)
        ]

    baseline = rows([10, 20, 30])
    fast = screen._paired(rows([5, 10, 15])[::-1], baseline, 3)
    assert fast["paired_speedup"] == 2 and fast["paired_wins"] == 3
    assert fast["comparison"] == "faster"
    assert (
        screen._paired(rows([9.9, 20, 30.1]), baseline, 3)["comparison"]
        == "inconclusive"
    )
    assert (
        screen._paired(rows([5, 18, 45]), baseline, 3)["comparison"] == "inconclusive"
    )
    assert screen._paired(baseline, [], 3)["comparison"] == "inconclusive"
    assert screen._mad([1.0, 2.0, 100.0]) == 1.0
