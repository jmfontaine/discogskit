"""Behavior of the local research harness. No account, database server or real dump required."""

import copy
import gzip
import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from benchmarks.harness import dataset, plan, results, runner
from tests.conftest import write_dump


@pytest.fixture()
def study(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, Path]:
    for key in ("CGROUP", "UPLOAD", "DSN", "DEDICATED", "REMOTE_DSN"):
        monkeypatch.delenv(f"DISCOGSKIT_BENCH_{key}", raising=False)
    monkeypatch.setenv("DISCOGSKIT_BENCH_COMMIT", "a" * 40)
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://ignore:never-log-this-password@invalid.invalid/production",
    )
    source = tmp_path / "inputs"
    source.mkdir()
    write_dump(
        source / "discogs_20260301_artists.xml.gz",
        "artists",
        "<artist><id>1</id><name>One</name></artist>",
    )
    dataset.index(source)
    spec = tmp_path / "study.yaml"
    spec.write_text("""name: example
repeats: 1
dataset: {entity: artists, records: 1}
execution: {max_runs: 5, max_seconds: 60, timeout_seconds: 20, cache: natural, deep: true}
experiments:
  - name: defaults
    targets: [parquet, jsonl, sqlite]
  - name: reuse
    targets: [parquet]
    reuse_xml: true
  - name: diagnostic
    targets: [parquet]
    mode: diagnostic
    settings: {parse_workers: 1, decompress_workers: 1}
""")
    return spec, source, tmp_path / "results"


def test_study_keeps_inputs_and_resumes_only_compatible_results(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec, source, output = study
    assert runner.run(output, experiment=spec, source=source)
    assert sorted(p.name for p in source.iterdir()) == [
        "discogs_20260301_artists.xml.gz",
        "subset.json",
    ]
    assert not list(output.rglob("study-*"))
    files = sorted(output.glob("runs/*/result.json"))
    observed = [results.read(p) for p in files]
    assert len(observed) == 5
    assert all(
        o["tables"]["artists"]["rows"] == 1 and o["tables"]["artists"]["fingerprint"]
        for o in observed
    )
    [profile] = [o for o in observed if "timings" in o]
    assert len(profile["timings"]["chunks"]) == 1
    assert profile["diagnostics"]["samples"]
    assert profile["reference_id"] != profile["id"]
    assert all(
        "never-log-this-password" not in p.read_text()
        for p in output.rglob("*")
        if p.is_file()
    )
    identity = dataset.dataset_id(dataset.read_manifest(source, verify=False))
    assert {o["dataset_id"] for o in observed} == {identity}
    assert results.read(output / "campaign.json")["dataset_id"] == identity
    assert results.read(output / "summary.json")["dataset_id"] == identity
    assert f"Dataset `{identity}`" in results.report(output)
    previous = [p.stat().st_mtime_ns for p in files]
    assert runner.run(output)
    assert [p.stat().st_mtime_ns for p in files] == previous
    monkeypatch.setenv("DISCOGSKIT_BENCH_COMMIT", "b" * 40)
    with pytest.raises(ValueError, match="campaign changed"):
        runner.run(output)
    monkeypatch.setenv("DISCOGSKIT_BENCH_COMMIT", "a" * 40)
    results.save(files[0], {**observed[0], "dataset_id": "0" * 64})
    for action in (runner.run, results.summarize):
        with pytest.raises(ValueError, match="another dataset"):
            action(output)
    results.save(files[0], observed[0])
    for replacement, message in (
        (observed[1], "wrong run ID"),
        ({**observed[1], "id": observed[0]["id"]}, "another configuration"),
    ):
        results.save(files[0], replacement)
        for action in (runner.run, results.report):
            with pytest.raises(ValueError, match=message):
                action(output)
    results.save(files[0], observed[0])
    saved = results.read(output / "dataset.json")
    altered = copy.deepcopy(saved)
    altered["files"][0]["records"] += 1
    results.save(output / "dataset.json", altered)
    for action in (runner.run, results.report):
        with pytest.raises(ValueError, match="dataset"):
            action(output)
    results.save(output / "dataset.json", saved)
    (source / "subset.json").unlink()
    write_dump(
        source / "discogs_20260301_artists.xml.gz",
        "artists",
        "<artist><id>2</id><name>Two</name></artist>",
    )
    dataset.index(source)
    with pytest.raises(ValueError, match="dataset changed"):
        runner.run(output)


def test_identical_studies_cannot_exchange_results_or_machine_details(
    study: tuple[Path, Path, Path],
) -> None:
    spec, source, root = study
    spec.write_text("""name: repeat
dataset: {entity: artists}
repeats: 1
experiments: [{name: defaults, targets: [jsonl]}]
""")
    first, second = root / "first", root / "second"
    for output in (first, second):
        assert runner.run(output, experiment=spec, source=source)
    result_path = Path("runs/000001/result.json")
    original = results.read(first / result_path)
    other = results.read(second / result_path)
    for replacement, message in (
        (other, "another study"),
        ({**other, "study_id": original["study_id"]}, "another configuration"),
    ):
        results.save(first / result_path, replacement)
        for action in (runner.run, results.report):
            with pytest.raises(ValueError, match=message):
                action(first)
    results.save(first / result_path, original)

    path = first / "environment.json"
    machine = results.read(path)
    for replacement in (
        results.read(second / "environment.json"),
        {**machine, "cpu_model": "different processor"},
    ):
        results.save(path, replacement)
        for action in (runner.run, results.report):
            with pytest.raises(ValueError, match="environment"):
                action(first)
    results.save(path, {**machine, "available_bytes": 0, "disk_free_bytes": 0})
    assert runner.run(first)
    assert results.report(root).count(" cache · dataset=") == 1


def test_comparison_separates_source_changes_but_not_install_paths(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec, source, root = study
    spec.write_text("""name: compare
dataset: {entity: artists}
repeats: 1
experiments: [{name: defaults, targets: [jsonl]}]
""")
    checkout = root.parent / "checkout"
    checkout.mkdir()
    lock = checkout / "uv.lock"
    lock.write_text("version = 1")
    code = checkout / "benchmarks"
    code.mkdir()
    module = code / "study.py"
    module.write_text("version = 1")
    entry = checkout / "discogskit"
    revision = runner._revision

    def installation() -> dict[str, str]:
        with monkeypatch.context() as local:
            local.setattr(runner, "ROOT", checkout)
            local.setattr(
                runner, "sys", SimpleNamespace(executable=str(checkout / "python"))
            )
            return revision()

    monkeypatch.setattr(runner, "_revision", installation)
    entry.write_text("#!/first/python")
    assert runner.run(root / "first", experiment=spec, source=source)
    entry.write_text("#!/second/python")
    with pytest.raises(ValueError, match="campaign changed"):
        runner.run(root / "first")
    assert runner.run(root / "second", experiment=spec, source=source)
    assert results.report(root).count(" cache · dataset=") == 1
    module.write_text("version = 2")
    assert runner.run(root / "modified", experiment=spec, source=source)
    assert results.report(root).count(" cache · dataset=") == 2
    lock.write_text("version = 2")
    assert runner.run(root / "dependencies", experiment=spec, source=source)
    assert results.report(root).count(" cache · dataset=") == 3


def test_resume_charges_verification_uploads_and_interrupted_work_but_not_idle_time(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec, source, output = study
    now = 100.0
    monkeypatch.setattr(
        runner, "time", SimpleNamespace(monotonic=lambda: now, time=lambda: now)
    )

    def interrupt(*args: object) -> None:
        nonlocal now
        now += 15
        raise KeyboardInterrupt

    with monkeypatch.context() as first:
        first.setattr(dataset, "verify_files", interrupt)
        with pytest.raises(KeyboardInterrupt):
            runner.run(output, experiment=spec, source=source)
    now += 3600
    with monkeypatch.context() as second:
        second.setattr(runner, "_upload", interrupt)
        with pytest.raises(KeyboardInterrupt):
            runner.run(output)
    now += 3600
    monkeypatch.setattr(runner, "_one", interrupt)
    for _ in range(2):
        with pytest.raises(KeyboardInterrupt):
            runner.run(output)
    with pytest.raises(TimeoutError, match="deadline"):
        runner.run(output)


def test_abrupt_exit_cannot_reset_the_budget(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec, source, output = study

    def interrupt(*args: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(dataset, "verify_files", interrupt)
    with pytest.raises(KeyboardInterrupt):
        runner.run(output, experiment=spec, source=source)
    # A previous session was killed before it could record a stop time.
    results.save(output / "budget.json", {"elapsed_seconds": 45, "active_since": 100})
    monkeypatch.setattr(
        runner, "time", SimpleNamespace(monotonic=lambda: 0, time=lambda: 120)
    )
    with pytest.raises(TimeoutError, match="deadline"):
        runner.run(output)


def test_invalid_dataset_leaves_output_available_for_a_corrected_start(
    study: tuple[Path, Path, Path],
) -> None:
    spec, source, output = study
    with pytest.raises(FileNotFoundError, match="subset.json"):
        runner.run(output, experiment=spec, source=source / "typo")
    assert not output.exists()
    spec.write_text("""name: counts
dataset: {entity: artists, records: 2}
repeats: 1
experiments: [{name: defaults, targets: [jsonl]}]
""")
    with pytest.raises(ValueError, match="2 records"):
        runner.run(output, experiment=spec, source=source)
    assert not output.exists()
    spec.write_text(spec.read_text().replace("records: 2", "records: 1"))
    assert runner.run(output, experiment=spec, source=source)


@pytest.mark.parametrize("corrupt", [False, True])
def test_unreadable_sqlite_output_invalidates_the_run_not_the_study(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, corrupt: bool
) -> None:
    spec, source, output = study
    spec.write_text("""name: unreadable
dataset: {entity: artists}
repeats: 1
experiments: [{name: defaults, targets: [sqlite]}]
""")

    def measure(
        command: list[str], env: dict[str, str], work: Path, *args: object
    ) -> dict[str, Any]:
        if corrupt:
            (work / "output.db").write_bytes(b"not a SQLite database")
        return {"status": "ok", "wall_seconds": 1.0}

    monkeypatch.setattr(runner.metrics, "measure", measure)
    assert not runner.run(output, experiment=spec, source=source)
    result = results.read(output / "runs/000001/result.json")
    assert result["status"] == "invalid"
    assert result["error"]
    summary = results.read(output / "summary.json")
    assert summary["configurations"][0]["outcomes"] == {"invalid": 1}
    assert not summary["ranking"]


def test_failed_database_probe_does_not_strand_the_output_directory(
    study: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec, source, output = study
    spec.write_text("""name: connection
dataset: {entity: artists}
repeats: 1
experiments: [{name: defaults, targets: [postgresql]}]
""")
    monkeypatch.setenv(
        "DISCOGSKIT_BENCH_DSN",
        "postgresql://offline@invalid.invalid/discogskit_benchmark",
    )

    def unavailable(dsn: str) -> dict[str, Any]:
        raise ValueError("Can't connect to the benchmark database")

    monkeypatch.setattr(runner.validation, "postgres_environment", unavailable)
    with pytest.raises(ValueError, match="Can't connect"):
        runner.run(output, experiment=spec, source=source)
    assert not output.exists()


def test_inherited_database_is_never_a_benchmark_target(
    study: tuple[Path, Path, Path],
) -> None:
    spec, source, output = study
    spec.write_text(spec.read_text().replace("sqlite", "postgresql"))
    with pytest.raises(ValueError, match="DISCOGSKIT_BENCH_DSN"):
        runner.run(output, experiment=spec, source=source)
    assert not output.exists()


def test_manifest_rejects_mismatched_data_and_path_escape(
    study: tuple[Path, Path, Path],
) -> None:
    _, source, _ = study
    path = source / "subset.json"
    manifest = results.read(path)
    entry = manifest["files"][0]
    entry["xml_sha256"] = "0" * 64
    results.save(path, manifest)
    with pytest.raises(ValueError, match="checksum"):
        dataset.read_manifest(source, verify=True)
    entry["file"] = "../" + entry["file"]
    results.save(path, manifest)
    with pytest.raises(ValueError, match="Expected discogs"):
        dataset.read_manifest(source, verify=False)


def _file(entity: str, **changes: Any) -> dict[str, Any]:
    return {
        "entity": entity,
        "file": f"discogs_20260301_{entity}.xml.gz",
        "gz_bytes": 10,
        "gz_sha256": "a" * 64,
        "kind": "subset",
        "records": 5,
        "xml_bytes": 20,
        "xml_sha256": "b" * 64,
        **changes,
    }


def _manifest() -> dict[str, Any]:
    url = "https://data.discogs.com/?download=x"
    return {
        "dump_date": "20260301",
        "files": [_file("releases", source_url=url), _file("artists")],
        "records": 5,
    }


def test_dataset_identity_ignores_layout_and_null_provenance() -> None:
    manifest = _manifest()
    data = dataset.canonical_bytes(manifest)
    reordered = copy.deepcopy(manifest)
    reordered["files"].reverse()
    reordered["files"][0]["source_bytes"] = None
    pretty = json.dumps(reordered, indent=4).encode()
    assert dataset.canonical_bytes(dataset.parse_manifest(pretty)) == data
    assert dataset.dataset_id(reordered) == hashlib.sha256(data).hexdigest()
    parsed = dataset.parse_manifest(data)
    assert [f["entity"] for f in parsed["files"]] == ["artists", "releases"]
    assert parsed["files"][1]["source_url"].startswith("https://")
    changed = copy.deepcopy(manifest)
    changed["files"][0]["source_url"] += "y"
    assert dataset.dataset_id(changed) != dataset.dataset_id(manifest)


@pytest.mark.parametrize(
    ("break_it", "error"),
    [
        (lambda m: m.update(note="x"), "Expected a manifest"),
        (lambda m: m.update(files=[]), "at least one file"),
        (lambda m: m.update(dump_date="20260302"), "does not match"),
        (lambda m: m["files"].append(_file("artists")), "one file per entity"),
        (lambda m: m["files"][0].update(kind="full"), "one kind"),
        (lambda m: m["files"][0].update(records=4), "in every subset"),
        (lambda m: m.pop("records"), "Invalid records"),
        (lambda m: [f.update(kind="full") for f in m["files"]], "Only subsets"),
        (lambda m: m["files"][0].pop("gz_sha256"), "Expected a file"),
        (lambda m: m["files"][0].update(path="/tmp/x"), "Expected a file"),
        (lambda m: m["files"][0].update(gz_bytes=True), "Invalid gz_bytes"),
        (lambda m: m["files"][0].update(xml_sha256="B" * 64), "Invalid xml_sha256"),
        (lambda m: m["files"][0].update(source_url="file:///x"), "Invalid source_url"),
        (
            lambda m: m["files"][0].update(file="x/discogs_20260301_releases.xml.gz"),
            "Expected discogs",
        ),
    ],
)
def test_malformed_manifest_is_rejected(
    break_it: Callable[[dict[str, Any]], object], error: str
) -> None:
    manifest = _manifest()
    break_it(manifest)
    with pytest.raises(ValueError, match=error):
        dataset.parse_manifest(json.dumps(manifest).encode())


def test_manifest_with_a_repeated_key_is_rejected() -> None:
    data = dataset.canonical_bytes(_manifest())
    with pytest.raises(ValueError, match="Duplicate key"):
        dataset.parse_manifest(data.replace(b"{", b'{"records":5,', 1))


def test_verification_detects_every_kind_of_change(
    study: tuple[Path, Path, Path], tmp_path: Path
) -> None:
    _, source, _ = study
    path = source / "discogs_20260301_artists.xml.gz"
    original = path.read_bytes()
    manifest = dataset.read_manifest(source, verify=False)
    assert dataset.read_manifest(source, verify=True) == manifest

    def check(error: str) -> None:
        with pytest.raises(ValueError, match=error):
            dataset.read_manifest(source, verify=True)
        # A cached manifest stays readable without its dumps.
        assert dataset.read_manifest(source, verify=False)["dump_date"] == "20260301"

    # Same size and XML: only the gzip header's timestamp differs.
    path.write_bytes(original[:4] + bytes([original[4] ^ 1]) + original[5:])
    check(r"\(gz_sha256\)")
    path.write_bytes(original[:-8] + bytes(8))
    check("Invalid dump")
    path.write_bytes(original[:-1])
    check("recorded size")
    moved = tmp_path / "moved.xml.gz"
    moved.write_bytes(original)
    path.unlink()
    path.symlink_to(moved)
    check("Not a regular dump")
    path.unlink()
    path.write_bytes(original)
    manifest["files"][0]["records"] = 2
    (source / "subset.json").write_bytes(dataset.canonical_bytes(manifest))
    check(r"\(records\)")


@pytest.mark.parametrize(
    ("content", "error"),
    [
        (b"<artists><artist></artists>", "Invalid dump"),
        (b"<artists><label/></artists>", "Unexpected element 'label'"),
        (b"<artists></artists>", "No records"),
    ],
)
def test_index_rejects_unusable_dumps(
    tmp_path: Path, content: bytes, error: str
) -> None:
    (tmp_path / "discogs_20260301_artists.xml.gz").write_bytes(gzip.compress(content))
    with pytest.raises(ValueError, match=error):
        dataset.index(tmp_path)
    assert not (tmp_path / "subset.json").exists()


@pytest.mark.parametrize(
    ("host", "available", "runs"), [(4, 4, 36), (8, 8, 36), (32, 4, 42)]
)
def test_pilot_covers_host_default_and_available_cpu_sweep(
    host: int, available: int, runs: int
) -> None:
    spec = plan.load(runner.ROOT / "benchmarks/experiments/pilot.yaml")
    scheduled = plan.build(spec, available, host_cpus=host)["runs"]
    assert len(scheduled) == runs
    for target in ("parquet", "postgresql"):
        workers = {
            case["settings"]["parse_workers"]
            for case in scheduled
            if case["target"] == target
        }
        assert workers == {host // 2, available // 4, available // 2, available}


def test_sweep_resolves_affinity_but_preserves_host_defaults() -> None:
    spec: dict[str, Any] = {
        "name": "workers",
        "dataset": {"entity": "releases"},
        "repeats": 2,
        "experiments": [
            {"name": "baseline", "targets": ["jsonl"]},
            {
                "name": "limits",
                "matrix": {"parse_workers": ["50%", 2, "100%"], "chunk_mb": [32, 64]},
                "targets": ["jsonl"],
            },
        ],
    }
    schedule = plan.build(spec, 4, host_cpus=32)
    runs = schedule["runs"]
    assert runs[0]["settings"]["parse_workers"] == 16
    for repeat in [1, 2]:
        block = [
            r["settings"] for r in runs if r["repeat"] == repeat and not r["baseline"]
        ]
        assert sorted((s["parse_workers"], s["chunk_mb"]) for s in block) == [
            (2, 32),
            (2, 64),
            (4, 32),
            (4, 64),
        ]
    with pytest.raises(ValueError, match="max_runs"):
        plan.build({**spec, "execution": {"max_runs": 9}}, 4, host_cpus=32)


def test_ambiguous_yaml_settings_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text("execution: {max_runs: 100, max_runs: 10000}")
    with pytest.raises(ValueError, match="unique"):
        plan.load(path)
    path.write_text(
        "name: ambiguous\ndataset: {entity: labels}\nexperiments: [{name: baseline, targets: [sqlite], settings: {parse_workers: on}}]"
    )
    with pytest.raises(ValueError, match="parse_workers"):
        plan.build(plan.load(path), 8)


def test_ranking_excludes_failures_and_instrumentation_and_compares_like_peaks() -> (
    None
):
    def case(workers: int, seconds: float, peak: int, **changes: Any) -> dict[str, Any]:
        return {
            "settings": {"parse_workers": workers},
            "baseline": workers == 1,
            "mode": "standard",
            "complete": True,
            "limits": {},
            "remote": False,
            "reuse_xml": False,
            "seconds": seconds,
            "peak_bytes": peak,
            "peak_method": "pss",
            "target": "parquet",
            **changes,
        }

    observations = [
        case(1, 12, 1),
        case(2, 10, 3),
        case(3, 9, 5),
        case(4, 7, 2, complete=False),
        case(5, 6, 2, mode="diagnostic"),
    ]
    [row] = results._ranking(observations)
    assert row["fastest"] == {"parse_workers": 3}
    assert row["defaults_fraction"] == 0.75
    assert row["lowest_memory_within_90pct"] == {"parse_workers": 2}
    observations[1]["peak_method"] = "rss"
    assert results._ranking(observations)[0]["lowest_memory_within_90pct"] is None
