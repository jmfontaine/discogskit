"""Protect comparisons across CLI revisions and against ambiguous capability detection."""

from __future__ import annotations

import gzip
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import yaml

from benchmarks.harness.comparison import adapters, discogskit, experiment, fixtures


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("profiles", ["standard", "standard"]),
        ("max_runs", True),
        ("timeout_seconds", 0),
        ("max_cluster_mib", 999999),
        ("tools", ["untrusted.py"]),
        ("sql", "SELECT 1"),
    ],
)
def test_execution_selection_cannot_inject_commands_or_disable_limits(
    tmp_path: Path, field: str, value: object
) -> None:
    spec = experiment.load(Path("benchmarks/experiments/comparison-postgresql.yaml"))
    target = spec["execution"] if field in spec["execution"] else spec
    target[field] = value
    path = tmp_path / "spec.yaml"
    path.write_text(yaml.safe_dump(spec))
    with pytest.raises(ValueError):
        experiment.load(path)


def _adapter(rows: str) -> discogskit.Discogskit:
    help_text = (
        "Usage: discogskit load [OPTIONS] PATHS...\n"
        "│ --dsn TEXT      Database DSN │\n"
        f"{rows}\n"
        "│ --help          Show this message and exit. │\n"
    )
    return discogskit.Discogskit(
        executable=Path("/private tool/bin/discogskit"),
        options=discogskit._options(help_text),
        readonly=(),
        tool="discogskit-previous",
    )


@pytest.mark.parametrize("flag", ["--pg-fk", "--fk"])
def test_native_fk_spelling_follows_the_cli_not_its_release_role(flag: str) -> None:
    adapter = _adapter(f"│ \033[1m{flag}\033[0m   --no-{flag[2:]}  Add constraints │")
    dsn = "postgresql://loader@/test?host=%2Ftmp%2Fpg&port=5432"
    plan = adapter.plan("complete", "foreign-keys", dsn)
    (stage,) = plan.stages
    assert stage.command == (
        "/private tool/bin/discogskit",
        "load",
        "--dsn",
        dsn,
        flag,
        "discogs_20000101_artists.xml.gz",
        "discogs_20000101_labels.xml.gz",
        "discogs_20000101_masters.xml.gz",
        "discogs_20000101_releases.xml.gz",
    )
    with pytest.raises(adapters.Unsupported, match="complete"):
        adapter.plan("releases", "foreign-keys", dsn)


def test_optional_profile_cannot_silently_become_a_standard_load() -> None:
    adapter = _adapter("│ --fk-mode      Previously --fk │\n│ --no-pg-unlogged │")
    for profile in ("foreign-keys", "unlogged"):
        with pytest.raises(adapters.Unsupported):
            adapter.plan("complete", profile, "dsn")
    with pytest.raises(ValueError, match="workload"):
        adapter.plan("../artists", "standard", "dsn")
    with pytest.raises(ValueError, match="profile"):
        adapter.plan("artists", "--pg-tune", "dsn")


def test_wrapped_help_does_not_advertise_removed_options() -> None:
    adapter = _adapter(
        "│ --fk        --no-fk       Replaces the previous │\n"
        "│                           --pg-fk option.       │\n"
        "│ --profile                 No longer accepts     │\n"
        "│                           --pg-unlogged here.   │"
    )
    assert "--fk" in adapter.plan("complete", "foreign-keys", "dsn").stages[0].command
    with pytest.raises(adapters.Unsupported):
        adapter.plan("artists", "unlogged", "dsn")


def test_standard_and_unlogged_keep_all_other_native_defaults() -> None:
    adapter = _adapter("│ --pg-unlogged   --no-pg-unlogged │\n│ --fk   --no-fk │")
    for profile, flags in (("standard", ()), ("unlogged", ("--pg-unlogged",))):
        plan = adapter.plan("labels", profile, "dsn")
        (stage,) = plan.stages
        assert stage.command[1:] == (
            "load",
            "--dsn",
            "dsn",
            *flags,
            "discogs_20000101_labels.xml.gz",
        )


def test_bad_help_is_an_adapter_failure_not_missing_support() -> None:
    with pytest.raises(adapters.AdapterError, match="Unrecognized"):
        discogskit._options("Unknown command load. Try --help")
    with pytest.raises(adapters.AdapterError, match="Ambiguous"):
        _adapter("│ --fk  │\n│ --pg-fk  │")


def test_complete_fixture_has_no_dangling_relationships() -> None:
    documents = {
        dump.entity: ET.fromstring(gzip.decompress(dump.payload))
        for dump in fixtures.inputs("complete")
    }
    artists = {artist.findtext("id") for artist in documents["artists"]}
    labels = {label.findtext("id") for label in documents["labels"]}
    (master,) = documents["masters"]
    (release,) = documents["releases"]
    assert master.findtext("main_release") == release.get("id") == "41"
    assert release.findtext("master_id") == master.get("id") == "31"
    assert documents["artists"].find(".//aliases/name[@id='12']") is not None
    assert documents["labels"].find(".//sublabels/label[@id='22']") is not None
    assert documents["labels"].find(".//parentLabel[@id='21']") is not None
    assert (
        {node.text for node in release.findall(".//artist/id")}
        == artists
        == {"11", "12"}
    )
    assert master.findtext("artists/artist/id") in artists
    assert labels == {"21", "22"}
    assert [node.get("id") for node in release.findall("labels/label")] == ["22"]
    assert release.findtext("tracklist/track/title") == "Flow"
