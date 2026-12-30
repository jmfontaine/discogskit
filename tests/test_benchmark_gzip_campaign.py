"""The gzip decoder screen's AWS campaign, offline against a stand-in for the AWS CLI."""

import json
from collections.abc import Sequence
from pathlib import Path

import pytest

from benchmarks.aws import campaign, policies
from benchmarks.harness import dataset
from tests.test_benchmark_campaign import (
    ACCOUNT,
    FakeAws,
    git,  # noqa: F401  (autouse fixture: a clean checkout)
    launch,
    pilot_plan,
    prepare,
    write_dataset,
)

SHAPES = {"subset": ("releases", 1_000_000), "full": ("artists", 10)}


def gzip_plan(dirs: dict[str, Path]) -> campaign.Plan:
    return campaign.build_plan(
        "gzip", account_id=ACCOUNT, dataset_dirs=dirs, phase=None, server=True
    )


def shaped(tmp_path: Path, kind: str) -> Path:
    entity, records = SHAPES[kind]
    return write_dataset(tmp_path / kind, [entity], records, kind=kind)


def test_both_datasets_run_on_both_architectures_one_host_at_a_time(
    tmp_path: Path,
) -> None:
    plan = gzip_plan({kind: shaped(tmp_path, kind) for kind in SHAPES})
    assert all(row["runs"] == 114 for row in plan.bounds.values())
    assert plan.ceilings == {"instance_hours": 7, "instances": 2, "volume_gib": 256}
    fake = FakeAws()
    prepare(fake, plan)

    started = launch(fake, plan, tmp_path)

    [first] = started["launched"]
    [second] = started["skipped"]
    assert {a.instance_type for a in plan.assignments} == {
        "m8i.2xlarge",
        "m8g.2xlarge",
    }
    fake.objects[f"results/{plan.campaign_id}/{first}/status.json"] = (
        b'{"status": "succeeded"}',
        None,
    )
    assert launch(fake, plan, tmp_path)["launched"] == [second]
    for worker_name in (first, second):
        worker = fake.stacks[campaign.stack_name(plan.campaign_id, worker_name)]
        params = {p["ParameterKey"]: p["ParameterValue"] for p in worker["Parameters"]}
        assert params["Experiments"] == "gzip-decode"
        assert params["DatasetPrefix"] == plan.datasets["subset"].prefix
        assert params["AdditionalDatasetPrefix"] == plan.datasets["full"].prefix
        assert params["RemoteDbHost"] == ""
    assert campaign.stack_name(plan.campaign_id, "db") not in fake.created()


@pytest.mark.parametrize("gzip", [False, True])
def test_worker_read_access_stops_at_selected_dataset_prefixes(
    tmp_path: Path, gzip: bool
) -> None:
    plan = (
        gzip_plan({kind: shaped(tmp_path, kind) for kind in SHAPES})
        if gzip
        else pilot_plan(tmp_path)
    )
    fake = FakeAws()
    campaign.validate_policies(campaign.Aws("sandbox", ACCOUNT, fake), plan)
    reads = []
    for args in fake.calls:
        if args[:2] != ("accessanalyzer", "validate-policy"):
            continue
        document = json.loads(args[args.index("--policy-document") + 1])
        for statement in document["Statement"]:
            if statement["Action"] == "s3:GetObject" and isinstance(
                statement["Resource"], list
            ):
                reads.append(set(statement["Resource"]))
    bucket = f"arn:aws:s3:::{plan.bucket}/"
    expected = {bucket + f"inputs/{plan.campaign_id}/*"}
    expected.update(bucket + item.prefix + "*" for item in plan.datasets.values())
    assert reads and all(resources == expected for resources in reads)


@pytest.mark.parametrize(
    "condition",
    [
        "",
        'UsesAdditionalDataset: !Equals [!Ref AdditionalDatasetPrefix, ""]',
        'UsesAdditionalDataset: !Not [!Equals [!Ref DatasetPrefix, ""]]',
        'UsesAdditionalDataset: !Not [!Equals [!Ref AdditionalDatasetPrefix, "other"]]',
    ],
)
def test_worker_condition_drift_stops_before_aws(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, condition: str
) -> None:
    plan = pilot_plan(tmp_path)
    templates = tmp_path / "templates"
    templates.mkdir()
    (templates / "worker.yaml").write_text(
        f"Conditions:\n  {condition}\nResources: {{}}\n"
    )
    monkeypatch.setattr(policies, "_TEMPLATES", templates)
    fake = FakeAws()
    with pytest.raises(ValueError, match="UsesAdditionalDataset"):
        campaign.validate_policies(campaign.Aws("sandbox", ACCOUNT, fake), plan)
    assert not fake.calls


@pytest.mark.parametrize("kind", SHAPES)
def test_missing_dataset_blocks_both_hosts(tmp_path: Path, kind: str) -> None:
    plan = gzip_plan({key: shaped(tmp_path, key) for key in SHAPES})
    fake = FakeAws()
    prepare(fake, plan)
    del fake.objects[plan.datasets[kind].prefix + "subset.json"]
    with pytest.raises(ValueError, match="missing"):
        launch(fake, plan, tmp_path)
    assert fake.created() == [campaign.FOUNDATION_STACK]


@pytest.mark.parametrize("kind", SHAPES)
def test_each_manifest_is_required_once(tmp_path: Path, kind: str) -> None:
    with pytest.raises(campaign.CampaignError, match="exactly"):
        gzip_plan({kind: shaped(tmp_path, kind)})
    with pytest.raises(campaign.CampaignError, match="once"):
        campaign._plan(
            "gzip", ACCOUNT, [f"subset={tmp_path / 'subset'}"] * 2, None, True
        )


@pytest.mark.parametrize(
    ("kind", "entities", "records", "date"),
    [
        ("subset", ["artists"], 1_000_000, "20261201"),
        ("subset", ["releases"], 100_000, "20261201"),
        ("subset", ["releases"], 1_000_000, "20261101"),
        ("subset", ["releases"], 1_000_000, "20251201"),
        ("subset", ["artists", "releases"], 1_000_000, "20261201"),
        ("full", ["releases"], 10, "20261201"),
        ("full", ["artists", "labels"], 10, "20261201"),
        ("full", ["artists"], 10, "20261101"),
        ("full", ["artists"], 10, "20261202"),
    ],
)
def test_other_datasets_are_refused(
    tmp_path: Path, kind: str, entities: Sequence[str], records: int, date: str
) -> None:
    directory = write_dataset(
        tmp_path / "data", entities, records, date=date, kind=kind
    )
    other = "subset" if kind == "full" else "full"
    with pytest.raises(campaign.CampaignError, match="20261201"):
        gzip_plan({kind: directory, other: shaped(tmp_path, other)})


@pytest.mark.parametrize("size", ["gz_bytes", "xml_bytes"])
def test_a_dump_over_the_screen_limits_is_refused_before_launch(
    tmp_path: Path, size: str
) -> None:
    directory = shaped(tmp_path, "full")
    manifest = dataset.read_manifest(directory, verify=False)
    manifest["files"][0][size] = 1 << 40
    (directory / "subset.json").write_bytes(dataset.canonical_bytes(manifest))
    with pytest.raises(campaign.CampaignError, match="exceeds"):
        gzip_plan({"full": directory, "subset": shaped(tmp_path, "subset")})
