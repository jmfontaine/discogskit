"""Exercise the AWS release campaign with a synthetic dataset and the in-memory AWS transport."""

import json
from pathlib import Path

import pytest
import yaml

from benchmarks.aws import campaign
from tests.test_benchmark_campaign import (
    ACCOUNT,
    FakeAws,
    git,  # noqa: F401 (autouse fixture: clean checkout, deterministic archive)
    launch,
    prepare,
    priced_report,
    write_dataset,
)


def _plan(directory: Path, *, server: bool = True) -> campaign.Plan:
    return campaign.build_plan(
        "c1",
        account_id=ACCOUNT,
        dataset_dirs={"subset": directory},
        phase=None,
        server=server,
    )


def test_recompressed_subset_is_not_the_reviewed_input(tmp_path: Path) -> None:
    directory = write_dataset(tmp_path / "subset", ["releases"], 1_000_000)
    with pytest.raises(ValueError, match="pinned dataset"):
        _plan(directory)


@pytest.fixture
def plan(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> campaign.Plan:
    # Use the real campaign and input checks. Only the digest differs from the published-size workload.
    directory = write_dataset(tmp_path / "subset", ["releases"], 1_000_000)
    original = campaign.ROOT / "benchmarks/experiments"
    target = tmp_path / "benchmarks/experiments"
    target.mkdir(parents=True)
    spec = yaml.safe_load((original / "release-regression.yaml").read_text())
    spec["dataset_sha256"] = campaign.load_dataset(directory).id
    (target / "release-regression.yaml").write_text(yaml.safe_dump(spec))
    (target / "regression-tools.yaml").write_bytes(
        (original / "regression-tools.yaml").read_bytes()
    )
    monkeypatch.setattr(campaign, "ROOT", tmp_path)
    return _plan(directory)


def _price(root: Path, plan: campaign.Plan, total: float) -> Path:
    path = priced_report(root, covered=plan)
    report = json.loads(path.read_text())
    for line in report["lines"]:
        line["costs"]["high"] = total / len(report["lines"])
    path.write_text(json.dumps(report))
    return path


def test_one_approved_attempt_including_setup_and_termination_guard(
    tmp_path: Path, plan: campaign.Plan
) -> None:
    same = _plan(tmp_path / "subset", server=False)
    assert same.digest == plan.digest
    assert plan.ceilings == {"instance_hours": 5.5, "instances": 1, "volume_gib": 128}
    [assignment] = plan.report()["assignments"]
    assert assignment["runs"] - assignment["qualification_runs"] == 12
    assert assignment["qualification_runs"] == 15
    assert assignment["harness_max_seconds"] == 10800
    assert len({source["commit"] for source in assignment["sources"].values()}) == 4
    fake = FakeAws()
    prepare(fake, plan)
    quote = _price(tmp_path, plan, 1.31)
    # launch() writes its own default priced.json, so preserve this quote separately.
    approved = quote.rename(tmp_path / "approved.json")
    [worker] = launch(fake, plan, tmp_path, pricing_report=approved)["launched"]
    assert not launch(fake, same, tmp_path, pricing_report=approved)["launched"]
    stack = fake.stacks[campaign.stack_name(plan.campaign_id, worker)]
    parameters = {p["ParameterKey"]: p["ParameterValue"] for p in stack["Parameters"]}
    assert parameters["Experiments"] == "release-regression"
    assert parameters["InstanceType"] == "m8i.xlarge"
    assert parameters["RemoteDbHost"] == parameters["RemoteDbSecretArn"] == ""
    assert parameters["DatasetPrefix"] == plan.datasets["subset"].prefix
    assert parameters["AdditionalDatasetPrefix"] == ""
    assert parameters["MaxRuntimeMinutes"] == "240"
    assert campaign.stack_name(plan.campaign_id, "db") not in fake.created()


def test_over_budget_or_retry_is_refused_offline(
    tmp_path: Path, plan: campaign.Plan
) -> None:
    fake = FakeAws()
    high = _price(tmp_path, plan, 1.32).rename(tmp_path / "over.json")
    with pytest.raises(campaign.CampaignError, match="high budget"):
        launch(fake, plan, tmp_path, pricing_report=high)
    with pytest.raises(campaign.CampaignError, match="one attempt"):
        launch(fake, plan, tmp_path, retry=[plan.assignments[0].id])
    assert not fake.calls
