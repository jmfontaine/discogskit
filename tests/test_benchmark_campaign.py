"""Tests for benchmarks/aws/campaign.py, offline against a stand-in for the AWS CLI."""

import base64
import gzip
import hashlib
import io
import json
import subprocess
import tarfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from benchmarks.aws import campaign, store
from benchmarks.harness import dataset
from tests.conftest import write_dump

ACCOUNT = "123456789012"
COMMIT = "a" * 40


def write_dataset(
    directory: Path,
    entities: Sequence[str],
    records: int,
    date: str = "20261201",
    *,
    kind: str = "subset",
) -> Path:
    directory.mkdir()
    files = []
    for entity in entities:
        name = f"discogs_{date}_{entity}.xml.gz"
        (directory / name).write_bytes(entity.encode())
        files.append(
            {
                "entity": entity,
                "file": name,
                "gz_bytes": len(entity),
                "gz_sha256": hashlib.sha256(entity.encode()).hexdigest(),
                "kind": kind,
                "records": records,
                "xml_bytes": 100,
                "xml_sha256": "0" * 64,
            }
        )
    manifest: dict[str, Any] = {"dump_date": date, "files": files}
    if kind == "subset":
        manifest["records"] = records
    dataset.write_manifest(directory, manifest)
    return directory


@pytest.fixture(autouse=True)
def git(monkeypatch: pytest.MonkeyPatch) -> None:
    """A clean checkout at COMMIT."""

    def run(*args: str) -> str:
        if args[0] == "archive":
            output = Path(args[2].removeprefix("--output="))
            contents = io.BytesIO()
            with tarfile.open(fileobj=contents, mode="w") as archive:
                archive.addfile(tarfile.TarInfo("README.md"))
            output.write_bytes(gzip.compress(contents.getvalue(), mtime=0))
        return COMMIT if args[0] == "rev-parse" else ""

    monkeypatch.setattr(campaign, "_git", run)


def pilot_plan(tmp_path: Path, records: int = 1_000_000) -> campaign.Plan:
    return campaign.build_plan(
        "pilot",
        account_id=ACCOUNT,
        dataset_dirs={
            "subset": write_dataset(tmp_path / "subset", ["releases"], records)
        },
        phase=None,
        server=True,
    )


def full_plan(tmp_path: Path, phase: str) -> campaign.Plan:
    entities = ["artists", "labels", "masters", "releases"]
    return campaign.build_plan(
        "full",
        account_id=ACCOUNT,
        dataset_dirs={
            "full": write_dataset(
                tmp_path / "full", entities, 10, date="20261101", kind="full"
            ),
            "subset": write_dataset(tmp_path / "subset", ["releases"], 10),
        },
        phase=phase,
        server=True,
    )


def priced_report(
    tmp_path: Path, region: str = "us-east-2", *, covered: campaign.Plan | None = None
) -> Path:
    report = tmp_path / "priced.json"
    line = {
        "amounts": {"high": 1000},
        "costs": {"high": 12.5},
        "usageType": "USE2-BoxUsage:m8i.xlarge",
    }
    report.write_text(
        json.dumps(
            {
                "lines": [line]
                if covered is None
                else [dict(line, usageType=usage) for usage in covered.usage],
                "notIncluded": [],
                "rateType": "BEFORE_DISCOUNTS",
                "region": region,
            }
        )
    )
    return report


class FakeAws:
    """Stacks and objects in memory, behind the subset of the AWS CLI the campaign calls."""

    def __init__(self) -> None:
        self.account = ACCOUNT
        self.calls: list[tuple[str, ...]] = []
        self.findings: list[dict[str, str]] = []
        self.instances: list[dict[str, Any]] = []
        self.objects: dict[str, tuple[bytes, str | None]] = {}
        self.modified: dict[str, str] = {}
        self.permission_set = "DiscogskitBenchmark"
        self.stacks: dict[str, dict[str, Any]] = {}
        self.uploads: list[dict[str, str]] = []

    def __call__(self, command: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = tuple(
            command[5:-2]
        )  # without `aws --profile P --region R … --output json`
        self.calls.append(args)
        try:
            output = self._answer(args)
        except LookupError as exc:
            return subprocess.CompletedProcess(command, 254, "", str(exc))
        return subprocess.CompletedProcess(command, 0, output, "")

    def created(self) -> list[str]:
        return [
            self._option(a, "--stack-name") for a in self.calls if "create-stack" in a
        ]

    def deleted(self) -> list[str]:
        return [
            self._option(a, "--stack-name") for a in self.calls if "delete-stack" in a
        ]

    @staticmethod
    def _option(args: tuple[str, ...], name: str) -> str:
        return args[args.index(name) + 1]

    def _answer(self, args: tuple[str, ...]) -> str:
        service, operation = args[:2]
        if operation == "get-caller-identity":
            return json.dumps(
                {
                    "Account": self.account,
                    "Arn": f"arn:aws:sts::{self.account}:assumed-role/AWSReservedSSO_{self.permission_set}_0123456789abcdef/operator",
                }
            )
        if operation == "describe-images":
            arm = self._option(args, "--image-ids") == "ami-068ce966b6b27ec3a"
            image = {
                "Architecture": "arm64" if arm else "x86_64",
                "Name": "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-server",
                "OwnerId": campaign.UBUNTU_OWNER,
            }
            return json.dumps({"Images": [image]})
        if operation == "validate-policy":
            return json.dumps({"findings": self.findings})
        if service == "ec2":
            return json.dumps(
                {"Reservations": [{"Instances": self.instances}], "Volumes": []}
            )
        if service == "cloudformation":
            return self._cloudformation(operation, args)
        return self._s3(operation, args)

    def _cloudformation(self, operation: str, args: tuple[str, ...]) -> str:
        if (
            operation in ("create-stack", "delete-stack")
            and self._option(args, "--role-arn")
            != f"arn:aws:iam::{self.account}:role/discogskit-benchmark-execution"
        ):
            raise LookupError(
                "Only the benchmark execution role can manage these stacks"
            )
        if operation == "list-stacks":
            return json.dumps({"StackSummaries": list(self.stacks.values())})
        if operation == "describe-stacks":
            name = self._option(args, "--stack-name")
            if name not in self.stacks:
                raise LookupError(f"Stack with id {name} does not exist")
            return json.dumps({"Stacks": [self.stacks[name]]})
        if operation == "create-stack":
            name = self._option(args, "--stack-name")
            tags = [
                dict(pair.split("=", 1) for pair in tag.split(","))
                for tag in args[args.index("--tags") + 1 :]
            ]
            self.stacks[name] = {
                "Outputs": [
                    {
                        "OutputKey": "DatasetBucket",
                        "OutputValue": campaign.bucket_name(ACCOUNT),
                    },
                    {"OutputKey": "PrivateIp", "OutputValue": "10.0.0.5"},
                    {"OutputKey": "SecretArn", "OutputValue": "arn:secret"},
                ],
                "Parameters": json.loads(self._option(args, "--parameters")),
                "RoleARN": self._option(args, "--role-arn"),
                "StackName": name,
                "StackStatus": "CREATE_COMPLETE",
                "Tags": tags,
            }
        if operation == "delete-stack":
            del self.stacks[self._option(args, "--stack-name")]
        return ""

    @staticmethod
    def _etag(data: bytes) -> str:
        return f'"{hashlib.sha256(data).hexdigest()}"'

    def _s3(self, operation: str, args: tuple[str, ...]) -> str:
        if operation == "list-multipart-uploads":
            return json.dumps({"Uploads": self.uploads})
        if operation in {"put-object", "get-object", "delete-object"}:
            assert self._option(args, "--expected-bucket-owner") == ACCOUNT
            key = self._option(args, "--key")
            if operation == "put-object":
                if key in self.objects and self._option(args, "--if-none-match") == "*":
                    raise LookupError("(PreconditionFailed)")
                data = Path(self._option(args, "--body")).read_bytes()
                self.objects[key] = data, hashlib.sha256(data).hexdigest()
                return json.dumps({"ETag": self._etag(data)})
            data = self.objects[key][0]
            if operation == "get-object":
                Path(args[-1]).write_bytes(data[:65536])
                return json.dumps(
                    {"ContentRange": f"bytes 0-{len(data) - 1}/{len(data)}"}
                )
            if self._etag(data) != self._option(args, "--if-match"):
                raise LookupError("(PreconditionFailed)")
            del self.objects[key]
            return ""
        if operation in ("head-object", "list-objects-v2"):
            if operation == "head-object":
                key = self._option(args, "--key")
                if key not in self.objects:
                    raise LookupError("An error occurred (404): Not Found")
                data, digest = self.objects[key]
                return json.dumps(
                    {
                        "ChecksumSHA256": base64.b64encode(
                            hashlib.sha256(data).digest()
                        ).decode(),
                        "ContentLength": len(data),
                        "Metadata": {"sha256": digest},
                    }
                )
            prefix = self._option(args, "--prefix") if "--prefix" in args else ""
            keys = [
                {
                    "Key": k,
                    "ETag": self._etag(self.objects[k][0]),
                    "LastModified": self.modified.get(k, datetime.now(UTC).isoformat()),
                }
                for k in self.objects
                if k.startswith(prefix)
            ]
            return json.dumps({"Contents": keys})
        root = f"s3://{campaign.bucket_name(ACCOUNT)}/"
        if operation == "cp" and args[3] == "-":
            key = args[2].removeprefix(root)
            if key not in self.objects:
                raise LookupError(
                    "An error occurred (NoSuchKey) when calling GetObject"
                )
            return self.objects[key][0].decode()
        if operation == "cp" and args[2].startswith(root):
            Path(args[3]).write_bytes(self.objects[args[2].removeprefix(root)][0])
            return ""
        if operation == "cp":
            sha256 = (
                self._option(args, "--metadata").removeprefix("sha256=")
                if "--metadata" in args
                else None
            )
            self.objects[args[3].removeprefix(root)] = (
                Path(args[2]).read_bytes(),
                sha256,
            )
        if operation == "rm":
            prefix = args[2].removeprefix(root)
            if "--recursive" in args:
                for key in [k for k in self.objects if k.startswith(prefix)]:
                    del self.objects[key]
            else:
                self.objects.pop(prefix, None)
        return ""


def prepare(fake: FakeAws, plan: campaign.Plan) -> None:
    campaign.create_foundation(campaign.Aws("sandbox", ACCOUNT, fake))
    for item in plan.datasets.values():
        fake.objects[item.prefix + "subset.json"] = (
            dataset.canonical_bytes(item.manifest),
            item.id,
        )
        for f in item.manifest["files"]:
            fake.objects[item.prefix + f["file"]] = f["entity"].encode(), f["gz_sha256"]


def launch(
    fake: FakeAws, plan: campaign.Plan, tmp_path: Path, **changes: Any
) -> dict[str, Any]:
    approval: dict[str, Any] = {
        "approve_plan": plan.digest,
        "max_instance_hours": plan.ceilings["instance_hours"],
        "max_instances": plan.ceilings["instances"],
        "max_volume_gib": plan.ceilings["volume_gib"],
        "pricing_report": priced_report(tmp_path, covered=plan),
        "reviewed_commit": COMMIT,
    }
    return campaign.launch(
        campaign.Aws("sandbox", ACCOUNT, fake), plan, **(approval | changes)
    )


def test_plan_digest_follows_the_dataset_content(tmp_path: Path) -> None:
    first = pilot_plan(tmp_path)
    (tmp_path / "subset" / "discogs_20261201_releases.xml.gz").unlink()
    again = campaign.build_plan(
        "pilot",
        account_id=ACCOUNT,
        dataset_dirs={"subset": tmp_path / "subset"},
        phase=None,
        server=True,
    )
    assert again.digest == first.digest
    manifest = dataset.read_manifest(tmp_path / "subset", verify=False)
    manifest["files"][0]["gz_sha256"] = "b" * 64
    (tmp_path / "subset" / "subset.json").write_bytes(dataset.canonical_bytes(manifest))
    changed = campaign.build_plan(
        "pilot",
        account_id=ACCOUNT,
        dataset_dirs={"subset": tmp_path / "subset"},
        phase=None,
        server=True,
    )
    assert changed.campaign_id != first.campaign_id


def test_pilot_rejects_a_smaller_dataset(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="1000000"):
        pilot_plan(tmp_path, records=1000)


def test_price_flags_usage_the_report_does_not_cover(tmp_path: Path) -> None:
    pricing = campaign.price(priced_report(tmp_path), pilot_plan(tmp_path))
    assert pricing["high_total_usd"] == 12.5
    assert set(pricing["not_covered"]) == {
        "USE2-EBS:VolumeUsage.gp3",
        "USE2-PublicIPv4:InUseAddress",
    }


def test_price_rejects_another_region(tmp_path: Path) -> None:
    with pytest.raises(campaign.CampaignError, match="us-east-2"):
        campaign.price(priced_report(tmp_path, "us-east-1"), pilot_plan(tmp_path))


@pytest.mark.parametrize(
    "change",
    [
        {"approve_plan": "0" * 12},
        {"max_instance_hours": 1},
        {"max_instances": 0},
        {"max_volume_gib": 100},
        {"reviewed_commit": "b" * 40},
    ],
)
def test_launch_without_approval_calls_nothing(
    tmp_path: Path, change: dict[str, Any]
) -> None:
    fake = FakeAws()
    with pytest.raises(campaign.CampaignError):
        launch(fake, pilot_plan(tmp_path), tmp_path, **change)
    assert fake.calls == []


def test_underpriced_plan_never_reaches_aws(tmp_path: Path) -> None:
    fake = FakeAws()
    directory = tmp_path / "estimate"
    directory.mkdir()
    with pytest.raises(campaign.CampaignError, match="usage ceilings"):
        launch(
            fake,
            pilot_plan(tmp_path),
            tmp_path,
            pricing_report=priced_report(directory),
        )
    assert not fake.calls


def test_launch_in_another_account_creates_nothing(tmp_path: Path) -> None:
    fake = FakeAws()
    fake.account = "999999999999"
    with pytest.raises(campaign.CampaignError, match="sandbox account"):
        launch(fake, pilot_plan(tmp_path), tmp_path)
    assert fake.created() == []
    assert fake.objects == {}


def test_launch_rejects_administrator_in_the_right_account(tmp_path: Path) -> None:
    fake = FakeAws()
    fake.permission_set = "AdministratorAccess"
    with pytest.raises(campaign.CampaignError, match="DiscogskitBenchmark"):
        launch(fake, pilot_plan(tmp_path), tmp_path)
    assert not fake.created()
    assert not fake.objects


def test_launch_with_a_policy_finding_creates_nothing(tmp_path: Path) -> None:
    fake = FakeAws()
    fake.findings = [
        {
            "findingDetails": "too broad",
            "findingType": "SECURITY_WARNING",
            "issueCode": "PASS_ROLE",
        }
    ]
    with pytest.raises(campaign.CampaignError, match="Access Analyzer"):
        launch(fake, pilot_plan(tmp_path), tmp_path)
    assert fake.created() == []
    assert fake.objects == {}


def test_staged_archive_cannot_claim_the_reviewed_checksum(tmp_path: Path) -> None:
    fake = FakeAws()
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    key = f"inputs/{plan.campaign_id}/app.tar.gz"
    archive = tmp_path / "archive"
    campaign._archive(COMMIT, archive)
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    fake.objects[key] = bytes(archive.stat().st_size), digest

    with pytest.raises(ValueError, match="SHA-256 checksum"):
        launch(fake, plan, tmp_path)
    assert fake.created() == [campaign.FOUNDATION_STACK]
    # The failed launch released its claim; correcting the object permits a retry.
    fake.objects[key] = archive.read_bytes(), digest
    assert launch(fake, plan, tmp_path)["launched"] == [plan.assignments[0].id]


def test_overlapping_phases_cannot_reserve_the_same_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeAws()
    screening = full_plan(tmp_path, "screening")
    validation = campaign.build_plan(
        "full",
        account_id=ACCOUNT,
        dataset_dirs={k: tmp_path / k for k in ("full", "subset")},
        phase="validation",
        server=True,
    )
    prepare(fake, screening)
    original = fake._answer
    conflicts = []

    def overlap(args: tuple[str, ...]) -> str:
        if args[:2] == ("ec2", "describe-instances"):
            monkeypatch.setattr(fake, "_answer", original)
            with pytest.raises(ValueError, match="Another operation") as exc:
                launch(fake, validation, tmp_path)
            conflicts.append(str(exc.value))
        return original(args)

    monkeypatch.setattr(fake, "_answer", overlap)
    started = launch(fake, screening, tmp_path)["launched"]
    assert conflicts and len(started) == 3
    # A subsequent caller still sees the reservations if the stacks aren't visible yet.
    for name in started:
        del fake.stacks[campaign.stack_name(screening.campaign_id, name)]
    assert launch(fake, validation, tmp_path)["launched"] == []


@pytest.mark.parametrize(
    ("exit_code", "code", "rejected"),
    [
        (252, "invalid parameter", True),
        (254, "AccessDenied", True),
        (254, "InsufficientCapabilitiesException", True),
        (254, "LimitExceeded", True),
        (254, "ValidationError", True),
        (254, "AlreadyExistsException", False),
        (254, "InternalFailure", False),
        (254, "UnknownError", False),
        (255, "Read timeout on endpoint URL", False),
    ],
)
def test_only_definitive_worker_rejections_allow_immediate_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    exit_code: int,
    code: str,
    rejected: bool,
) -> None:
    fake = FakeAws()
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    worker = plan.assignments[0].id
    name = campaign.stack_name(plan.campaign_id, worker)
    original = FakeAws.__call__

    def fail(
        client: FakeAws, command: Sequence[str]
    ) -> subprocess.CompletedProcess[str]:
        if "create-stack" in command and name in command:
            error = (
                f"An error occurred ({code}) when calling the CreateStack operation: rejected"
                if exit_code == 254
                else code
            )
            return subprocess.CompletedProcess(command, exit_code, "", error)
        return original(client, command)

    with monkeypatch.context() as attempt:
        attempt.setattr(FakeAws, "__call__", fail)
        with pytest.raises(campaign.CampaignError, match=code):
            launch(fake, plan, tmp_path)
    if rejected:
        assert launch(fake, plan, tmp_path)["launched"] == [worker]
    else:
        assert not launch(fake, plan, tmp_path)["launched"]
        with pytest.raises(campaign.CampaignError, match="still running"):
            launch(fake, plan, tmp_path, retry=[worker])
        assert name not in fake.stacks


@pytest.mark.parametrize("rejected", [True, False])
def test_remote_database_survives_only_an_uncertain_worker_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rejected: bool
) -> None:
    fake = FakeAws()
    plan = full_plan(tmp_path, "controls")
    prepare(fake, plan)
    worker = campaign.stack_name(plan.campaign_id, plan.assignments[0].id)
    server = campaign.stack_name(plan.campaign_id, "db")
    original = fake._cloudformation

    def fail(operation: str, args: tuple[str, ...]) -> str:
        if operation == "create-stack" and worker in args:
            assert server in fake.stacks
            if rejected:
                raise LookupError(
                    "An error occurred (ValidationError) when calling the CreateStack operation: invalid"
                )
            raise LookupError("Read timeout on endpoint URL")
        return original(operation, args)

    with monkeypatch.context() as attempt:
        attempt.setattr(fake, "_cloudformation", fail)
        with pytest.raises(campaign.CampaignError, match="create-stack"):
            launch(fake, plan, tmp_path)
    if rejected:
        assert server not in fake.stacks
        assert launch(fake, plan, tmp_path)["launched"] == [plan.assignments[0].id]
    else:
        assert server in fake.stacks
        assert launch(fake, plan, tmp_path)["launched"] == []
        assert not fake.deleted()


def test_launch_and_destroy_exclude_each_other_but_not_readers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    original = fake._cloudformation
    blocked = []

    worker = campaign.stack_name(plan.campaign_id, plan.assignments[0].id)

    def overlap(operation: str, args: tuple[str, ...]) -> str:
        if operation in ("create-stack", "delete-stack") and worker in args:
            with pytest.raises(ValueError, match="Another operation"):
                if operation == "create-stack":
                    campaign.destroy(aws, plan.campaign_id)
                else:
                    launch(fake, plan, tmp_path)
            blocked.append(operation)
            assert (
                campaign.status(aws, plan.campaign_id)["campaign_id"]
                == plan.campaign_id
            )
            destination = tmp_path / operation
            campaign.collect(aws, plan.campaign_id, destination)
            assert (
                json.loads((destination / "campaign.json").read_text()) == plan.identity
            )
        return original(operation, args)

    monkeypatch.setattr(fake, "_cloudformation", overlap)
    assert launch(fake, plan, tmp_path)["launched"] == [plan.assignments[0].id]
    assert campaign.destroy(aws, plan.campaign_id) == []
    assert blocked == ["create-stack", "delete-stack"]


@pytest.mark.parametrize(
    "state", ["CREATE_FAILED", "DELETE_FAILED", "ROLLBACK_COMPLETE", "ROLLBACK_FAILED"]
)
def test_failed_worker_can_retry_only_after_its_instance_is_gone(
    tmp_path: Path, state: str
) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    [worker] = launch(fake, plan, tmp_path)["launched"]
    name = campaign.stack_name(plan.campaign_id, worker)
    fake.stacks[name]["StackStatus"] = state
    fake.instances = [
        {"InstanceId": "i-worker", "Tags": [{"Key": "Name", "Value": name}]}
    ]
    assert campaign.status(aws, plan.campaign_id)["assignments"][worker]["active"]
    with pytest.raises(campaign.CampaignError, match="still running"):
        launch(fake, plan, tmp_path, retry=[worker])
    fake.instances.clear()
    assert not campaign.status(aws, plan.campaign_id)["assignments"][worker]["active"]
    assert launch(fake, plan, tmp_path)["launched"] == []
    assert launch(fake, plan, tmp_path, retry=[worker])["launched"] == [worker]
    assert fake.deleted() == [name]


def test_rollback_frees_a_slot_only_when_complete(tmp_path: Path) -> None:
    fake = FakeAws()
    plan = full_plan(tmp_path, "screening")
    prepare(fake, plan)
    first = launch(fake, plan, tmp_path)["launched"][0]
    stack = fake.stacks[campaign.stack_name(plan.campaign_id, first)]
    stack["StackStatus"] = "ROLLBACK_IN_PROGRESS"
    assert launch(fake, plan, tmp_path)["launched"] == []
    stack["StackStatus"] = "ROLLBACK_COMPLETE"
    assert launch(fake, plan, tmp_path)["launched"] == [plan.assignments[3].id]


def test_launch_bounds_concurrency_and_resumes(tmp_path: Path) -> None:
    fake = FakeAws()
    plan = full_plan(tmp_path, "screening")
    prepare(fake, plan)

    first = launch(fake, plan, tmp_path)
    assert len(first["launched"]) == 3
    assert len(first["skipped"]) == 3
    assert launch(fake, plan, tmp_path)["launched"] == []

    # A finished host frees its slot and isn't launched again.
    done = first["launched"][0]
    fake.objects[f"results/{plan.campaign_id}/{done}/status.json"] = (
        b'{"status": "succeeded"}',
        None,
    )
    second = launch(fake, plan, tmp_path)
    assert len(second["launched"]) == 1
    assert done not in second["launched"]
    with pytest.raises(campaign.CampaignError, match="still running"):
        launch(fake, plan, tmp_path, retry=[second["launched"][0]])


def test_database_counts_against_the_limit_even_after_its_client_exits(
    tmp_path: Path,
) -> None:
    fake = FakeAws()
    plan = full_plan(tmp_path, "screening")
    prepare(fake, plan)
    fake.instances = [
        {
            "InstanceId": "i-live",
            "Tags": [{"Key": "Name", "Value": f"dkbench-{plan.campaign_id}-database"}],
        }
    ]
    started = launch(fake, plan, tmp_path)
    assert len(started["launched"]) == 2
    assert launch(fake, plan, tmp_path)["launched"] == []


def test_launched_stacks_get_the_parameters_their_templates_declare(
    tmp_path: Path,
) -> None:
    fake = FakeAws()
    plan = full_plan(tmp_path, "controls")
    prepare(fake, plan)
    launch(fake, plan, tmp_path)
    worker = fake.stacks[f"dkbench-{plan.campaign_id}-controls-m8i-2xlarge"]
    params = {p["ParameterKey"]: p["ParameterValue"] for p in worker["Parameters"]}
    assert params["DatasetPrefix"] == plan.datasets["subset"].prefix
    digest = hashlib.sha256(fake.objects[params["AppKey"]][0]).hexdigest()
    assert params["AppSha256"] == plan.identity["archive_sha256"] == digest
    server = fake.stacks[f"dkbench-{plan.campaign_id}-db"]
    assert {p["ParameterKey"]: p["ParameterValue"] for p in server["Parameters"]}[
        "AppSha256"
    ] == digest
    assert not any(
        k.startswith("inputs/") and k.endswith(".xml.gz") for k in fake.objects
    )

    prefix = f"dkbench-{plan.campaign_id}-"
    stacks = {
        "database.yaml": f"{prefix}db",
        "foundation.yaml": campaign.FOUNDATION_STACK,
        "guard.yaml": f"{prefix}guard",
        "worker.yaml": f"{prefix}controls-m8i-2xlarge",
    }
    assert sorted(fake.created()) == sorted(stacks.values())
    for template, stack in stacks.items():
        text = (campaign.HERE / "templates" / template).read_text()
        section = text[text.index("\nParameters:") :]
        section = section[: section.index("\nResources:")].split("\nRules:")[0]
        declared = yaml.safe_load(section)["Parameters"]
        passed = {p["ParameterKey"] for p in fake.stacks[stack]["Parameters"]}
        assert passed <= declared.keys(), template
        assert {k for k, v in declared.items() if "Default" not in v} <= passed, (
            template
        )


def test_destroy_deletes_only_this_campaign_and_the_guard_last() -> None:
    fake = FakeAws()
    campaign_id = "pilot-0123456789ab"
    for name, owner in [
        ("guard", campaign_id),
        ("pilot-m8i-xlarge", campaign_id),
        ("lookalike", "someone-else"),
    ]:
        stack = f"dkbench-{campaign_id}-{name}"
        fake.stacks[stack] = {
            "StackName": stack,
            "StackStatus": "CREATE_COMPLETE",
            "Tags": [{"Key": campaign.TAG, "Value": owner}],
        }
    fake.objects = {
        f"inputs/{campaign_id}/app.tar.gz": (b"", None),
        "inputs/pilot-ffffffffffff/app.tar.gz": (b"", None),
        f"results/{campaign_id}/pilot-m8i-xlarge/status.json": (b"{}", None),
    }

    orphans = campaign.destroy(campaign.Aws("sandbox", ACCOUNT, fake), campaign_id)

    assert orphans == []
    assert fake.deleted() == [
        f"dkbench-{campaign_id}-pilot-m8i-xlarge",
        f"dkbench-{campaign_id}-guard",
    ]
    assert list(fake.objects) == ["inputs/pilot-ffffffffffff/app.tar.gz"]


def test_foundation_requires_separate_confirmation_after_last_campaign(
    tmp_path: Path,
) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    launch(fake, plan, tmp_path)
    name = campaign.FOUNDATION_STACK
    identity = plan.datasets["subset"].id
    with pytest.raises(ValueError, match="referenced by inputs"):
        store.delete(aws, identity, identity)
    del fake.objects[f"inputs/{plan.campaign_id}/campaign.json"]
    with pytest.raises(ValueError, match="referenced by stack"):
        store.delete(aws, identity, identity)
    with pytest.raises(campaign.CampaignError, match="remove benchmark stacks"):
        campaign.destroy_foundation(aws, name)
    assert not fake.deleted()

    assert campaign.destroy(aws, plan.campaign_id) == []
    plan.datasets["subset"].verify(aws)
    with pytest.raises(campaign.CampaignError, match="bucket still"):
        campaign.destroy_foundation(aws, name)
    store.delete(aws, identity, identity)
    with pytest.raises(campaign.CampaignError, match="confirm"):
        campaign.destroy_foundation(aws, plan.campaign_id)
    assert name in fake.stacks
    fake.stacks["dkbench-old"] = {
        "StackName": "dkbench-old",
        "StackStatus": "DELETE_COMPLETE",
    }
    fake.stacks["other"] = {"StackName": "other", "StackStatus": "CREATE_COMPLETE"}
    campaign.destroy_foundation(aws, name)
    campaign.destroy_foundation(aws, name)
    assert fake.deleted().count(name) == 1
    assert "other" in fake.stacks


@pytest.mark.parametrize("damage", ["manifest", "content", "lock"])
def test_launch_never_starts_with_unavailable_inputs(
    tmp_path: Path, damage: str
) -> None:
    plan = pilot_plan(tmp_path)
    fake = FakeAws()
    prepare(fake, plan)
    item = plan.datasets["subset"]
    if damage == "manifest":
        del fake.objects[item.prefix + "subset.json"]
    elif damage == "content":
        key = item.prefix + item.manifest["files"][0]["file"]
        fake.objects[key] = b"modified", fake.objects[key][1]
    else:
        fake.objects[f"inputs/dataset-locks/{item.id}/delete"] = b"pending", None
    with pytest.raises(ValueError, match="missing|checksum|being removed"):
        launch(fake, plan, tmp_path)
    assert fake.created() == [campaign.FOUNDATION_STACK]


def test_publication_and_verified_offline_cache(tmp_path: Path) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    source = tmp_path / "source"
    source.mkdir()
    dump = "discogs_20261201_artists.xml.gz"
    write_dump(source / dump, "artists", "<artist><id>1</id></artist>")
    dataset.index(source)
    item = store.publish(aws, source)
    assert list(fake.objects) == [item.prefix + dump, item.prefix + "subset.json"]
    assert store.catalog(aws) == [item.describe()]
    fake.calls.clear()
    assert store.publish(aws, source) == item
    assert not any(
        c[1] == "put-object" and fake._option(c, "--key").startswith("datasets/")
        for c in fake.calls
    )
    for only in (True, False):
        cache = tmp_path / str(only)
        store.fetch(aws, item.id, cache, manifest_only=only)
        assert campaign.load_dataset(cache) == item
        assert (cache / dump).exists() != only
    with pytest.raises(ValueError, match="full dataset"):
        store.lookup(aws, item.id[:12])
    with pytest.raises(ValueError, match="confirm-delete"):
        store.delete(aws, item.id, item.id[:12])
    key = item.prefix + dump
    data, digest = fake.objects[key]
    fake.objects[key] = bytes(len(data)), digest
    with pytest.raises(ValueError, match="SHA-256"):
        store.fetch(aws, item.id, tmp_path / "bad", manifest_only=False)
    assert not (tmp_path / "bad").exists()
    fake.objects[item.prefix + "subset.json"] = (
        dataset.canonical_bytes(
            {**item.manifest, "files": [{**item.manifest["files"][0], "records": 2}]}
        ),
        item.id,
    )
    with pytest.raises(ValueError, match="does not match"):
        store.lookup(aws, item.id)


def test_prune_preserves_new_published_busy_and_unknown_files(tmp_path: Path) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    plan = pilot_plan(tmp_path)
    prepare(fake, plan)
    item = plan.datasets["subset"]
    name = item.manifest["files"][0]["file"]
    old = item.prefix.replace(item.id, "a" * 64)
    recent = item.prefix.replace(item.id, "b" * 64)
    active = item.prefix.replace(item.id, "c" * 64)
    for prefix in (old, recent, active):
        fake.objects[prefix + name] = b"data", None
    fake.objects[f"inputs/dataset-locks/{'c' * 64}/publish-token"] = b"busy", None
    fake.objects["datasets/unknown/" + name] = b"unknown", None
    fake.modified = {
        key: "2020-01-01T00:00:00Z"
        for key in fake.objects
        if not key.startswith(recent)
    }
    before = fake.objects.copy()
    assert store.prune(aws, apply=False) == [old]
    assert fake.objects == before
    assert store.prune(aws, apply=True) == [old]
    del before[old + name]
    assert fake.objects == before


@pytest.mark.parametrize("blocker", ["objects", "uploads", "role", "tags"])
def test_foundation_preserves_data_and_rejects_foreign_stacks(blocker: str) -> None:
    fake = FakeAws()
    aws = campaign.Aws("sandbox", ACCOUNT, fake)
    name = campaign.FOUNDATION_STACK
    aws.create_stack(name, "foundation.yaml", {})
    if blocker == "objects":
        fake.objects["results/other/only-copy"] = (b"valuable", None)
    elif blocker == "uploads":
        fake.uploads.append({"Key": "inputs/other/data"})
    elif blocker == "role":
        fake.stacks[name]["RoleARN"] = "arn:aws:iam::123456789012:role/other"
    else:
        fake.stacks[name]["Tags"] = []
    with pytest.raises(campaign.CampaignError, match="bucket still|doesn't belong"):
        campaign.destroy_foundation(aws, name)
    assert not fake.deleted()
    if blocker == "objects":
        assert fake.objects["results/other/only-copy"][0] == b"valuable"


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("notes.txt", "key " + "AKIA" + "A" * 16),
        ("deploy/server.pem", "certificate"),
    ],
)
def test_source_archive_with_a_credential_is_refused(
    tmp_path: Path, name: str, content: str
) -> None:
    archive = tmp_path / "app.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        member = tarfile.TarInfo(name)
        member.size = len(content)
        tar.addfile(member, io.BytesIO(content.encode()))
    with pytest.raises(campaign.CampaignError, match="credential"):
        campaign.check_secrets(archive)
