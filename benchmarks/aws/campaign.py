"""Run the internal performance study on disposable AWS machines, with the AWS CLI and CloudFormation.

``plan`` is offline. ``run`` launches the machines, which then run and terminate themselves without this computer;
``status``, ``collect`` and ``destroy`` find them again from the campaign id, through CloudFormation and S3.

No price is computed here. ``run`` takes an approved AWS Pricing Calculator report and shows its high total,
flagging the usage the plan allows beyond what it priced. The report doesn't cap the spend; the time limits do.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tarfile
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Annotated, Any
from xml.parsers.expat import ExpatError

import typer
import yaml

from ..harness import dataset as harness_dataset
from ..harness import plan as harness_plan
from ..harness.comparison import regression, regression_results, sources
from ..harness.gzip import screen as gzip_screen
from . import policies, store, transfer
from .store import Dataset

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REGION = "us-east-2"
TAG = "discogskit:campaign"
PURPOSE_TAG = "discogskit:purpose"
# Specialized runners; bootstrap.sh tells them apart by these names too.
GZIP_EXPERIMENT = "gzip-decode"
REGRESSION_EXPERIMENT = "release-regression"
FOUNDATION_STACK = "dkbench-foundation"
UBUNTU_OWNER = "099720109477"  # Canonical

# Architecture and vCPUs.
INSTANCES = {
    "c8i.large": ("x86_64", 2),
    "c8i.4xlarge": ("x86_64", 16),
    "m8g.2xlarge": ("arm64", 8),
    "m8i.xlarge": ("x86_64", 4),
    "m8i.2xlarge": ("x86_64", 8),
    "m8i.8xlarge": ("x86_64", 32),
}
HOURS_PER_MONTH = 730  # The Price List's GB-month.
ROOT_VOLUME_GIB = 48  # The rest of a machine's storage is its data volume.
DATABASE_SETUP_MINUTES = 60  # The server boots this long before its host, at most.
HOST_SETUP_MINUTES = (
    60  # A host's time limit must leave this much besides the harness's own caps.
)
# Includes time for stack creation and one scheduler interval. The guard uses each
# machine's absolute expiry, so starting another batch never extends its life.
GUARD_SLACK_MINUTES = 90
STACK_READY = ("CREATE_COMPLETE", "UPDATE_COMPLETE", "UPDATE_ROLLBACK_COMPLETE")

Runner = Callable[[Sequence[str]], "subprocess.CompletedProcess[str]"]


class CampaignError(RuntimeError):
    """The campaign can't be planned, launched or cleaned up as asked."""


class _StackRejected(CampaignError):
    """CreateStack did not start the requested operation."""


# Do not infer a rejection from a timeout, a server failure or an existing stack:
# the initial request might have succeeded even if its response never arrived.
_CREATE_REJECTION = re.compile(
    r"(?m)^(?:aws: \[ERROR\]: )?An error occurred \((?:AccessDenied|ExpiredToken|InsufficientCapabilities|"
    r"LimitExceeded|NotAuthorized|ValidationError|InvalidParameterCombination|"
    r"InvalidParameterValue|MissingParameter|UnrecognizedClient)(?:Exception)?\) "
    r"when calling the CreateStack operation:"
)


@dataclass(frozen=True)
class Assignment:
    """One measured machine, with its optional database server."""

    additional_dataset: str | None
    dataset: str
    experiments: tuple[str, ...]
    id: str
    instance_type: str
    max_runtime_minutes: int
    phase: str
    server_instance_type: str  # Empty without a separate database server.
    volume_gib: int  # Total per machine.

    @property
    def architecture(self) -> str:
        return INSTANCES[self.instance_type][0]

    @property
    def datasets(self) -> tuple[str, ...]:
        return (
            (self.dataset, self.additional_dataset)
            if self.additional_dataset
            else (self.dataset,)
        )

    @property
    def machine_hours(self) -> float:
        total = self.max_hours
        if self.server_instance_type:
            total += self.max_hours + DATABASE_SETUP_MINUTES / 60
        return total

    @property
    def machines(self) -> list[str]:
        """The instance types it launches."""
        server = [self.server_instance_type] if self.server_instance_type else []
        return [self.instance_type, *server]

    @property
    def max_hours(self) -> float:
        """How long each of its machines can last before the guard terminates it."""
        return (self.max_runtime_minutes + GUARD_SLACK_MINUTES) / 60


@dataclass(frozen=True)
class Plan:
    account_id: str
    assignments: list[Assignment]  # of the selected phase
    bounds: dict[
        str, dict[str, Any]
    ]  # runs, warnings and harness seconds by assignment id
    campaign_id: str
    datasets: dict[str, Dataset]
    identity: dict[str, Any]

    @property
    def bucket(self) -> str:
        return bucket_name(self.account_id)

    @property
    def ceilings(self) -> dict[str, float]:
        """Totals over the selected machines; each is launched once."""
        return {
            "instance_hours": sum(a.machine_hours for a in self.assignments),
            "instances": sum(len(a.machines) for a in self.assignments),
            "volume_gib": sum(a.volume_gib * len(a.machines) for a in self.assignments),
        }

    @property
    def digest(self) -> str:
        """What ``run`` takes as approval: the campaign, the selected machines and their limits."""
        selected = [asdict(a) for a in self.assignments]
        content = json.dumps([self.campaign_id, selected], sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()[:12]

    def report(self) -> dict[str, Any]:
        return {
            "archive_sha256": self.identity["archive_sha256"],
            "assignments": [
                {**asdict(a), **self.bounds[a.id]} for a in self.assignments
            ],
            "campaign_id": self.campaign_id,
            "ceilings": self.ceilings,
            "commit": self.identity["commit"],
            "datasets": {name: item.describe() for name, item in self.datasets.items()},
            "max_concurrent_hosts": self.identity["config"]["max_concurrent_hosts"],
            "plan_digest": self.digest,
            "usage_ceilings": self.usage,
        }

    @property
    def usage(self) -> dict[str, float]:
        """The most the selected machines can use, in the Price List's usage types and units."""
        usage: dict[str, float] = {}
        for assignment in self.assignments:
            for index, machine in enumerate(assignment.machines):
                hours = assignment.max_hours + (
                    DATABASE_SETUP_MINUTES / 60 if index else 0
                )
                for usage_type, amount in (
                    (f"USE2-BoxUsage:{machine}", hours),
                    (
                        "USE2-EBS:VolumeUsage.gp3",
                        assignment.volume_gib * hours / HOURS_PER_MONTH,
                    ),
                    ("USE2-PublicIPv4:InUseAddress", hours),
                ):
                    usage[usage_type] = usage.get(usage_type, 0) + amount
        return usage


def price(report: Path, plan: Plan) -> dict[str, Any]:
    """What a Pricing Calculator report says about a plan: its high total, and the usage it doesn't cover."""
    content = report.read_bytes()
    try:
        priced = json.loads(content)
        region, rate_type = priced["region"], priced["rateType"]
        amounts: dict[str, float] = {}
        total = 0.0
        for line in priced["lines"]:
            usage_type = line["usageType"]
            amounts[usage_type] = amounts.get(usage_type, 0) + line["amounts"]["high"]
            total += line["costs"]["high"]
        not_included = [line["usageType"] for line in priced["notIncluded"]]
    except (KeyError, TypeError, ValueError) as exc:
        raise CampaignError(f"{report} isn't a priced report: {exc!r}") from exc
    if region != REGION or rate_type != "BEFORE_DISCOUNTS":
        raise CampaignError(f"{report} must price {REGION} before discounts")
    return {
        "high_total_usd": round(total, 2),
        "not_covered": {
            usage_type: {
                "plan_allows": planned,
                "priced_high": amounts.get(usage_type, 0),
            }
            for usage_type, planned in plan.usage.items()
            if planned > amounts.get(usage_type, 0)
        },
        "not_included": not_included,
        "report_sha256": hashlib.sha256(content).hexdigest(),
    }


def bucket_name(account_id: str) -> str:
    """The foundation stack's bucket."""
    return f"dkbench-{account_id}-{REGION}"


def stack_name(campaign_id: str, part: str) -> str:
    return f"dkbench-{campaign_id}-{part}"


def _campaign_lock_key(campaign_id: str) -> str:
    # Outside the prefix destroy removes. Abandoned locks expire with other inputs.
    return f"inputs/launch-locks/{campaign_id}"


def _inputs(campaign_id: str) -> str:
    return f"inputs/{campaign_id}/"


def _results(campaign_id: str) -> str:
    return f"results/{campaign_id}/"


def load_config(name: str) -> dict[str, Any]:
    if name not in ("c1", "gzip", "pilot", "full"):
        raise CampaignError(
            f"unknown campaign {name!r}; expected c1, gzip, pilot or full"
        )
    return yaml.safe_load((HERE / "campaigns" / f"{name}.yaml").read_text())


def assignments(config: dict[str, Any], *, server: bool) -> list[Assignment]:
    """Every machine of a campaign config, in launch order."""
    found = []
    for phase, settings in config["phases"].items():
        server_type = settings.get("server_instance_type", "") if server else ""
        for instance_type in settings["instance_types"]:
            if server_type and INSTANCES[server_type][0] != INSTANCES[instance_type][0]:
                raise CampaignError(
                    f"{phase}: the database server must share {instance_type}'s architecture"
                )
            found.append(
                Assignment(
                    additional_dataset=settings.get("additional_dataset"),
                    dataset=settings["dataset"],
                    # The postgresql experiment has runs against the remote server, and can't run without one.
                    experiments=tuple(
                        e
                        for e in settings["experiments"]
                        if server_type or e != "postgresql"
                    ),
                    id=f"{phase}-{instance_type.replace('.', '-')}",
                    instance_type=instance_type,
                    max_runtime_minutes=settings["max_runtime_minutes"],
                    phase=phase,
                    server_instance_type=server_type,
                    volume_gib=settings["volume_gib"],
                )
            )
    if sum(bool(a.server_instance_type) for a in found) > 1:
        raise CampaignError("a campaign has at most one database server")
    return found


def _archive(commit: str, path: Path) -> None:
    _git("archive", "--format=tar.gz", f"--output={path}", commit)


def load_dataset(directory: Path) -> Dataset:
    """Only the pinned manifest is needed to plan, even when the dumps live in S3."""
    return Dataset(harness_dataset.read_manifest(directory, verify=False))


def harness_bounds(
    assignment: Assignment, datasets: dict[str, Dataset]
) -> dict[str, Any]:
    """The runs and time cap the harness sets; it rejects a dataset that lacks what an experiment measures."""
    runs = seconds = 0
    details: dict[str, Any] = {}
    warnings = set()
    cpus = INSTANCES[assignment.instance_type][1]
    for experiment in assignment.experiments:
        spec = harness_plan.load(
            ROOT / "benchmarks" / "experiments" / f"{experiment}.yaml"
        )
        if experiment == REGRESSION_EXPERIMENT:
            manifest = datasets[assignment.dataset].manifest
            limits = regression.bounds(spec, manifest)
            if spec["records"] != 1_000_000 or manifest["dump_date"] != "20261201":
                raise CampaignError(
                    "C1 requires the December 2026 million-release subset"
                )
            tools = harness_plan.load(
                ROOT / "benchmarks/experiments/regression-tools.yaml"
            )
            sources.validate(tools)
            pins = json.loads((HERE / "c1-sources.json").read_bytes())
            if tools["tools"] != pins["tools"] or set(pins["tools"]) != {
                *regression.TOOLS,
                "xml2db-python",
            }:
                raise CampaignError(
                    "C1 tools do not match the pinned builds and fixture source"
                )
            sources.check_sources(pins["tools"], pins["sources"])
            details["sources"] = pins["sources"]
            details["qualification_runs"] = 5 * len(regression.TOOLS)
            runs += details["qualification_runs"] + len(regression_results.schedule())
            seconds += limits["max_seconds"]
        elif experiment == GZIP_EXPERIMENT:
            files = [
                f
                for name in assignment.datasets
                for f in datasets[name].manifest["files"]
            ]
            configs = gzip_screen._configurations(
                spec,
                cpus,
                len(files),
                production_workers=harness_plan.defaults("parquet", host_cpus=cpus)[
                    "parse_workers"
                ],
            )
            limits = spec["execution"]
            for f in files:
                for size, limit in (
                    ("gz_bytes", "max_gz_mib"),
                    ("xml_bytes", "max_xml_mib"),
                ):
                    if f[size] > limits[limit] << 20:
                        raise CampaignError(
                            f"{f['file']} exceeds the screen's {limit} of {limits[limit]}"
                        )
            runs += gzip_screen.max_runs(spec, configs, len(files))
            seconds += limits["max_seconds"]
        else:
            built = harness_plan.build(
                spec, cpus, datasets[assignment.dataset].manifest
            )
            runs += len(built["runs"])
            warnings.update(built["warnings"])
            seconds += built["execution"]["max_seconds"]
    if seconds > (assignment.max_runtime_minutes - HOST_SETUP_MINUTES) * 60:
        raise CampaignError(
            f"{assignment.id}: the harness may run {seconds} s, too long for a {assignment.max_runtime_minutes}-minute limit"
        )
    return {
        "harness_max_seconds": seconds,
        "runs": runs,
        "warnings": sorted(warnings),
        **details,
    }


def _check_gzip_dataset(kind: str, manifest: dict[str, Any], dump_date: str) -> None:
    entity = "releases" if kind == "subset" else "artists"
    if (
        [f["entity"] for f in manifest["files"]] != [entity]
        or manifest["dump_date"] != dump_date
        or (kind == "subset" and manifest["records"] != 1_000_000)
    ):
        raise CampaignError(
            f"gzip needs 1,000,000 releases in subset=DIR and only the artists dump in full=DIR, both dated {dump_date}"
        )


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(ROOT), *args], capture_output=True, check=True, text=True
    ).stdout.strip()


def build_plan(
    name: str,
    *,
    account_id: str,
    dataset_dirs: dict[str, Path],
    phase: str | None,
    server: bool,
) -> Plan:
    """Resolve a campaign offline. Its id covers every phase, so launching one at a time doesn't change it."""
    if not re.fullmatch(r"\d{12}", account_id):
        raise CampaignError("the account id must be 12 digits")
    config = load_config(name)
    if name == "c1":
        # --no-server must not create another identity for the same single-host run.
        server = False
    every = assignments(config, server=server)
    if phase is not None and phase not in config["phases"]:
        raise CampaignError(f"{name} has no phase {phase!r}")
    needed = {key for a in every for key in a.datasets}
    if set(dataset_dirs) != needed:
        raise CampaignError(f"{name} needs exactly the datasets {sorted(needed)}")
    datasets = {key: load_dataset(path) for key, path in sorted(dataset_dirs.items())}
    for key, item in datasets.items():
        if item.manifest["files"][0]["kind"] != key:
            raise CampaignError(f"{key} requires a {key} dataset")
        if name == "gzip":
            _check_gzip_dataset(key, item.manifest, config["dump_date"])
    if (
        name == "full"
        and datasets["full"].manifest["dump_date"]
        == datasets["subset"].manifest["dump_date"]
    ):
        raise CampaignError("Validation must use a different dump date from screening")
    bounds = {a.id: harness_bounds(a, datasets) for a in every}
    commit = _git("rev-parse", "HEAD")
    # Approve the exact bytes, not a digest supplied by the S3 object being checked.
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "app.tar.gz"
        _archive(commit, archive)
        with archive.open("rb") as stream:
            archive_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    identity = {
        "account_id": account_id,
        "archive_sha256": archive_sha256,
        "campaign": name,
        "commit": commit,
        "config": config,
        "datasets": {key: item.id for key, item in datasets.items()},
        "region": REGION,
        "server": server,
    }
    if name == "c1":
        identity["sources"] = bounds[every[0].id]["sources"]
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode())
    return Plan(
        account_id=account_id,
        assignments=[a for a in every if phase is None or a.phase == phase],
        bounds=bounds,
        campaign_id=f"{name}-{digest.hexdigest()[:12]}",
        datasets=datasets,
        identity=identity,
    )


_SECRET_NAMES = re.compile(
    r"(^|/)(\.env(\..*)?|\.netrc|\.pgpass|credentials|id_(rsa|ed25519))$|\.(pem|p12|pfx|key)$"
)
_SECRET_CONTENT = re.compile(
    rb"(AKIA|ASIA)[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----|gh[pousr]_[0-9A-Za-z]{36}"
)


def check_secrets(archive: Path) -> None:
    """Refuse to upload a source archive that holds something that looks like a credential."""
    with tarfile.open(archive) as tar:
        for member in tar:
            stream = tar.extractfile(member) if member.isfile() else None
            if _SECRET_NAMES.search(member.name) or (
                stream is not None and _SECRET_CONTENT.search(stream.read())
            ):
                raise CampaignError(f"{member.name} looks like it holds a credential")


def _run_aws(command: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, capture_output=True, check=False, text=True)


class Aws:
    """The AWS CLI, bound to the confirmed sandbox profile and account."""

    def __init__(
        self, profile: str, account_id: str, runner: Runner = _run_aws
    ) -> None:
        self.account_id = account_id
        self._prefix = ["aws", "--profile", profile, "--region", REGION]
        self._runner = runner

    def benchmark_stacks(self) -> list[str]:
        # List only summaries. DescribeStacks without a name requires access to
        # every stack's parameters and outputs, including unrelated experiments.
        return [
            s["StackName"]
            for s in self.json("cloudformation", "list-stacks")["StackSummaries"]
            if s["StackStatus"] != "DELETE_COMPLETE"
            and s["StackName"].startswith("dkbench-")
        ]

    @property
    def bucket(self) -> str:
        return bucket_name(self.account_id)

    def call(self, *args: str) -> str:
        result = self._runner([*self._prefix, *args, "--output", "json"])
        if result.returncode:
            message = f"aws {' '.join(args[:2])} failed: {result.stderr.strip()}"
            if args[:2] == ("cloudformation", "create-stack") and (
                result.returncode in (2, 252, 253)
                or (
                    result.returncode == 254 and _CREATE_REJECTION.search(result.stderr)
                )
            ):
                raise _StackRejected(message)
            raise CampaignError(message)
        return result.stdout

    def campaign_stacks(self, campaign_id: str) -> dict[str, str]:
        """Status by part name of the stacks that carry both this campaign's name prefix and its tag."""
        prefix = stack_name(campaign_id, "")
        return {
            name.removeprefix(prefix): stack["StackStatus"]
            for name in self.benchmark_stacks()
            if name.startswith(prefix)
            and (stack := self.stack(name))
            and {"Key": TAG, "Value": campaign_id} in stack.get("Tags", [])
        }

    def check_account(self) -> None:
        identity = self.json("sts", "get-caller-identity")
        if identity["Account"] != self.account_id:
            raise CampaignError(
                "the profile isn't signed in to the confirmed sandbox account"
            )
        if not re.fullmatch(
            rf"arn:aws:sts::{self.account_id}:assumed-role/AWSReservedSSO_DiscogskitBenchmark_[0-9a-fA-F]+/[^/]+",
            identity["Arn"],
        ):
            raise CampaignError(
                "use the sandbox DiscogskitBenchmark SSO permission set"
            )

    def create_stack(
        self,
        name: str,
        template: str,
        parameters: dict[str, str],
        campaign_id: str | None = None,
    ) -> None:
        tags = [f"Key={PURPOSE_TAG},Value=benchmark"]
        if campaign_id:
            tags.append(f"Key={TAG},Value={campaign_id}")
        self.call(
            "cloudformation",
            "create-stack",
            "--role-arn",
            self.execution_role,
            "--stack-name",
            name,
            "--template-body",
            f"file://{HERE / 'templates' / template}",
            "--parameters",
            json.dumps(
                [
                    {"ParameterKey": key, "ParameterValue": value}
                    for key, value in parameters.items()
                ]
            ),
            "--capabilities",
            "CAPABILITY_NAMED_IAM",
            "--tags",
            *tags,
        )

    def delete_stack(self, name: str) -> None:
        self.call(
            "cloudformation",
            "delete-stack",
            "--stack-name",
            name,
            "--role-arn",
            self.execution_role,
        )

    def delete_stacks(self, campaign_id: str, parts: Sequence[str]) -> None:
        names = [stack_name(campaign_id, part) for part in parts]
        for name in names:
            self.delete_stack(name)
        for name in names:
            self.wait("stack-delete-complete", name)

    @property
    def execution_role(self) -> str:
        return f"arn:aws:iam::{self.account_id}:role/discogskit-benchmark-execution"

    def find(
        self, *args: str, missing: tuple[str, ...] = ("(404)", "(NoSuchKey)")
    ) -> str | None:
        """Like ``call``, but None when the thing asked for doesn't exist."""
        try:
            return self.call(*args)
        except CampaignError as exc:
            if any(marker in str(exc) for marker in missing):
                return None
            raise

    def get_json(self, key: str) -> dict[str, Any] | None:
        output = self.find("s3", "cp", f"s3://{self.bucket}/{key}", "-")
        return None if output is None else json.loads(output)

    def json(self, *args: str) -> dict[str, Any]:
        output = self.call(*args)
        return json.loads(output) if output.strip() else {}

    def put_json(self, key: str, value: dict[str, Any]) -> None:
        with tempfile.NamedTemporaryFile("w", suffix=".json") as stream:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.flush()
            self.call(
                "s3",
                "cp",
                stream.name,
                f"s3://{self.bucket}/{key}",
                "--only-show-errors",
            )

    def ready_stack(self, name: str) -> dict[str, Any]:
        """The stack once it has been created, with its outputs."""
        stack = self.stack(name)
        if stack is not None and stack["StackStatus"] == "CREATE_IN_PROGRESS":
            self.wait("stack-create-complete", name)
            stack = self.stack(name)
        if stack is None or stack["StackStatus"] not in STACK_READY:
            raise CampaignError(f"stack {name} isn't usable")
        return stack

    def stack(self, name: str) -> dict[str, Any] | None:
        output = self.find(
            "cloudformation",
            "describe-stacks",
            "--stack-name",
            name,
            missing=("does not exist",),
        )
        return None if output is None else json.loads(output)["Stacks"][0]

    def wait(self, state: str, name: str) -> None:
        self.call("cloudformation", "wait", state, "--stack-name", name)


def _dataset_parameters(plan: Plan, assignment: Assignment) -> dict[str, str]:
    return {
        "AdditionalDatasetPrefix": plan.datasets[assignment.additional_dataset].prefix
        if assignment.additional_dataset
        else "",
        "DatasetPrefix": plan.datasets[assignment.dataset].prefix,
    }


def validate_policies(aws: Aws, plan: Plan | None) -> None:
    """Validate the shared bucket alone at creation, or every policy before a launch."""
    common = {
        "AWS::AccountId": aws.account_id,
        "AWS::Partition": "aws",
        "AWS::Region": REGION,
    }
    if plan is None:
        _validate(aws, policies.render_policies(common, foundation_only=True))
        return
    # CloudFormation generates the exact ARN only after creation. Validate its shape
    # without creating a secret; the templates grant access by exact Ref, not prefix.
    secret = f"arn:aws:secretsmanager:{REGION}:{aws.account_id}:secret:dkbench-{plan.campaign_id}-db-preflight-ABCDEF"
    documents = []
    for assignment in plan.assignments:
        documents.extend(
            policies.render_policies(
                {
                    **common,
                    **_dataset_parameters(plan, assignment),
                    "CampaignId": plan.campaign_id,
                    "WorkerName": assignment.id,
                    "RemoteDbSecretArn": secret,
                    "Secret": secret,
                }
            )
        )
    _validate(aws, documents)


def _validate(aws: Aws, documents: Sequence[policies.Policy]) -> None:
    checked = set()
    for policy in documents:
        document = json.dumps(policy.document, sort_keys=True)
        key = (policy.policy_type, policy.resource_type, document)
        if key in checked:
            continue
        checked.add(key)
        args = ["--policy-type", policy.policy_type, "--policy-document", document]
        if policy.resource_type:
            args += ["--validate-policy-resource-type", policy.resource_type]
        findings = aws.json("accessanalyzer", "validate-policy", *args)["findings"]
        for finding in findings:
            typer.echo(
                f"{policy.name}: {finding['findingType']} {finding['issueCode']}: {finding['findingDetails']}",
                err=True,
            )
        if any(f["findingType"] in ("ERROR", "SECURITY_WARNING") for f in findings):
            raise CampaignError(f"IAM Access Analyzer rejects {policy.name}")
    if not checked:
        raise CampaignError("there is no IAM policy to validate")


def check_amis(aws: Aws, plan: Plan) -> None:
    for arch in sorted({a.architecture for a in plan.assignments}):
        ami = plan.identity["config"]["amis"][arch]
        images = aws.json("ec2", "describe-images", "--image-ids", ami)["Images"]
        if not (
            images
            and images[0]["OwnerId"] == UBUNTU_OWNER
            and images[0]["Architecture"] == arch
            and "ubuntu-noble-24.04" in images[0]["Name"]
        ):
            raise CampaignError(f"{ami} isn't Canonical's Ubuntu 24.04 for {arch}")


def _volumes(assignment: Assignment) -> dict[str, str]:
    return {
        "DataVolumeGiB": str(assignment.volume_gib - ROOT_VOLUME_GIB),
        "RootVolumeGiB": str(ROOT_VOLUME_GIB),
    }


def _machine_parameters(
    plan: Plan, assignment: Assignment, instance_type: str, max_runtime_minutes: int
) -> dict[str, str]:
    """What the worker and database stacks both take."""
    return _volumes(assignment) | {
        "AmiId": plan.identity["config"]["amis"][assignment.architecture],
        "AppKey": _inputs(plan.campaign_id) + "app.tar.gz",
        "AppSha256": plan.identity["archive_sha256"],
        "Architecture": assignment.architecture,
        "CampaignId": plan.campaign_id,
        "FoundationStack": FOUNDATION_STACK,
        "DeadlineEpoch": str(
            int(time.time()) + (max_runtime_minutes + GUARD_SLACK_MINUTES - 5) * 60
        ),
        "InstanceType": instance_type,
        "MaxRuntimeMinutes": str(max_runtime_minutes),
    }


def worker_parameters(
    plan: Plan, assignment: Assignment, database: dict[str, str]
) -> dict[str, str]:
    """``database`` holds the server stack's outputs, empty without one."""
    return _machine_parameters(
        plan, assignment, assignment.instance_type, assignment.max_runtime_minutes
    ) | {
        **_dataset_parameters(plan, assignment),
        "Commit": plan.identity["commit"],
        "Experiments": ",".join(assignment.experiments),
        "RemoteDbHost": database.get("PrivateIp", ""),
        "RemoteDbSecretArn": database.get("SecretArn", ""),
        "WorkerName": assignment.id,
    }


def database_parameters(plan: Plan, assignment: Assignment) -> dict[str, str]:
    return _machine_parameters(
        plan,
        assignment,
        assignment.server_instance_type,
        assignment.max_runtime_minutes + DATABASE_SETUP_MINUTES,
    )


@dataclass(frozen=True)
class _Progress:
    """What the stacks and S3 say about one assignment."""

    launch: dict[str, Any] | None
    stack: str | None
    status: dict[str, Any] | None

    def active(self, now: float) -> bool:
        """Whether to reserve a slot in addition to any instances EC2 still reports."""
        if self.stack in (
            "CREATE_FAILED",
            "DELETE_FAILED",
            "ROLLBACK_COMPLETE",
            "ROLLBACK_FAILED",
        ):
            return False
        if self.status and self.status.get("status") in ("failed", "succeeded"):
            return False
        # The next launcher can see the reservation before it sees the stack.
        if self.launch is not None:
            return now < self.launch["deadline"]
        return self.stack is not None

    @property
    def launched(self) -> bool:
        return bool(self.stack or self.launch or self.status)


def _progress(
    aws: Aws, campaign_id: str, assignment_id: str, stacks: dict[str, str]
) -> _Progress:
    results = f"{_results(campaign_id)}{assignment_id}/"
    return _Progress(
        launch=aws.get_json(results + "launch.json"),
        stack=stacks.get(assignment_id),
        status=aws.get_json(results + "status.json"),
    )


def _upload_inputs(aws: Aws, plan: Plan, launching: Sequence[Assignment]) -> None:
    """Pin the campaign before checking its datasets, so deletion cannot race launch."""
    prefix = _inputs(plan.campaign_id)
    identity = aws.get_json(prefix + "campaign.json")
    if identity is None:
        aws.put_json(prefix + "campaign.json", plan.identity)
    elif identity != plan.identity:
        raise CampaignError(f"{plan.campaign_id} was staged with another identity")
    for name in sorted({key for a in launching for key in a.datasets}):
        plan.datasets[name].verify(aws)
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "app.tar.gz"
        _archive(plan.identity["commit"], archive)
        check_secrets(archive)
        transfer.put(
            aws, prefix + archive.name, archive, plan.identity["archive_sha256"]
        )


def _ensure_guard(aws: Aws, campaign_id: str) -> None:
    name = stack_name(campaign_id, "guard")
    if aws.stack(name) is None:
        aws.create_stack(name, "guard.yaml", {"CampaignId": campaign_id}, campaign_id)
        aws.wait("stack-create-complete", name)
    guard = aws.ready_stack(name)
    if {"Key": TAG, "Value": campaign_id} not in guard.get("Tags", []):
        raise CampaignError(f"{name} is not this campaign's guard")


def _start_database(
    aws: Aws, plan: Plan, assignment: Assignment, *, exists: bool
) -> dict[str, str]:
    """Create the database server anew, and return its outputs once PostgreSQL is ready."""
    if exists:
        aws.delete_stacks(plan.campaign_id, ["db"])
    name = stack_name(plan.campaign_id, "db")
    aws.create_stack(
        name,
        "database.yaml",
        database_parameters(plan, assignment),
        plan.campaign_id,
    )
    aws.wait("stack-create-complete", name)
    stack = aws.ready_stack(name)
    return {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}


def _instances(aws: Aws, campaign_id: str) -> dict[str, str]:
    """Count live resources even after a worker reports success or misses its deadline."""
    reservations = aws.json(
        "ec2",
        "describe-instances",
        "--filters",
        f"Name=tag:{TAG},Values={campaign_id}",
        "Name=instance-state-name,Values=pending,running,shutting-down,stopping,stopped",
    )["Reservations"]
    return {
        instance["InstanceId"]: next(
            (t["Value"] for t in instance.get("Tags", []) if t["Key"] == "Name"), ""
        )
        for reservation in reservations
        for instance in reservation["Instances"]
    }


def launch(
    aws: Aws,
    plan: Plan,
    *,
    approve_plan: str,
    max_instance_hours: float,
    max_instances: int,
    max_volume_gib: int,
    pricing_report: Path,
    retry: Sequence[str] = (),
    reviewed_commit: str,
) -> dict[str, Any]:
    """Launch the plan's machines, up to the concurrency limit, skipping those already launched."""
    if aws.account_id != plan.account_id:
        raise CampaignError("The plan is for another sandbox account")
    if reviewed_commit != plan.identity["commit"]:
        raise CampaignError(
            f"HEAD is {plan.identity['commit']}, not the reviewed commit"
        )
    if _git("status", "--porcelain"):
        raise CampaignError("the checkout isn't clean")
    if approve_plan != plan.digest:
        raise CampaignError(f"approve the plan with its digest, {plan.digest}")
    approved = {
        "instance_hours": max_instance_hours,
        "instances": max_instances,
        "volume_gib": max_volume_gib,
    }
    for name, value in plan.ceilings.items():
        if not value <= approved[name]:
            raise CampaignError(
                f"the plan allows {value} {name}, over {approved[name]}"
            )
    if plan.identity["campaign"] == "c1" and retry:
        raise CampaignError("C1 allows one attempt; retry is outside its budget")
    if unknown := set(retry) - {a.id for a in plan.assignments}:
        raise CampaignError(f"can't retry unselected assignments: {sorted(unknown)}")
    pricing = price(pricing_report, plan)
    typer.echo(json.dumps({"pricing": pricing}, indent=2), err=True)
    if pricing["not_covered"]:
        raise CampaignError(
            "Price the plan's EC2, EBS and public IPv4 usage ceilings before launch"
        )

    if plan.identity["campaign"] == "c1" and not 0 < pricing["high_total_usd"] <= 1.31:
        raise CampaignError(
            "C1 requires a positive estimate within the $1.31 high budget"
        )

    aws.check_account()
    check_amis(aws, plan)
    validate_policies(aws, plan)

    _foundation(aws)
    # All phases share the same slots. Take the snapshot only after claiming them.
    with store.claim(aws, _campaign_lock_key(plan.campaign_id)):
        return _launch_locked(aws, plan, pricing, retry)


def _launch_locked(
    aws: Aws, plan: Plan, pricing: dict[str, Any], retry: Sequence[str]
) -> dict[str, Any]:
    stacks = aws.campaign_stacks(plan.campaign_id)
    now = time.time()
    config = plan.identity["config"]
    progress = {
        a.id: _progress(aws, plan.campaign_id, a.id, stacks)
        for a in assignments(config, server=plan.identity["server"])
    }
    live = _instances(aws, plan.campaign_id)
    # A newly requested stack may not have an instance yet. Reserve its slot too.
    starting = sum(
        p.active(now) and stack_name(plan.campaign_id, key) not in live.values()
        for key, p in progress.items()
    )
    slots = config["max_concurrent_hosts"] - len(live) - starting
    launching: list[Assignment] = []
    skipped: dict[str, str] = {}
    for assignment in plan.assignments:
        state = progress[assignment.id]
        if assignment.id in retry and (
            state.active(now)
            or stack_name(plan.campaign_id, assignment.id) in live.values()
        ):
            raise CampaignError(f"{assignment.id} is still running")
        if assignment.id not in retry and state.launched:
            skipped[assignment.id] = "already launched"
        elif len(assignment.machines) > slots:
            skipped[assignment.id] = "concurrency limit; run again later"
        else:
            launching.append(assignment)
            slots -= len(assignment.machines)
    if not launching:
        return {"launched": [], "pricing": pricing, "skipped": skipped}

    _upload_inputs(aws, plan, launching)
    _ensure_guard(aws, plan.campaign_id)
    for assignment in launching:
        results = f"{_results(plan.campaign_id)}{assignment.id}/"
        if progress[assignment.id].stack is not None:
            aws.delete_stacks(plan.campaign_id, [assignment.id])
        if assignment.id in retry:
            # Run ids start over, so what the earlier attempt uploaded would mix with this one's.
            aws.call("s3", "rm", f"s3://{aws.bucket}/{results}", "--recursive")
        database = (
            _start_database(aws, plan, assignment, exists="db" in stacks)
            if assignment.server_instance_type
            else {}
        )
        parameters = worker_parameters(plan, assignment, database)
        # Reserve before submitting, so interruption cannot hide a pending worker.
        reservation = results + "launch.json"
        aws.put_json(
            reservation,
            {"deadline": time.time() + assignment.max_runtime_minutes * 60},
        )
        try:
            aws.create_stack(
                stack_name(plan.campaign_id, assignment.id),
                "worker.yaml",
                parameters,
                plan.campaign_id,
            )
        except _StackRejected:
            # Only this assignment uses the server created above. A timeout is
            # not a rejection: the worker might already be using both resources.
            try:
                aws.call("s3", "rm", f"s3://{aws.bucket}/{reservation}")
            finally:
                if assignment.server_instance_type:
                    aws.delete_stacks(plan.campaign_id, ["db"])
            raise
    return {
        "launched": [a.id for a in launching],
        "pricing": pricing,
        "skipped": skipped,
    }


def _keys(aws: Aws, prefix: str) -> list[str]:
    """Keys under a prefix, relative to it."""
    output = aws.find(
        "s3api",
        "list-objects-v2",
        "--bucket",
        aws.bucket,
        "--prefix",
        prefix,
        missing=("NoSuchBucket",),
    )
    listing = json.loads(output) if output and output.strip() else {}
    return [o["Key"].removeprefix(prefix) for o in listing.get("Contents", [])]


def status(aws: Aws, campaign_id: str) -> dict[str, Any]:
    aws.check_account()
    stacks = aws.campaign_stacks(campaign_id)
    keys = _keys(aws, _results(campaign_id))
    live = _instances(aws, campaign_id)
    ids = {key.split("/")[0] for key in keys} | stacks.keys()
    now = time.time()
    report = {}
    for assignment_id in sorted(ids - {"database", "db", "guard"}):
        progress = _progress(aws, campaign_id, assignment_id, stacks)
        report[assignment_id] = {
            "active": progress.active(now)
            or stack_name(campaign_id, assignment_id) in live.values(),
            "results": sum(
                key.startswith(f"{assignment_id}/") and key.endswith("/result.json")
                for key in keys
            ),
            "stack": progress.stack,
            "status": progress.status,
        }
    return {
        "assignments": report,
        "campaign_id": campaign_id,
        "database_stack": stacks.get("db"),
        "guard_stack": stacks.get("guard"),
        "instances": live,
    }


def collect(aws: Aws, campaign_id: str, output: Path) -> None:
    """Download the results and the campaign identity."""
    aws.check_account()
    output.mkdir(parents=True, exist_ok=False)
    aws.call(
        "s3",
        "sync",
        f"s3://{aws.bucket}/{_results(campaign_id)}",
        str(output),
        "--only-show-errors",
    )
    identity = aws.get_json(_inputs(campaign_id) + "campaign.json")
    if identity is not None:  # Inputs expire before results do.
        output.mkdir(parents=True, exist_ok=True)
        (output / "campaign.json").write_text(json.dumps(identity, indent=2) + "\n")


def destroy(aws: Aws, campaign_id: str) -> list[str]:
    """Delete this campaign's stacks and objects, then return whatever of it is left.

    The foundation stack and its bucket are shared between campaigns and stay.
    """
    aws.check_account()
    with store.claim(aws, _campaign_lock_key(campaign_id)):
        return _destroy_locked(aws, campaign_id)


def _destroy_locked(aws: Aws, campaign_id: str) -> list[str]:
    stacks = aws.campaign_stacks(campaign_id)
    # Workers and the database import the guard's export, so the guard goes last.
    aws.delete_stacks(campaign_id, sorted(stacks.keys() - {"guard"}))
    if "guard" in stacks:
        aws.delete_stacks(campaign_id, ["guard"])

    prefixes = (_inputs(campaign_id), _results(campaign_id))
    for prefix in prefixes:
        if _keys(aws, prefix):
            aws.call(
                "s3",
                "rm",
                f"s3://{aws.bucket}/{prefix}",
                "--recursive",
                "--only-show-errors",
            )

    orphans = [f"stack {part}" for part in aws.campaign_stacks(campaign_id)]
    orphans += [f"objects under {prefix}" for prefix in prefixes if _keys(aws, prefix)]
    tagged = f"Name=tag:{TAG},Values={campaign_id}"
    orphans += [
        f"instance {instance_id}" for instance_id in _instances(aws, campaign_id)
    ]
    volumes = aws.json("ec2", "describe-volumes", "--filters", tagged)["Volumes"]
    orphans += [f"volume {v['VolumeId']}" for v in volumes]
    return orphans


def _owner(aws: Aws, foundation: dict[str, Any]) -> None:
    if foundation.get("RoleARN") != aws.execution_role or {
        "Key": PURPOSE_TAG,
        "Value": "benchmark",
    } not in foundation.get("Tags", []):
        raise CampaignError(
            "the foundation doesn't belong to the benchmark execution role"
        )


def _foundation(aws: Aws) -> None:
    stack = aws.ready_stack(FOUNDATION_STACK)
    _owner(aws, stack)
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    if outputs.get("DatasetBucket") != aws.bucket:
        raise CampaignError("the foundation lacks the protected dataset bucket")


def create_foundation(aws: Aws) -> None:
    aws.check_account()
    validate_policies(aws, None)
    if aws.stack(FOUNDATION_STACK) is None:
        aws.create_stack(FOUNDATION_STACK, "foundation.yaml", {})
        aws.wait("stack-create-complete", FOUNDATION_STACK)
    _foundation(aws)


def destroy_foundation(aws: Aws, confirm_destroy: str) -> None:
    """Never empty the shared bucket on behalf of a campaign."""
    if confirm_destroy != FOUNDATION_STACK:
        raise CampaignError(f"confirm with --confirm-destroy {FOUNDATION_STACK}")
    aws.check_account()
    foundation = aws.stack(FOUNDATION_STACK)
    if foundation is None:
        return
    _owner(aws, foundation)
    if remaining := sorted(set(aws.benchmark_stacks()) - {FOUNDATION_STACK}):
        raise CampaignError(f"remove benchmark stacks first: {', '.join(remaining)}")
    for operation, field in (
        ("list-objects-v2", "Contents"),
        ("list-multipart-uploads", "Uploads"),
    ):
        listing = aws.find(
            "s3api",
            operation,
            "--bucket",
            aws.bucket,
            "--expected-bucket-owner",
            aws.account_id,
            "--max-items",
            "1",
            "--page-size",
            "1",
            missing=("NoSuchBucket",),
        )
        if listing is not None and json.loads(listing).get(field):
            raise CampaignError(
                "the benchmark bucket still has objects or unfinished uploads"
            )
    aws.delete_stack(FOUNDATION_STACK)
    aws.wait("stack-delete-complete", FOUNDATION_STACK)


app = typer.Typer(
    add_completion=False,
    help="Run the performance study on disposable AWS machines.",
)

Name = Annotated[str, typer.Argument(help="c1, gzip, pilot or full.")]
AccountId = Annotated[str, typer.Option(help="The sandbox account id.")]
CampaignId = Annotated[str, typer.Option(help="The id that plan and run print.")]
Datasets = Annotated[
    list[str],
    typer.Option(help="NAME=DIR containing a cached subset.json; repeatable."),
]
Phase = Annotated[str | None, typer.Option(help="Only this phase.")]
PricingReport = Annotated[
    Path | None,
    typer.Option(help="Approved Pricing Calculator report (render_report.py JSON)."),
]
Profile = Annotated[
    str,
    typer.Option(
        help="Sandbox AWS CLI profile with the DiscogskitBenchmark permission set."
    ),
]
Server = Annotated[
    bool, typer.Option(help="Include the separate PostgreSQL server, if configured.")
]


def _plan(
    name: str, account_id: str, dataset: list[str], phase: str | None, server: bool
) -> Plan:
    pairs = [item.partition("=") for item in dataset]
    if any(not (key and value) for key, _, value in pairs):
        raise CampaignError("--dataset takes NAME=DIR")
    dataset_dirs = {key: Path(value) for key, _, value in pairs}
    if len(dataset_dirs) != len(pairs):
        raise CampaignError("--dataset takes each NAME once")
    return build_plan(
        name,
        account_id=account_id,
        dataset_dirs=dataset_dirs,
        phase=phase,
        server=server,
    )


def _check_id(name: str, campaign_id: str) -> str:
    load_config(name)
    if not re.fullmatch(rf"{name}-[0-9a-f]{{12}}", campaign_id):
        raise CampaignError(f"{campaign_id!r} isn't a {name} campaign id")
    return campaign_id


def _exit_on_error(action: Callable[[], None]) -> None:
    try:
        action()
    except (
        CampaignError,
        EOFError,
        ExpatError,
        KeyError,
        OSError,
        ValueError,
        subprocess.CalledProcessError,
    ) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from None


def _print(value: dict[str, Any]) -> None:
    typer.echo(json.dumps(value, indent=2))


dataset_app = typer.Typer(help="Manage reusable benchmark inputs in the sandbox.")
app.add_typer(dataset_app, name="dataset")
Identity = Annotated[str, typer.Argument(help="Full SHA-256 dataset ID.")]


def _dataset_action(
    profile: str, account_id: str, action: Callable[[Aws], dict[str, Any]]
) -> None:
    def run() -> None:
        aws = Aws(profile, account_id)
        aws.check_account()
        _foundation(aws)
        _print(action(aws))

    _exit_on_error(run)


@app.command("create-foundation")
def create_foundation_command(profile: Profile, account_id: AccountId) -> None:
    """Create the shared network and private bucket, without starting any machines."""
    _exit_on_error(lambda: create_foundation(Aws(profile, account_id)))
    typer.echo(f"{FOUNDATION_STACK} is ready.")


@dataset_app.command("publish")
def publish_command(source: Path, profile: Profile, account_id: AccountId) -> None:
    """Verify a prepared dataset and publish missing objects, manifest last."""
    _dataset_action(
        profile, account_id, lambda aws: store.publish(aws, source).describe()
    )


@dataset_app.command("list")
def list_command(profile: Profile, account_id: AccountId) -> None:
    """List published dataset IDs, prefixes and compressed sizes."""
    _dataset_action(profile, account_id, lambda aws: {"datasets": store.catalog(aws)})


@dataset_app.command("inspect")
def inspect_command(
    identity: Identity, profile: Profile, account_id: AccountId
) -> None:
    """Show the exact manifest, including provenance and checksums."""
    _dataset_action(
        profile, account_id, lambda aws: store.lookup(aws, identity).manifest
    )


@dataset_app.command("fetch")
def fetch_command(
    identity: Identity,
    output: Path,
    profile: Profile,
    account_id: AccountId,
    manifest_only: bool = False,
) -> None:
    """Fetch into a new directory. Use --manifest-only for offline planning."""
    _dataset_action(
        profile,
        account_id,
        lambda aws: store.fetch(
            aws, identity, output, manifest_only=manifest_only
        ).describe(),
    )


@dataset_app.command("delete")
def delete_command(
    identity: Identity,
    profile: Profile,
    account_id: AccountId,
    confirm_delete: Annotated[str, typer.Option(help="The full dataset ID again.")],
) -> None:
    """Remove a published dataset only after all referencing campaigns are destroyed."""

    def action(aws: Aws) -> dict[str, Any]:
        store.delete(aws, identity, confirm_delete)
        return {"deleted": identity}

    _dataset_action(profile, account_id, action)


@dataset_app.command("prune")
def prune_command(profile: Profile, account_id: AccountId, apply: bool = False) -> None:
    """Preview abandoned datasets older than seven days. Use --apply to delete."""
    _dataset_action(
        profile,
        account_id,
        lambda aws: {
            "deleted" if apply else "candidates": store.prune(aws, apply=apply)
        },
    )


@app.command("plan")
def plan_command(
    name: Name,
    account_id: AccountId,
    dataset: Datasets,
    phase: Phase = None,
    pricing_report: PricingReport = None,
    server: Server = True,
) -> None:
    """Print the campaign id, machines, runs, ceilings and plan digest. Offline."""

    def action() -> None:
        plan = _plan(name, account_id, dataset, phase, server)
        report = plan.report()
        if pricing_report is not None:
            report["pricing"] = price(pricing_report, plan)
        _print(report)

    _exit_on_error(action)


@app.command("run")
def run_command(
    name: Name,
    account_id: AccountId,
    dataset: Datasets,
    profile: Profile,
    reviewed_commit: Annotated[
        str, typer.Option(help="The full id of the reviewed commit, which is HEAD.")
    ],
    approve_plan: Annotated[str, typer.Option(help="The plan digest from plan.")],
    max_instances: Annotated[int, typer.Option(help="Machines you accept.")],
    max_instance_hours: Annotated[
        float, typer.Option(help="Machine-hours you accept, at the time limits.")
    ],
    max_volume_gib: Annotated[
        int, typer.Option(help="EBS GiB you accept, over all machines.")
    ],
    pricing_report: Annotated[
        Path,
        typer.Option(
            help="Approved Pricing Calculator report (render_report.py JSON)."
        ),
    ],
    phase: Phase = None,
    retry: Annotated[
        list[str] | None,
        typer.Option(
            help="Relaunch this finished or expired assignment, discarding its results."
        ),
    ] = None,
    server: Server = True,
) -> None:
    """Launch the planned machines; run again to resume or to launch what the concurrency limit deferred."""
    _exit_on_error(
        lambda: _print(
            launch(
                Aws(profile, account_id),
                _plan(name, account_id, dataset, phase, server),
                approve_plan=approve_plan,
                max_instance_hours=max_instance_hours,
                max_instances=max_instances,
                max_volume_gib=max_volume_gib,
                pricing_report=pricing_report,
                retry=retry or (),
                reviewed_commit=reviewed_commit,
            )
        )
    )


@app.command("status")
def status_command(
    name: Name, campaign_id: CampaignId, profile: Profile, account_id: AccountId
) -> None:
    """Show each machine's stack, progress and result count."""
    _exit_on_error(
        lambda: _print(status(Aws(profile, account_id), _check_id(name, campaign_id)))
    )


@app.command("collect")
def collect_command(
    name: Name,
    campaign_id: CampaignId,
    profile: Profile,
    account_id: AccountId,
    output: Annotated[Path, typer.Option(help="Directory for the results.")],
) -> None:
    """Download the results so far."""
    _exit_on_error(
        lambda: collect(Aws(profile, account_id), _check_id(name, campaign_id), output)
    )


@app.command("destroy")
def destroy_command(
    name: Name,
    campaign_id: CampaignId,
    profile: Profile,
    account_id: AccountId,
    confirm_destroy: Annotated[
        str, typer.Option(help="The campaign id again; uncollected results are lost.")
    ],
) -> None:
    """Delete the campaign's stacks and objects, and report what is left."""

    def action() -> None:
        _check_id(name, campaign_id)
        if confirm_destroy != campaign_id:
            raise CampaignError(f"confirm with --confirm-destroy {campaign_id}")
        if orphans := destroy(Aws(profile, account_id), campaign_id):
            raise CampaignError(f"still there: {', '.join(orphans)}")
        typer.echo(
            f"Nothing of {campaign_id} remains; {FOUNDATION_STACK} and its bucket stay."
        )

    _exit_on_error(action)


@app.command("destroy-foundation")
def destroy_foundation_command(
    profile: Profile,
    account_id: AccountId,
    confirm_destroy: Annotated[
        str, typer.Option(help="Type dkbench-foundation to confirm.")
    ],
) -> None:
    """Remove the shared network and empty bucket after the last campaign."""
    _exit_on_error(
        lambda: destroy_foundation(Aws(profile, account_id), confirm_destroy)
    )
    typer.echo(f"{FOUNDATION_STACK} is absent.")


if __name__ == "__main__":
    app()
