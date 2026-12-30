"""The IAM policy documents of the CloudFormation templates, rendered for IAM Access Analyzer before any deployment.

``render_policies`` resolves ``Ref`` and ``Fn::Sub`` over the given stack parameters and pseudo parameters
and the worker's optional second dataset resource. Any other intrinsic in a
policy document raises, so no policy goes unvalidated. Each result maps to one
``accessanalyzer validate-policy`` call.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

_TEMPLATES = Path(__file__).parent / "templates"
# ${Name}, but not the ${!Literal} escape.
_PLACEHOLDER = re.compile(r"\$\{([^!}][^}]*)\}")


@dataclass(frozen=True)
class Policy:
    """One ``validate-policy`` input; ``resource_type`` is its ``--validate-policy-resource-type``, if any."""

    name: str
    policy_type: str
    document: dict[str, Any]
    resource_type: str | None = None


class _Loader(yaml.SafeLoader):
    """Reads CloudFormation's short form intrinsics (``!Ref``, ``!Sub``) as their long form."""


def _intrinsic(loader: _Loader, suffix: str, node: yaml.Node) -> dict[str, Any]:
    if isinstance(node, yaml.ScalarNode):
        value: object = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        assert isinstance(node, yaml.MappingNode), "YAML has three node kinds"
        value = loader.construct_mapping(node, deep=True)
    return {suffix if suffix == "Ref" else f"Fn::{suffix}": value}


_Loader.add_multi_constructor("!", _intrinsic)


def render_policies(
    parameters: Mapping[str, str], *, foundation_only: bool = False
) -> list[Policy]:
    """Every identity, trust and bucket policy of the templates, with ``parameters`` substituted."""
    policies: list[Policy] = []
    for path in sorted(
        _TEMPLATES.glob("foundation.yaml" if foundation_only else "*.yaml")
    ):
        # A SafeLoader subclass: it builds plain data only.
        template = yaml.load(path.read_text(), Loader=_Loader)
        if path.name == "worker.yaml":
            # _resolve evaluates only this exact conditional. Refuse to validate
            # a different policy from the one CloudFormation would deploy.
            conditions = template.get("Conditions")
            if not isinstance(conditions, dict) or conditions.get(
                "UsesAdditionalDataset"
            ) != {
                "Fn::Not": [{"Fn::Equals": [{"Ref": "AdditionalDatasetPrefix"}, ""]}]
            }:
                raise ValueError(
                    "worker.yaml: missing or unsupported UsesAdditionalDataset condition"
                )
        for logical_id, resource in template["Resources"].items():
            name = f"{path.stem}/{logical_id}"
            properties = resource.get("Properties", {})
            if resource["Type"] == "AWS::IAM::Role":
                policies.append(
                    Policy(
                        f"{name}/trust",
                        "RESOURCE_POLICY",
                        _resolve(properties["AssumeRolePolicyDocument"], parameters),
                        "AWS::IAM::AssumeRolePolicyDocument",
                    )
                )
                policies.extend(
                    Policy(
                        f"{name}/{inline['PolicyName']}",
                        "IDENTITY_POLICY",
                        _resolve(inline["PolicyDocument"], parameters),
                    )
                    for inline in properties.get("Policies", ())
                )
            elif resource["Type"] == "AWS::IAM::Policy":
                policies.append(
                    Policy(
                        name,
                        "IDENTITY_POLICY",
                        _resolve(properties["PolicyDocument"], parameters),
                    )
                )
            elif resource["Type"] == "AWS::S3::BucketPolicy":
                policies.append(
                    Policy(
                        name,
                        "RESOURCE_POLICY",
                        _resolve(properties["PolicyDocument"], parameters),
                        "AWS::S3::Bucket",
                    )
                )
            elif resource["Type"].startswith("AWS::IAM::") and resource["Type"] != (
                "AWS::IAM::InstanceProfile"
            ):
                raise ValueError(f"{name}: unhandled IAM resource {resource['Type']}")
    return policies


def _resolve(node: Any, parameters: Mapping[str, str]) -> Any:
    if isinstance(node, list):
        results = []
        for item in node:
            # Only support the worker's conditional list entry, not arbitrary
            # CloudFormation expressions. An empty prefix must never become /*.
            match item:
                case {
                    "Fn::If": [
                        "UsesAdditionalDataset",
                        resource,
                        {"Ref": "AWS::NoValue"},
                    ]
                }:
                    if not _parameter("AdditionalDatasetPrefix", parameters):
                        continue
                    item = resource
            results.append(_resolve(item, parameters))
        return results
    if not isinstance(node, dict):
        return node
    if len(node) == 1:
        [(key, value)] = node.items()
        if key == "Ref":
            return _parameter(value, parameters)
        if key == "Fn::Sub" and isinstance(value, str):
            return _PLACEHOLDER.sub(
                lambda match: _parameter(match[1], parameters), value
            ).replace("${!", "${")
        if key.startswith("Fn::"):
            raise ValueError(f"Unsupported intrinsic in a policy document: {key}")
    return {key: _resolve(value, parameters) for key, value in node.items()}


def _parameter(name: str, parameters: Mapping[str, str]) -> str:
    try:
        return parameters[name]
    except KeyError:
        raise ValueError(f"Missing template parameter: {name}") from None
