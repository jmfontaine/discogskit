"""A successful process alone must never qualify incomplete data."""

from pathlib import Path
from typing import Any

import pytest

from benchmarks.harness import results
from benchmarks.harness.comparison import qualification
from benchmarks.harness.comparison.evidence import Evidence


@pytest.mark.parametrize(
    ("wanted", "found", "missing"),
    [
        ([(1, "A"), (1, "A")], [(1, "A")], 1),
        ([(1, "A"), (2, "B")], [(1, "B"), (2, "A")], 2),
        ([(1, "")], [(1, None)], 1),
        ([(1, True)], [(1, 1)], 1),
        ([(1, ["A", "B"])], [(1, ["B", "A"])], 1),
    ],
)
def test_native_projections_do_not_hide_loss(
    wanted: list[tuple[Any, ...]], found: list[tuple[Any, ...]], missing: int
) -> None:
    evidence = Evidence()
    evidence.check(
        "items",
        wanted,
        found,
        core=True,
        difference="partial",
        reason="Different representation",
    )
    assert evidence.fields["items"]["status"] == "incorrect"
    assert evidence.fields["items"]["missing"] == missing


def test_order_independent_collections_retain_multiplicity() -> None:
    evidence = Evidence()
    expected = [(1, "x"), (1, "y"), (1, "x")]
    evidence.check("genres", expected, reversed(expected))
    assert evidence.fields["genres"]["status"] == "preserved"
    evidence.check("styles", [], [])
    assert evidence.fields["styles"]["status"] == "unverified"


def test_corrupt_inputs_must_be_rejected_not_crash_or_succeed(tmp_path: Path) -> None:
    case = {"corpus": "truncated-gzip", "stage": "load", "status": "execution-error"}
    log = tmp_path / "load.log"
    stages = {"load": {"returncode": 1}}
    log.write_text("Error: invalid input syntax for type integer")
    assert qualification.assess(case, stages, tmp_path) == "execution-error"
    log.write_text("Invalid gzip: truncated")
    assert qualification.assess(case, stages, tmp_path) == "rejected"
    stages["load"]["returncode"] = -9
    assert qualification.assess(case, stages, tmp_path) == "crash"
    case["status"] = "completed"
    assert qualification.assess(case, stages, tmp_path) == "incorrect"


def test_database_input_error_and_unhandled_exporter_exception_are_distinct(
    tmp_path: Path,
) -> None:
    case = {"corpus": "overflow-number", "stage": "import", "status": "execution-error"}
    detail = 'Traceback (most recent call last):\npsycopg2.errors.NumericValueOutOfRange: value "2147483648" is out of range for type integer'
    (tmp_path / "import.log").write_text(detail)
    assert (
        qualification.assess(case, {"import": {"returncode": 1}}, tmp_path)
        == "rejected"
    )
    case.update(stage="export", corpus="malformed-xml")
    (tmp_path / "export.log").write_text(
        "Traceback (most recent call last):\nValueError: malformed artists XML"
    )
    assert (
        qualification.assess(case, {"export": {"returncode": 1}}, tmp_path) == "crash"
    )


def test_database_rejection_identifies_the_failed_column(tmp_path: Path) -> None:
    case = {"corpus": "real", "stage": "import", "status": "execution-error"}
    (tmp_path / "import.log").write_text(
        "Traceback (most recent call last):\npsycopg2.errors.NotNullViolation: null value in column "
        '"company_id" of relation "release_company" violates not-null constraint\nDETAIL: private value'
    )
    assert (
        qualification.assess(case, {"import": {"returncode": 1}}, tmp_path)
        == "rejected"
    )
    assert case["rejection"] == "NOT NULL: release_company.company_id"


def test_invalid_archive_acceptance_excludes_only_the_affected_profile(
    tmp_path: Path,
) -> None:
    base = {
        "tool": "discogskit-main",
        "profile": "standard",
        "workload": "releases",
        "status": "completed",
        "assessment": "pass",
        "corpus": "ordinary",
    }
    run = {
        "status": "completed",
        "abort": None,
        "cases": [
            base | {"id": "1"},
            base | {"id": "2", "corpus": "duplicate-id", "assessment": "incorrect"},
            base | {"id": "3", "profile": "unlogged"},
            base
            | {
                "id": "4",
                "workload": "artists",
                "assessment": "incorrect",
                "core_mismatch": True,
            },
        ],
    }
    assert not qualification.report(tmp_path, run)
    groups = results.read(tmp_path / "qualification.json")["groups"]
    assert [g["eligibility"] for g in groups] == [
        "reference only",
        "qualified",
        "disqualified",
    ]
    run["abort"] = {"status": "timeout"}
    assert not qualification.report(tmp_path, run)
    assert all(
        g["eligibility"] == "disqualified"
        for g in results.read(tmp_path / "qualification.json")["groups"]
    )
