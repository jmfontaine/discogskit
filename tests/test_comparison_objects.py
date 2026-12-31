"""Keep missing, extra or weakened database objects from passing a comparison."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from benchmarks.harness.comparison import adapters, fixtures, objects, postgres


class _Database:
    def __init__(self, observed: dict[str, Any]) -> None:
        self.observed = observed

    def query(self, statement: str) -> str:
        return json.dumps(self.observed)


def _inspect(
    observed: dict[str, Any], *, profile: str, tool: str = "discogskit-main"
) -> dict[str, Any]:
    plan = adapters.Plan(
        inputs=fixtures.inputs("labels"),
        profile=profile,
        stages=(),
        tool=tool,
        workload="labels",
    )
    return objects.inspect(plan, cast(postgres.Database, _Database(observed)))


def _index(table: str, column: str, *, primary: bool = False) -> dict[str, Any]:
    return {
        "table": table,
        "name": f"{table}_{column}",
        "method": "btree",
        "primary": primary,
        "unique": primary,
        "valid": True,
        "immediate": True,
        "partial": False,
        "key_columns": 1,
        "columns": [column],
    }


def _labels(*, persistence: str = "p", foreign_key: bool = False) -> dict[str, Any]:
    key = {
        "table": "label_sublabels",
        "name": "label_sublabels_label_id_fkey",
        "target_table": "labels",
        "validated": True,
        "enforced": True,
        "deferrable": False,
        "on_update": "a",
        "on_delete": "a",
        "match": "s",
        "columns": ["label_id"],
        "target_columns": ["id"],
    }
    return {
        "tables": [
            {"table": table, "kind": "r", "persistence": persistence}
            for table in ("labels", "label_sublabels")
        ],
        "indexes": [
            _index("labels", "id", primary=True),
            _index("label_sublabels", "label_id"),
        ],
        "foreign_keys": [key] if foreign_key else [],
    }


@pytest.mark.parametrize(
    ("profile", "persistence", "foreign_key"),
    [("standard", "p", False), ("unlogged", "u", False), ("foreign-keys", "p", True)],
)
def test_exact_objects_are_valid(
    profile: str, persistence: str, foreign_key: bool
) -> None:
    observed = _labels(persistence=persistence, foreign_key=foreign_key)
    result = _inspect(observed, profile=profile)
    assert result["differences"] == []
    assert result["valid"]


@pytest.mark.parametrize(
    ("section", "position", "change", "expected"),
    [
        (
            "indexes",
            1,
            {"columns": ["id"]},
            [
                "missing index label_sublabels(label_id)",
                "unexpected index label_sublabels(id)",
            ],
        ),
        (
            "indexes",
            1,
            {"valid": False},
            [
                "missing index label_sublabels(label_id)",
                "unexpected index label_sublabels(label_id) not valid",
            ],
        ),
        (
            "indexes",
            1,
            {"columns": ["label_id", "name"]},
            [
                "missing index label_sublabels(label_id)",
                "unexpected index label_sublabels(label_id) include (name)",
            ],
        ),
        (
            "foreign_keys",
            0,
            {"validated": False},
            [
                "missing foreign key label_sublabels(label_id) -> labels(id)",
                "unexpected foreign key label_sublabels(label_id) -> labels(id) not validated",
            ],
        ),
        (
            "foreign_keys",
            0,
            {"target_table": "old.labels"},
            [
                "missing foreign key label_sublabels(label_id) -> labels(id)",
                "unexpected foreign key label_sublabels(label_id) -> old.labels(id)",
            ],
        ),
        (
            "tables",
            1,
            {"persistence": "u"},
            [
                "missing logged table label_sublabels",
                "unexpected unlogged table label_sublabels",
            ],
        ),
    ],
)
def test_weakened_object_is_reported(
    section: str, position: int, change: dict[str, Any], expected: list[str]
) -> None:
    observed = _labels(foreign_key=True)
    observed[section][position].update(change)
    result = _inspect(observed, profile="foreign-keys")
    assert result["differences"] == expected
    assert not result["valid"]


def test_duplicate_index_and_unselected_foreign_key_are_reported() -> None:
    observed = _labels(foreign_key=True)
    observed["indexes"].append(_index("label_sublabels", "label_id"))
    assert _inspect(observed, profile="standard")["differences"] == [
        "unexpected foreign key label_sublabels(label_id) -> labels(id)",
        "unexpected index label_sublabels(label_id)",
    ]


@pytest.mark.parametrize("profile", ["standard", "foreign-keys"])
def test_xml2db_requires_the_whole_upstream_schema(profile: str) -> None:
    empty: dict[str, Any] = {"tables": [], "indexes": [], "foreign_keys": []}
    differences = _inspect(empty, profile=profile, tool="xml2db-dotnet")["differences"]
    # A labels load still runs the scripts for every entity.
    assert "missing logged table artist_group" in differences
    assert "missing primary key release_company(id)" in differences
    assert "missing index release_track(parent)" in differences
    assert (
        "missing foreign key release_company(company_id) -> label(id)" in differences
    ) == (profile == "foreign-keys")


def test_read_failure_does_not_expose_the_client_message() -> None:
    class Failing:
        def query(self, statement: str) -> str:
            raise RuntimeError("connection to socket /private/tmp/secret failed")

    plan = adapters.Plan(
        inputs=fixtures.inputs("labels"),
        profile="standard",
        stages=(),
        tool="discogskit-main",
        workload="labels",
    )
    with pytest.raises(adapters.VerificationError) as caught:
        objects.inspect(plan, cast(postgres.Database, Failing()))
    assert str(caught.value) == "Cannot read native database objects"
    assert caught.value.__suppress_context__
