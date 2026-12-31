"""Keep catalog comparisons from excusing lost or changed facts as known differences."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from typing import Any

from benchmarks.harness.comparison import catalog_facts
from benchmarks.harness.comparison.evidence import Evidence, Rows


def _statuses(entity: str, xml: str, tables: Rows, tool: str) -> dict[str, str]:
    evidence = Evidence()
    catalog_facts.check(
        entity,
        list(ET.fromstring(f"<{entity}>{xml}</{entity}>")),
        tables,
        tool,
        evidence,
    )
    return {field: result["status"] for field, result in evidence.fields.items()}


_ARTIST = (
    "<artist><id>1</id><name>River</name><realname> Ann </realname><urls/>"
    '<aliases><name id="2">Brook</name><name id="2">Brook</name></aliases></artist>'
)


def _discogskit_artist(**root: Any) -> Rows:
    alias = {"alias_id": 2, "artist_id": 1, "name": "Brook"}
    row = {
        "data_quality": None,
        "id": 1,
        "name": "River",
        "namevariations": None,
        "profile": None,
        "realname": " Ann ",
        "urls": [],
    }
    return {
        "artists": [row | root],
        "artist_aliases": [alias, alias],
        "artist_groups": [],
        "artist_members": [],
    }


def _xml2db_artist(name: str, realname: str | None) -> Rows:
    alias = {"alias_artist_id": None, "alias_name": "Brook", "artist_id": 1}
    return {
        "artist": [
            {
                "data_quality": None,
                "id": 1,
                "name": name,
                "profile": None,
                "realname": realname,
            }
        ],
        "artist_alias": [alias, alias],
        "artist_group": [],
        "artist_namevariation": [],
        "artist_url": [],
        "group_member": [],
    }


def test_preserving_tool_gets_no_excuse_for_trimmed_nulled_or_deduplicated_values() -> (
    None
):
    exact = _statuses("artists", _ARTIST, _discogskit_artist(), "discogskit-main")
    assert {
        exact[f"artists.{field}"]
        for field in ("realname", "urls.presence", "aliases.id")
    } == {"preserved"}

    tables = _discogskit_artist(realname="Ann", urls=None)
    del tables["artist_aliases"][1]
    changed = _statuses("artists", _ARTIST, tables, "discogskit-main")
    assert {
        changed[f"artists.{field}"]
        for field in ("realname", "urls.presence", "aliases.id")
    } == {"incorrect"}


def test_xml2db_transformations_are_known_only_when_the_rows_match_them_exactly() -> (
    None
):
    known = _statuses(
        "artists", _ARTIST, _xml2db_artist("River", "Ann"), "xml2db-python"
    )
    assert known["artists.realname"] == "transformed"
    assert known["artists.aliases.name"] == "preserved"
    assert known["artists.aliases.id"] == "partial"

    wrong = _statuses(
        "artists", _ARTIST, _xml2db_artist("River", "Anne"), "xml2db-python"
    )
    assert wrong["artists.realname"] == "incorrect"


def test_substituted_artist_name_never_passes_as_a_known_difference() -> None:
    statuses = _statuses(
        "artists",
        "<artist><id>1</id></artist>",
        _xml2db_artist("[artist #1]", None),
        "xml2db-dotnet",
    )
    assert statuses["artists.name"] == "incorrect"


_MASTER = (
    '<master id="7"><title>T</title><genres><genre>Rock</genre><genre>Jazz</genre></genres>'
    "<artists><artist><id>1</id><name>A</name></artist><artist><id>2</id><name>B</name></artist></artists></master>"
)


def _xml2db_master(genres: tuple[str, str], positions: tuple[int, int]) -> Rows:
    credit = {"anv": None, "join_string": None, "master_id": 7, "role": None}
    return {
        "master": [
            {
                "data_quality": None,
                "id": 7,
                "main_release": None,
                "title": "T",
                "year": None,
            }
        ],
        "master_artist": [
            credit
            | {
                "artist_id": artist_id,
                "artist_name": name,
                "id": position,
                "position": position,
            }
            for artist_id, name, position in zip((1, 2), "AB", positions, strict=True)
        ],
        # Returned out of order: the serial id, not the row order, carries the sequence.
        "master_genre": [
            {"genre": genre, "id": index, "master_id": 7}
            for index, genre in enumerate(genres)
        ][::-1],
        "master_style": [],
        "master_video": [],
    }


def test_order_is_checked_where_the_schema_can_express_it() -> None:
    kept = _statuses(
        "masters", _MASTER, _xml2db_master(("Rock", "Jazz"), (1, 2)), "xml2db-python"
    )
    assert kept["masters.genres"] == "preserved"
    assert kept["masters.artists.position"] == "preserved"

    swapped = _statuses(
        "masters", _MASTER, _xml2db_master(("Jazz", "Rock"), (2, 1)), "xml2db-python"
    )
    assert swapped["masters.genres"] == "incorrect"
    assert swapped["masters.artists.position"] == "incorrect"
    assert swapped["masters.artists.name"] == "preserved"


def test_missing_order_and_unread_elements_are_reported() -> None:
    xml = '<master id="7"><extra/><artists><artist><id>1</id><role>Mix</role></artist></artists></master>'
    statuses = _statuses("masters", xml, {}, "discogskit-main")
    assert statuses["masters.artists.position"] == "unsupported"
    assert statuses["masters.artists.role"] == "unsupported"
    assert statuses["masters.unknown.extra"] == "unverified"
    assert statuses["masters.id"] == "incorrect"


def test_label_skipped_for_its_missing_name_is_partial_beyond_core_facts() -> None:
    xml = "<label><id>1</id><profile>P</profile></label>"
    tables: Rows = {"label": [], "label_url": []}
    statuses = _statuses("labels", xml, tables, "xml2db-python")
    assert statuses["labels.id"] == "incorrect"
    assert statuses["labels.profile"] == "partial"
