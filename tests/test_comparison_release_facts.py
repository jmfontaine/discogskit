"""The release comparison must not excuse data a tool lost, moved or changed."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from typing import Any

import pytest

from benchmarks.harness.comparison import release_facts
from benchmarks.harness.comparison.evidence import Evidence, Rows


def _statuses(xml: str, tables: Rows, tool: str) -> dict[str, str]:
    evidence = Evidence()
    release_facts.check("releases", [ET.fromstring(xml)], tables, tool, evidence)
    return {field: value["status"] for field, value in evidence.fields.items()}


def test_unknown_fields_include_nested_tracks_and_credit_attributes() -> None:
    xml = """<release id="1" custom="yes"><x_unknown/><tracklist><track><sub_tracks><track>
        <title>One</title><new_field/><artists><artist flag="1"><id>2</id></artist></artists>
        </track></sub_tracks></track></tracklist></release>"""
    statuses = _statuses(xml, {}, "discogskit-main")
    assert {
        key
        for key, status in statuses.items()
        if key.startswith("releases.unknown.") and status == "unverified"
    } == {
        "releases.unknown.@custom",
        "releases.unknown.x_unknown",
        "releases.unknown.tracklist/track/new_field",
        "releases.unknown.tracklist/track/artists/artist/@flag",
    }


_NESTED = """\
<release id="41"><tracklist>
  <track><title>Side</title><sub_tracks><track><title>One</title>
    <artists><artist><id>1</id><name>River</name></artist></artists>
  </track></sub_tracks></track>
  <track><title>Two</title></track>
</tracklist></release>
"""


def _nested_tables(tool: str, credited: str) -> Rows:
    """Each tool's own numbering of the three tracks, with the credit on the track titled `credited`."""
    titles = ("Side", "One", "Two")
    chosen = titles.index(credited)
    if tool.startswith("discogskit-"):
        tracks = [
            {"release_id": 41, "track_idx": i, "parent_idx": p, "title": title}
            for i, (p, title) in enumerate(zip((None, 0, None), titles))
        ]
        credit = {
            "release_id": 41,
            "track_idx": chosen,
            "artist_id": 1,
            "name": "River",
        }
        return {
            "release_tracks": tracks[::-1],
            "release_track_artists": [credit],
        }
    if tool == "xml2db-python":
        ids, parents = ("7", "8", "9"), (None, "1", None)
    else:
        ids, parents = ("41.1", "41.1.1", "41.2"), (None, "41.1", None)
    tracks = [
        {
            "release_id": 41,
            "sequence": sequence,
            "parent": parent,
            "track_id": track_id,
            "title": title,
        }
        for sequence, (track_id, parent, title) in enumerate(
            zip(ids, parents, titles), 1
        )
    ]
    credit = {
        "release_id": 41,
        "track_id": ids[chosen],
        "track_sequence": str(chosen + 1),
        "artist_id": 1,
        "artist_name": "River",
        "extra": False,
        "position": 1,
    }
    return {"release_track": tracks[::-1], "release_track_artist": [credit]}


@pytest.mark.parametrize("tool", ["discogskit-main", "xml2db-python", "xml2db-dotnet"])
def test_generated_track_ids_map_to_logical_positions(tool: str) -> None:
    good = _statuses(_NESTED, _nested_tables(tool, "One"), tool)
    assert good["releases.tracks.hierarchy"] == "preserved"
    assert good["releases.tracks.title"] == "preserved"
    assert good["releases.tracks.artists.name"] == "preserved"

    moved = _statuses(_NESTED, _nested_tables(tool, "Two"), tool)
    assert moved["releases.tracks.hierarchy"] == "preserved"
    assert moved["releases.tracks.artists.name"] == "incorrect"


@pytest.mark.parametrize(
    ("tool", "stored", "status"),
    [
        ("discogskit-main", "01", "preserved"),
        ("discogskit-main", "1", "incorrect"),
        ("xml2db-python", 1, "transformed"),
        ("xml2db-python", 10, "incorrect"),
    ],
)
def test_quantity_conversion_needs_the_matching_number(
    tool: str, stored: Any, status: str
) -> None:
    table = "release_format" if tool == "xml2db-python" else "release_formats"
    xml = '<release id="41"><formats><format qty="01"/></formats></release>'
    statuses = _statuses(xml, {table: [{"release_id": 41, "qty": stored}]}, tool)
    assert statuses["releases.formats.qty"] == status


@pytest.mark.parametrize(
    ("tool", "country", "notes", "expected"),
    [
        ("discogskit-main", None, "", ("preserved", "preserved")),
        ("discogskit-main", "", None, ("incorrect", "incorrect")),
        ("discogskit-previous", "", "", ("transformed", "preserved")),
    ],
)
def test_absent_and_empty_text_differ(
    tool: str, country: str | None, notes: str | None, expected: tuple[str, str]
) -> None:
    tables = {"releases": [{"id": 41, "country": country, "notes": notes}]}
    statuses = _statuses('<release id="41"><notes/></release>', tables, tool)
    assert (statuses["releases.country"], statuses["releases.notes"]) == expected


@pytest.mark.parametrize(
    ("xml", "status"),
    [
        ("<genre> Rock </genre>", "transformed"),
        ("<genre> Rock </genre><genre> </genre>", "partial"),
        ("<genre>Rock</genre><genre>Rock</genre>", "incorrect"),
    ],
)
def test_dropped_genres_are_not_merely_transformed(xml: str, status: str) -> None:
    tables = {"release_genre": [{"id": 1, "release_id": 41, "genre": "Rock"}]}
    statuses = _statuses(
        f'<release id="41"><genres>{xml}</genres></release>', tables, "xml2db-python"
    )
    assert statuses["releases.genres"] == status


def test_values_swapped_between_rows_do_not_pass() -> None:
    xml = """<release id="41"><labels>
      <label id="1" name="Delta" catno="A"/><label id="2" name="Estuary" catno="B"/>
    </labels></release>"""
    rows = [
        {"release_id": 41, "label_id": 1, "name": "Delta", "catno": "B"},
        {"release_id": 41, "label_id": 2, "name": "Estuary", "catno": "A"},
    ]
    statuses = _statuses(xml, {"release_labels": rows}, "discogskit-main")
    assert statuses["releases.labels.catno"] == "preserved"
    assert statuses["releases.labels"] == "incorrect"


def test_credit_order_is_checked_where_stored_and_reported_where_not() -> None:
    xml = """<release id="41"><artists>
      <artist><id>1</id><name>River</name></artist>
      <artist><id>2</id><name>Brook</name></artist>
    </artists></release>"""
    empty = dict.fromkeys(("anv", "join_string", "role", "tracks"))
    swapped = [
        empty
        | {
            "release_id": 41,
            "artist_id": i,
            "artist_name": name,
            "extra": 0,
            "position": position,
        }
        for i, name, position in ((1, "River", 2), (2, "Brook", 1))
    ]
    statuses = _statuses(xml, {"release_artist": swapped}, "xml2db-python")
    assert statuses["releases.artists.name"] == "preserved"
    assert statuses["releases.artists"] == "incorrect"

    rows = [
        {"release_id": 41, "artist_id": i, "name": name}
        for i, name in ((2, "Brook"), (1, "River"))
    ]
    statuses = _statuses(xml, {"release_artists": rows}, "discogskit-main")
    assert statuses["releases.artists.name"] == "preserved"
    assert statuses["releases.artists.order"] == "unsupported"


def test_known_depth_limit_is_partial_only_for_the_tool_that_has_it() -> None:
    xml = """<release id="41"><tracklist><track><sub_tracks><track><sub_tracks>
      <track/></sub_tracks></track></sub_tracks></track></tracklist></release>"""
    rows = [
        {"release_id": 41, "sequence": 1, "parent": None, "track_id": "41.1"},
        {"release_id": 41, "sequence": 2, "parent": "41.1", "track_id": "41.1.1"},
    ]
    statuses = _statuses(xml, {"release_track": rows}, "xml2db-dotnet")
    assert statuses["releases.tracks.hierarchy"] == "partial"

    rows[1]["parent"] = "1"
    statuses = _statuses(xml, {"release_track": rows}, "xml2db-python")
    assert statuses["releases.tracks.hierarchy"] == "incorrect"
