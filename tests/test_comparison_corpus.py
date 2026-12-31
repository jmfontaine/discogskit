"""Protect the facts the qualification inputs state, and the bounds and provenance of samples taken from dumps."""

from __future__ import annotations

import gzip
import json
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from benchmarks.harness.comparison import corpus
from benchmarks.harness.comparison.fixtures import Dump

_ENTITIES = ("artists", "labels", "masters", "releases")


def _roots(dumps: tuple[Dump, ...]) -> dict[str, ET.Element]:
    return {d.entity: ET.fromstring(gzip.decompress(d.payload)) for d in dumps}


def _missing(roots: dict[str, ET.Element]) -> dict[str, set[str | None]]:
    """The references to records absent from the set, along the relations upstream enforces."""
    artists = {e.text for e in roots["artists"].findall("artist/id")}
    labels = {e.text for e in roots["labels"].findall("label/id")}
    releases = roots["releases"]
    credits = [
        *releases.findall("release/artists/artist/id"),
        *releases.findall("release/extraartists/artist/id"),
        *releases.findall(".//track/artists/artist/id"),
        *releases.findall(".//track/extraartists/artist/id"),
    ]
    used_labels = [e.get("id") for e in releases.findall("release/labels/label")]
    used_labels += [e.text for e in releases.findall("release/companies/company/id")]
    used_labels += [e.get("id") for e in roots["labels"].findall("label/parentLabel")]
    refs = roots["artists"].findall("artist/aliases/name")
    refs += roots["artists"].findall("artist/groups/name")
    return {
        "artists": ({e.text for e in credits} | {e.get("id") for e in refs}) - artists,
        "labels": {i for i in used_labels if i is not None} - labels,
    }


@pytest.mark.parametrize("case", ["ordinary", "unusual"])
def test_valid_cases_fit_every_schema_and_reference_only_their_own_records(
    case: str,
) -> None:
    dumps = corpus.synthetic()[case]
    roots = _roots(dumps)
    assert tuple(d.entity for d in dumps) == _ENTITIES
    for dump in dumps:
        found = [int(r.get("id") or r.findtext("id") or 0) for r in roots[dump.entity]]
        assert list(dump.ids) == sorted(set(found)) and len(found) == len(dump.ids)
    assert _missing(roots) == {"artists": set(), "labels": set()}
    releases = roots["releases"]
    # Upstream refuses an unlinked main or track credit, which would hide every other observation.
    for path in (
        "release/artists/artist",
        ".//track/artists/artist",
        ".//track/extraartists/artist",
    ):
        assert all(a.findtext("id") for a in releases.findall(path))
    # And its parser fails on empty release text.
    for tag in ("title", "country", "released", "notes", "data_quality"):
        assert all(e.text for e in releases.findall(f"release/{tag}"))


def test_unusual_case_states_the_exact_values_tools_may_change() -> None:
    roots = _roots(corpus.synthetic()["unusual"])
    artists = {a.findtext("id"): a for a in roots["artists"]}
    spaced = artists["501"]
    assert spaced.findtext("name") == "  Spaced Name  "
    assert spaced.findtext("realname") == "   "
    assert spaced.findtext("profile") == (
        '\n  First line, with "quotes"\r\nSecond line  \n'
    )
    assert [n.text for n in spaced.findall("namevariations/name")] == [
        "Аквариум",
        "坂本龍一",
        "فيروز",
        "Cafe\u0301 𝄞",
        "Same",
        "Same",
    ]
    assert artists["502"].find("name") is None
    assert artists["502"].findtext("realname") == 'A <raw> & "cdata" name'
    assert artists["502"].findtext("profile") == "beforeafter <>&'\"é"
    assert artists["503"].findtext("name") == ""

    release = roots["releases"][0]
    assert release.findtext("title") == "  Leading and trailing  "
    assert [a.findtext("id") for a in release.findall("artists/artist")] == [
        "505",
        "501",
        "501",
    ]
    assert [e.get("catno") for e in release.findall("labels/label")] == [
        "0007",
        "0007",
        "none",
    ]
    unlinked = release.findall("extraartists/artist")[0]
    assert unlinked.findtext("name") == "Session Player"
    assert unlinked.find("id") is None
    assert release.findtext("formats/format/descriptions/description[3]") == (
        "Mono; Left"
    )
    assert release.findall("formats/format")[0].get("qty") == "1" + "0" * 62 + "1"
    assert [g.text for g in release.findall("genres/genre")] == ["Rock", "Rock"]
    assert release.findtext("released") == "1999-00-00"
    assert release.findtext("notes") == (
        'First\r\nSecond line, "quoted" <cdata> & text'
    )
    assert [
        t.findtext("position")
        for t in release.findall("tracklist/track/sub_tracks/track")
    ] == ["A2a", "A2b"]


def test_dangling_case_differs_from_a_closed_set_by_one_absent_artist() -> None:
    cases = corpus.synthetic()
    assert _missing(_roots(cases["dangling"])) == {
        "artists": {"999"},
        "labels": set(),
    }
    assert cases["dangling"][:3] == cases["ordinary"][:3]


def test_invalid_cases_each_hold_the_stated_defect() -> None:
    cases = corpus.synthetic()
    assert all(
        len(dumps) == 1
        for name, dumps in cases.items()
        if name not in ("ordinary", "unusual", "dangling")
    )

    def xml(case: str) -> bytes:
        return gzip.decompress(cases[case][0].payload)

    with pytest.raises(EOFError):
        xml("truncated-gzip")
    with pytest.raises(gzip.BadGzipFile, match="CRC"):
        xml("checksum-gzip")
    for case in ("truncated-xml", "malformed-xml"):
        with pytest.raises(ET.ParseError):
            ET.fromstring(xml(case))
    duplicate = ET.fromstring(xml("duplicate-id"))
    assert duplicate.tag == "releases"
    assert [r.get("id") for r in duplicate] == ["901", "901"]
    assert [r.findtext("id") for r in ET.fromstring(xml("missing-id"))] == [
        "951",
        None,
    ]
    for case, value in (
        ("invalid-number", "12abc"),
        ("overflow-number", "2147483648"),
    ):
        root = ET.fromstring(xml(case))
        assert [m.findtext("main_release") for m in root] == ["401", value]


def _write(directory: Path, records: dict[str, str], *, level: int | None) -> None:
    for entity in _ENTITIES:
        data = f"<{entity}>\n{records.get(entity, _ONE[entity])}</{entity}>\n".encode()
        name = f"discogs_20000101_{entity}.xml"
        if level is None:
            (directory / name).write_bytes(data)
        else:
            (directory / f"{name}.gz").write_bytes(gzip.compress(data, level))


_ONE = {
    "artists": "<artist><id>1</id><name>A</name></artist>\n",
    "labels": "<label><id>1</id><name>L</name><sublabels><label id='2'>S</label></sublabels></label>\n",
    "masters": '<master id="1"><title>M</title></master>\n',
    "releases": '<release id="1"><title>R</title></release>\n',
}


def test_sample_keeps_rare_records_beyond_the_first_within_the_limit(
    tmp_path: Path,
) -> None:
    records = [
        f"<artist><id>{i}</id><name>N{i}</name></artist>\n" for i in range(1, 301)
    ]
    rare = "<artist><id>251</id><name>Cafe\u0301</name><!-- c --></artist>"
    records[250] = f"{rare}\n"
    _write(tmp_path, {"artists": "".join(records)}, level=None)

    dumps, provenance = corpus.extracts(tmp_path, upstream=True)

    artists = dumps[0]
    assert 251 in artists.ids and len(artists.ids) == 100
    assert list(artists.ids) == sorted(artists.ids) and artists.ids[-1] > 290
    assert rare.encode() in gzip.decompress(artists.payload)
    assert [int(r.findtext("id") or 0) for r in _roots(dumps)["artists"]] == list(
        artists.ids
    )
    assert dumps[1].ids == (1,)
    assert (dumps, provenance) == corpus.extracts(tmp_path, upstream=True)
    source = provenance["sources"][0]
    assert source["source"] == "discogs_20000101_artists.xml"
    assert source["candidate_records"] == 300 and source["reached_end"]
    assert str(tmp_path) not in json.dumps(provenance)


def test_sample_reads_only_a_prefix_and_keeps_the_source_level(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    records = "".join(
        f"<artist><id>{i}</id><name>N{i}</name></artist>\n" for i in range(1, 101)
    )
    _write(tmp_path, {"artists": records}, level=1)
    monkeypatch.setattr(corpus, "_MAX_SCAN", 500)

    dumps, provenance = corpus.extracts(tmp_path, upstream=False)

    source = provenance["sources"][0]
    assert not source["reached_end"] and source["scanned_xml_bytes"] == 500
    assert 0 < len(dumps[0].ids) < 20
    assert dumps[0].ids == tuple(range(1, len(dumps[0].ids) + 1))
    ET.fromstring(gzip.decompress(dumps[0].payload))
    # XFL 4 marks the fastest level, in the source as in the sample.
    assert source["gzip_level"] == 1 and dumps[0].payload[8] == 4


def test_sample_discloses_records_it_cannot_identify(tmp_path: Path) -> None:
    records = (
        "<artist><id>2</id><name>A</name></artist>\n"
        "<artist><name>No id</name></artist>\n"
        "<artist><id>2</id><name>Again</name></artist>\n"
    )
    _write(tmp_path, {"artists": records}, level=None)

    dumps, provenance = corpus.extracts(tmp_path, upstream=True)

    source = provenance["sources"][0]
    assert dumps[0].ids == (2,)
    assert source["skipped_invalid_ids"] == 1
    assert source["skipped_duplicate_ids"] == 1


@pytest.mark.parametrize(
    ("artists", "message"),
    [
        ('<!DOCTYPE artists [<!ENTITY a "a">]>', "DTD"),
        ("<artists><artist><id>1</id></artists>", "mismatched"),
    ],
)
def test_sample_refuses_unsafe_or_malformed_sources(
    tmp_path: Path, artists: str, message: str
) -> None:
    _write(tmp_path, {}, level=None)
    (tmp_path / "discogs_20000101_artists.xml").write_text(artists)
    with pytest.raises(ValueError, match=message):
        corpus.extracts(tmp_path, upstream=True)


def test_sample_refuses_a_truncated_dump(tmp_path: Path) -> None:
    _write(tmp_path, {}, level=9)
    path = tmp_path / "discogs_20000101_artists.xml.gz"
    path.write_bytes(path.read_bytes()[:-8])
    with pytest.raises(ValueError, match="truncated"):
        corpus.extracts(tmp_path, upstream=False)


def test_sample_refuses_mixed_dates(tmp_path: Path) -> None:
    _write(tmp_path, {}, level=9)
    (tmp_path / "discogs_20000101_labels.xml.gz").rename(
        tmp_path / "discogs_20000201_labels.xml.gz"
    )
    with pytest.raises(ValueError, match="same date"):
        corpus.extracts(tmp_path, upstream=False)


def test_sample_needs_exactly_one_dump_per_entity(tmp_path: Path) -> None:
    _write(tmp_path, {}, level=9)
    (tmp_path / "discogs_20000201_labels.xml.gz").write_bytes(b"")
    with pytest.raises(ValueError, match="labels"):
        corpus.extracts(tmp_path, upstream=False)
