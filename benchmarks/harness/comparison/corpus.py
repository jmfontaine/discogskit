"""Qualification inputs: hand-written fixtures and bounded samples of existing dumps.

The XML is the statement of the expected facts; nothing here goes through a parser under test. Extraction only reads
local files, keeps the selected records byte for byte and never reaches the network.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import re
import unicodedata
import zlib
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET
from xml.parsers import expat

from discogskit.entities import ENTITIES

from .fixtures import Dump

_MAX_SCAN = 32 * 1024**2
_MAX_OUTPUT = 4 * 1024**2
_MAX_ID = 2**31 - 1
_CHUNK = 64 * 1024
_LIMITS = {False: 200, True: 100}
# Fields whose absence is worth sampling; presence is derived from the records themselves.
_EXPECTED = {
    "artists": ("name",),
    "labels": ("name",),
    "masters": ("artists", "year"),
    "releases": (
        "artists",
        "country",
        "labels",
        "master_id",
        "released",
        "tracklist",
    ),
}
_FULL_DATE = re.compile(r"\d{4}-(?!00)\d\d-(?!00)\d\d")


def _pack(entity: str, ids: tuple[int, ...], xml: bytes, level: int = 9) -> Dump:
    stream = io.BytesIO()
    with gzip.GzipFile(
        filename="", fileobj=stream, mode="wb", mtime=0, compresslevel=level
    ) as archive:
        archive.write(xml)
    return Dump(entity, ids, stream.getvalue())


def _document(entity: str, records: str) -> bytes:
    # The oldest splitter includes the newline after each closing tag in the record boundary.
    return f'<?xml version="1.0" encoding="UTF-8"?>\n<{entity}>\n{records}</{entity}>\n'.encode()


def _dump(entity: str, ids: tuple[int, ...], records: str) -> Dump:
    return _pack(entity, ids, _document(entity, records))


# Ordinary and unusual records stay within what every tool's schema can hold, so that one feature can't abort the load
# that observes the others: main and track credits are linked, and release text that upstream strips is never empty.
_ORDINARY_ARTISTS = """\
<artist><images><image height="600" type="primary" uri="" uri150="" width="600"/></images><id>101</id><name>Marta Lind</name><realname>Marta Elisabet Lind</realname><profile>Swedish producer.</profile><data_quality>Correct</data_quality><urls><url>https://example.org/marta</url><url>https://example.org/lind</url></urls><namevariations><name>M. Lind</name><name>Marta L.</name></namevariations><aliases><name id="102">Pale Harbor</name></aliases><groups><name id="103">Northern Lines</name></groups></artist>
<artist><id>102</id><name>Pale Harbor</name><data_quality>Correct</data_quality><aliases><name id="101">Marta Lind</name></aliases><groups><name id="103">Northern Lines</name></groups></artist>
<artist><id>103</id><name>Northern Lines</name><data_quality>Needs Vote</data_quality><members><name id="101">Marta Lind</name><name id="102">Pale Harbor</name></members></artist>
"""
_ORDINARY_LABELS = """\
<label><images><image height="500" type="primary" uri="" uri150="" width="500"/></images><id>201</id><name>Fjord Recordings</name><contactinfo>Box 1, Bergen</contactinfo><profile>Independent label.</profile><data_quality>Correct</data_quality><urls><url>https://example.org/fjord</url></urls><sublabels><label id="202">Fjord Dub</label></sublabels></label>
<label><id>202</id><name>Fjord Dub</name><data_quality>Correct</data_quality><parentLabel id="201">Fjord Recordings</parentLabel></label>
<label><id>203</id><name>Kiln Pressing</name><data_quality>Needs Vote</data_quality></label>
"""
_ORDINARY_MASTERS = """\
<master id="301"><main_release>401</main_release><images><image height="600" type="primary" uri="" uri150="" width="600"/></images><artists><artist><id>101</id><name>Marta Lind</name><anv>M. Lind</anv><join>&amp;</join></artist><artist><id>102</id><name>Pale Harbor</name></artist></artists><genres><genre>Electronic</genre><genre>Jazz</genre></genres><styles><style>Ambient</style><style>Downtempo</style></styles><year>1998</year><title>Tidewater</title><data_quality>Correct</data_quality><notes>First pressing on grey vinyl.</notes><videos><video duration="215" embed="true" src="https://example.org/video/tidewater"><title>Tidewater</title><description>Full track</description></video></videos></master>
<master id="302"><main_release>402</main_release><artists><artist><id>102</id><name>Pale Harbor</name></artist></artists><genres><genre>Electronic</genre></genres><styles><style>Dub Techno</style></styles><year>2001</year><title>Harbor Dub</title><data_quality>Correct</data_quality></master>
"""
_RELEASE_401 = """\
<release id="401" status="Accepted"><images><image height="600" type="primary" uri="" uri150="" width="600"/></images><artists><artist><id>101</id><name>Marta Lind</name><anv>M. Lind</anv><join>&amp;</join></artist><artist><id>102</id><name>Pale Harbor</name></artist></artists><title>Tidewater</title><labels><label catno="FJ001" id="201" name="Fjord Recordings"/></labels><extraartists><artist><id>103</id><name>Northern Lines</name><role>Producer</role><tracks>A1</tracks></artist></extraartists><formats><format name="Vinyl" qty="1" text="180g"><descriptions><description>12"</description><description>Album</description></descriptions></format></formats><genres><genre>Electronic</genre><genre>Jazz</genre></genres><styles><style>Ambient</style></styles><country>Norway</country><released>1998-05-04</released><notes>Recorded in Bergen.</notes><data_quality>Correct</data_quality><master_id is_main_release="true">301</master_id><tracklist><track><position>A1</position><title>Flow</title><duration>3:20</duration><artists><artist><id>101</id><name>Marta Lind</name></artist></artists><extraartists><artist><id>103</id><name>Northern Lines</name><role>Remix</role></artist></extraartists></track><track><position>A2</position><title>Ebb</title><duration>4:05</duration></track></tracklist><identifiers><identifier type="Barcode" value="7041234567890"/><identifier description="Side A" type="Matrix / Runout" value="FJ001-A"/></identifiers><videos><video duration="215" embed="true" src="https://example.org/video/flow"><title>Flow</title><description>Album version</description></video></videos><companies><company><id>203</id><name>Kiln Pressing</name><catno>KP-9</catno><entity_type>17</entity_type><entity_type_name>Pressed By</entity_type_name><resource_url>https://api.discogs.com/labels/203</resource_url></company></companies></release>
"""
_RELEASE_402 = """\
<release id="402" status="Accepted"><artists><artist><id>102</id><name>Pale Harbor</name></artist></artists><title>Harbor Dub</title><labels><label catno="FD002" id="202" name="Fjord Dub"/></labels><series><series catno="FS-2" id="203" name="Kiln Pressing"/></series><formats><format name="File" qty="2" text=""><descriptions><description>FLAC</description></descriptions></format></formats><genres><genre>Electronic</genre></genres><styles><style>Dub Techno</style></styles><country>Germany</country><released>2001-11-30</released><data_quality>Correct</data_quality><master_id is_main_release="true">302</master_id><tracklist><track><position>1</position><title>Harbor Dub</title><duration>7:00</duration></track></tracklist></release>
"""

_UNUSUAL_ARTISTS = """\
<artist><id>501</id><name>  Spaced Name  </name><realname>   </realname><profile>
  First line, with "quotes"&#13;
Second line&#32;&#32;
</profile><urls><url>https://example.org/dup</url><url>https://example.org/dup</url></urls><namevariations><name>\u0410\u043a\u0432\u0430\u0440\u0438\u0443\u043c</name><name>\u5742\u672c\u9f8d\u4e00</name><name>\u0641\u064a\u0631\u0648\u0632</name><name>Cafe\u0301 \U0001d11e</name><name>Same</name><name>Same</name></namevariations><aliases><name id="502">Twin</name><name id="502">Twin</name></aliases><groups><name id="504">Ensemble</name></groups></artist>
<!-- a comment between records -->
<artist custom="unknown"><id>502</id><!-- a comment in a record --><realname><![CDATA[A <raw> & "cdata" name]]></realname><profile>before<!-- inside text -->after &lt;&gt;&amp;&apos;&quot;&#233;</profile><x_unknown>ignored</x_unknown></artist>
<artist><id>503</id><name></name><realname/><profile></profile><urls/><aliases/></artist>
<artist>
    <id>504</id>
    <name>Ensemble</name>
    <members>
        <name id='501'>Spaced Name</name>
        <name id='501'>Spaced Name</name>
    </members>
</artist>
<artist><name>\u0130lhan \u00c5ngstr\u00f6m</name><id>505</id></artist>
"""
_UNUSUAL_LABELS = """\
<label><id>601</id><name>  Padded Label  </name><contactinfo>Line 1
Line 2, "Suite" 3</contactinfo><profile><![CDATA[<b>bold</b> & raw]]></profile><urls><url>https://example.org/l</url><url>https://example.org/l</url></urls><sublabels><label id="602">\u00c9tiquette 007</label><label id="602">\u00c9tiquette 007</label></sublabels></label>
<label><id>602</id><name>\u00c9tiquette 007</name><contactinfo/><profile></profile><parentLabel id="601">  Padded Label  </parentLabel><x_unknown a="1">ignored</x_unknown></label>
<label><id>603</id><name>\u00dcml\u00e4ut Pressing</name></label>
"""
_UNUSUAL_MASTERS = """\
<master id="701" custom="unknown">
  <title>  T\u00edtulo, "quoted"  </title>
  <main_release>801</main_release>
  <artists>
    <artist><name>\u0130lhan \u00c5ngstr\u00f6m</name><id>505</id><join>,</join></artist>
    <artist><id>501</id><name>Spaced Name</name><anv>  Anv  </anv><join>vs.</join></artist>
    <artist><id>501</id><name>Spaced Name</name><anv/><join/></artist>
  </artists>
  <genres><genre>Rock</genre><genre>Rock</genre></genres>
  <styles><style>  Dub  </style></styles>
  <year>1999</year>
  <videos><video embed='false' duration='0' src='https://example.org/v?a=1&amp;b=2'><title>Zero</title><description></description></video></videos>
  <x_unknown>ignored</x_unknown>
</master>
<master id="702"><main_release>802</main_release><artists/><genres/><title>Minimal</title></master>
"""
_UNUSUAL_RELEASES = """\
<release id="801" status="Accepted" custom="unknown">
  <title>  Leading and trailing  </title>
  <artists>
    <artist><id>505</id><name>\u0130lhan \u00c5ngstr\u00f6m</name><join>,</join></artist>
    <artist><id>501</id><name>Spaced Name</name><anv>  Anv  </anv><join>&amp;</join></artist>
    <artist><id>501</id><name>Spaced Name</name><anv>  Anv  </anv><join>&amp;</join></artist>
  </artists>
  <labels>
    <label name="  Padded Label  " catno="0007" id="601"/>
    <label name="  Padded Label  " catno="0007" id="601"/>
    <label name="Not On Label" catno="none"/>
  </labels>
  <extraartists>
    <artist><name>Session Player</name><anv/><role>Bass, Double Bass</role><tracks/></artist>
    <artist><id>504</id><name>Ensemble</name><role>Written-By [Lyrics]</role><tracks>A1 to A3</tracks></artist>
  </extraartists>
  <formats>
    <format name="File" qty="1000000000000000000000000000000000000000000000000000000000000001" text="32 kbps"><descriptions><description>MP3</description><description>Album</description><description>Mono; Left</description></descriptions></format>
    <format name="CD" qty="0" text=""/>
  </formats>
  <genres><genre>Rock</genre><genre>Rock</genre></genres>
  <styles><style>  Dub  </style></styles>
  <country>   </country>
  <released>1999-00-00</released>
  <notes>First&#13;
Second <!-- hidden -->line, "quoted" <![CDATA[<cdata> & text]]></notes>
  <data_quality>Needs Vote</data_quality>
  <master_id is_main_release="true">701</master_id>
  <tracklist>
    <track><position></position><title>Side A</title><duration/></track>
    <track>
      <position>A1</position><title>Ordered</title><duration>0:00</duration>
      <artists><artist><id>505</id><name>\u0130lhan \u00c5ngstr\u00f6m</name><join>/</join></artist><artist><id>501</id><name>Spaced Name</name></artist></artists>
    </track>
    <track>
      <position>A2</position><title>Suite</title>
      <sub_tracks>
        <track><position>A2a</position><title>Part 1</title><extraartists><artist><id>504</id><name>Ensemble</name><role>Performer</role></artist></extraartists></track>
        <track><position>A2b</position><title>Part 2</title></track>
      </sub_tracks>
    </track>
    <track><position>A3</position><title>Twice</title></track>
    <track><position>A3</position><title>Twice</title></track>
  </tracklist>
  <identifiers>
    <identifier type="Barcode" value="0 001234 567890" description=""/>
    <identifier type="Barcode" value="0 001234 567890" description=""/>
    <identifier value="0000123" type="Other"/>
  </identifiers>
  <videos>
    <video src="https://example.org/dup" duration="0" embed="false"><title>Dup</title><description>Dup</description></video>
    <video src="https://example.org/dup" duration="0" embed="false"><title>Dup</title><description>Dup</description></video>
  </videos>
  <companies>
    <company><id>603</id><name>\u00dcml\u00e4ut Pressing</name><catno></catno><entity_type>17</entity_type><entity_type_name>Pressed By</entity_type_name><resource_url>https://api.discogs.com/labels/603</resource_url></company>
    <company><id>603</id><name>\u00dcml\u00e4ut Pressing</name><catno></catno><entity_type>17</entity_type><entity_type_name>Pressed By</entity_type_name><resource_url>https://api.discogs.com/labels/603</resource_url></company>
  </companies>
  <x_unknown attr="1">ignored</x_unknown>
</release>
<release id="802" status="Draft"><artists><artist><id>501</id><name>Spaced Name</name></artist></artists><title>Minimal</title><genres/><styles/><extraartists/><released>199?</released><master_id is_main_release="true">702</master_id><tracklist/></release>
<release status='Accepted' id='803'><master_id is_main_release='false'>701</master_id><formats/><artists><artist><name>Ensemble</name><id>504</id></artist></artists><title>Reordered</title></release>
"""


def synthetic() -> dict[str, tuple[Dump, ...]]:
    """Return the valid four-entity cases, the dangling reference case and the inputs that must be rejected."""
    artists = _dump("artists", (101, 102, 103), _ORDINARY_ARTISTS)
    labels = _dump("labels", (201, 202, 203), _ORDINARY_LABELS)
    masters = _dump("masters", (301, 302), _ORDINARY_MASTERS)
    releases = _dump("releases", (401, 402), _RELEASE_401 + _RELEASE_402)
    # Artist 999 exists in no dump: valid XML that only a foreign key on release artists refuses.
    dangling = _RELEASE_401 + _RELEASE_402.replace("<id>102</id>", "<id>999</id>")

    pair = _dump(
        "artists",
        (911, 912),
        "<artist><id>911</id><name>One</name></artist>\n<artist><id>912</id><name>Two</name></artist>\n",
    )
    crc = len(pair.payload) - 8
    flipped = bytearray(pair.payload)
    flipped[crc] ^= 0xFF
    truncated_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n<artists>\n'
        b"<artist><id>931</id><name>Complete</name></artist>\n"
        b"<artist><id>932</id><name>Cut"
    )

    def numbers(value: str) -> tuple[Dump]:
        return (
            _dump(
                "masters",
                (921, 922),
                '<master id="921"><main_release>401</main_release><title>Valid</title></master>\n'
                f'<master id="922"><main_release>{value}</main_release><title>Bad</title></master>\n',
            ),
        )

    return {
        "ordinary": (artists, labels, masters, releases),
        "unusual": (
            _dump("artists", (501, 502, 503, 504, 505), _UNUSUAL_ARTISTS),
            _dump("labels", (601, 602, 603), _UNUSUAL_LABELS),
            _dump("masters", (701, 702), _UNUSUAL_MASTERS),
            _dump("releases", (801, 802, 803), _UNUSUAL_RELEASES),
        ),
        "dangling": (
            artists,
            labels,
            masters,
            _dump("releases", (401, 402), dangling),
        ),
        # Only the trailer is gone, so the XML is complete and nothing but the gzip check can notice.
        "truncated-gzip": (Dump("artists", pair.ids, pair.payload[:crc]),),
        "checksum-gzip": (Dump("artists", pair.ids, bytes(flipped)),),
        "truncated-xml": (_pack("artists", (931, 932), truncated_xml),),
        "malformed-xml": (
            _dump(
                "artists",
                (941, 942),
                "<artist><id>941</id><name>Fine</name></artist>\n"
                "<artist><id>942</id><name>Broken</nmae></artist>\n",
            ),
        ),
        "duplicate-id": (
            _dump(
                "releases",
                (901, 901),
                '<release id="901" status="Accepted"><title>First</title></release>\n'
                '<release id="901" status="Accepted"><title>Second</title></release>\n',
            ),
        ),
        # The valid neighbor makes a silent skip visible.
        "missing-id": (
            _dump(
                "artists",
                (951,),
                "<artist><id>951</id><name>Identified</name></artist>\n<artist><name>Anonymous</name></artist>\n",
            ),
        ),
        "invalid-number": numbers("12abc"),
        "overflow-number": numbers(str(_MAX_ID + 1)),
    }


class _Capped(io.RawIOBase):
    """Bound the compressed bytes read, which empty gzip members could otherwise consume without decoding anything."""

    def __init__(self, raw: io.BufferedReader) -> None:
        super().__init__()
        self.remaining = _MAX_SCAN
        self._raw = raw

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        count = self._raw.readinto(memoryview(buffer)[: self.remaining])
        self.remaining -= count
        return count


def _scan(path: Path, entity: str) -> tuple[list[bytes], dict[str, Any]]:
    """Return the complete records within the bounded prefix of a dump, byte for byte."""
    definition = ENTITIES[entity]
    closer = re.compile(rb"</" + definition.root_tag.encode() + rb"[ \t\r\n]*>")
    parser = expat.ParserCreate("UTF-8")
    records: list[bytes] = []
    pending = bytearray()
    depth = start = base = consumed = 0

    def doctype(*_: object) -> None:
        raise ValueError(f"{path.name}: DTDs are not accepted")

    def begin(tag: str, _attrs: dict[str, str]) -> None:
        nonlocal depth, start
        if depth < 2:
            if tag != (definition.root_tag if depth else definition.name):
                raise ValueError(f"{path.name}: unexpected element <{tag}>")
            start = parser.CurrentByteIndex
        depth += 1

    def end(_tag: str) -> None:
        nonlocal depth, consumed
        depth -= 1
        if depth != 1:
            return
        index = parser.CurrentByteIndex - base
        # For a self-closing record, expat already points past it.
        match = closer.match(pending, index)
        stop = match.end() if match else index
        records.append(bytes(pending[start - base : stop]))
        consumed = base + stop

    parser.StartDoctypeDeclHandler = doctype
    parser.StartElementHandler = begin
    parser.EndElementHandler = end

    digest = hashlib.sha256()
    scanned = 0
    complete = False
    level, basis, xfl = 6, "fallback", None
    with path.open("rb") as raw:
        capped = None
        source: io.BufferedIOBase = raw
        if path.suffix == ".gz":
            header = raw.peek(10)
            if len(header) >= 10:
                xfl = header[8]
                # As in benchmarks/subset.py: XFL only hints at the maximum and fastest levels.
                if xfl in (2, 4):
                    level, basis = 9 if xfl == 2 else 1, "inferred"
            capped = _Capped(raw)
            source = gzip.GzipFile(fileobj=capped, mode="rb")
        try:
            while scanned < _MAX_SCAN:
                chunk = source.read(min(_CHUNK, _MAX_SCAN - scanned))
                if not chunk:
                    parser.Parse(b"", True)
                    complete = True
                    break
                digest.update(chunk)
                scanned += len(chunk)
                pending += chunk
                parser.Parse(chunk, False)
                del pending[: consumed - base]
                base = consumed
        except EOFError as exc:
            if capped is None or capped.remaining:
                raise ValueError(f"{path.name}: truncated gzip stream") from exc
        except (gzip.BadGzipFile, zlib.error, expat.ExpatError) as exc:
            raise ValueError(f"{path.name}: {exc}") from exc
    return records, {
        "entity": entity,
        "source": path.name,
        "scanned_xml_bytes": scanned,
        "scanned_xml_sha256": digest.hexdigest(),
        "reached_end": complete,
        "gzip_level": level,
        "gzip_level_basis": basis,
        "source_first_xfl": xfl,
    }


def _traits(path: str, value: str) -> Iterator[str]:
    if not value:
        yield f"{path}:empty"
        return
    if value != value.strip():
        yield f"{path}:edge-space"
    if "\n" in value or "\r" in value:
        yield f"{path}:multiline"
    if "," in value or '"' in value:
        yield f"{path}:quoting"
    if len(value) > 1 and value[0] == "0":
        yield f"{path}:leading-zero"
    if not value.isascii():
        yield f"{path}:unicode"
        if any(map(unicodedata.combining, value)):
            yield f"{path}:combining"


def _features(entity: str, record: ET.Element) -> Iterator[str]:
    """Name what makes a record worth sampling: its structure, and the values likely to be handled differently."""
    for tag in _EXPECTED[entity]:
        if record.find(tag) is None:
            yield f"!{tag}"
    stack = [("", record)]
    while stack:
        path, node = stack.pop()
        for name, value in node.attrib.items():
            yield f"{path}@{name}"
            yield from _traits(f"{path}@{name}", value)
            if name == "qty" and len(value) > 3:
                yield f"{path}@{name}:large"
        if not len(node):
            text = node.text or ""
            yield from _traits(path, text)
            if node.tag == "released" and not _FULL_DATE.fullmatch(text):
                yield f"{path}:partial"
        leaves: Counter[tuple[str, str | None, tuple[tuple[str, str], ...]]] = Counter()
        tags: Counter[str] = Counter()
        for child in node:
            child_path = f"{path}/{child.tag}"
            tags[child.tag] += 1
            if not len(child):
                leaves[child.tag, child.text, tuple(sorted(child.attrib.items()))] += 1
            yield child_path
            stack.append((child_path, child))
            # An unlinked credit: an artist or company without <id>, or a label reference without the attribute.
            if (
                child.tag in ("artist", "company")
                and len(child)
                and child.find("id") is None
            ) or (node.tag == "labels" and child.attrib and "id" not in child.attrib):
                yield f"{child_path}!unlinked"
        for tag, count in tags.items():
            if count > 1:
                yield f"{path}/{tag}*"
        for (tag, _, _), count in leaves.items():
            if count > 1:
                yield f"{path}/{tag}=repeated"


def _record_id(entity: str, record: ET.Element) -> int | None:
    text = (
        record.get("id") if entity in ("masters", "releases") else record.findtext("id")
    )
    if not text or not (text.isascii() and text.isdigit()) or int(text) > _MAX_ID:
        return None
    return int(text)


def _sample(path: Path, entity: str, limit: int) -> tuple[Dump, dict[str, Any]]:
    scanned, provenance = _scan(path, entity)
    records: list[bytes] = []
    ids: list[int] = []
    known: set[int] = set()
    # Per feature: how many records have it, then the size and position of the smallest one.
    features: dict[str, tuple[int, int, int]] = {}
    invalid = duplicate = 0
    for data in scanned:
        element = ET.fromstring(data)
        record_id = _record_id(entity, element)
        if record_id is None:
            invalid += 1
            continue
        if record_id in known:
            duplicate += 1
            continue
        known.add(record_id)
        index = len(records)
        records.append(data)
        ids.append(record_id)
        found = set(_features(entity, element))
        if b"<!--" in data:
            found.add("!comment")
        if b"<![CDATA[" in data:
            found.add("!cdata")
        for feature in found:
            count, size, best = features.get(feature, (0, len(data), index))
            if len(data) < size:
                size, best = len(data), index
            features[feature] = count + 1, size, best

    room = _MAX_OUTPUT - len(_document(entity, ""))
    chosen: set[int] = set()

    def take(index: int) -> bool:
        nonlocal room
        cost = len(records[index]) + 1
        if index in chosen or cost > room:
            return False
        room -= cost
        chosen.add(index)
        return True

    # Rarest features first, for up to half of the sample.
    covered: set[str] = set()
    for feature, (_, _, index) in sorted(
        features.items(), key=lambda item: (item[1][0], item[0])
    ):
        if len(chosen) >= limit // 2:
            break
        if feature not in covered and take(index):
            covered.update(_features(entity, ET.fromstring(records[index])))
            covered.update(
                marker
                for marker, token in (("!comment", b"<!--"), ("!cdata", b"<![CDATA["))
                if token in records[index]
            )
    interesting = sorted(ids[index] for index in chosen)

    # The rest is spread evenly over the prefix, so the sample isn't only its first records.
    rest = [index for index in range(len(records)) if index not in chosen]
    wanted = min(limit - len(chosen), len(rest))
    for position in range(wanted):
        take(rest[position * len(rest) // wanted])

    if not chosen:
        raise ValueError(f"{path.name}: no record fits the sample")
    selected = sorted(chosen)
    xml = _document(
        entity, "".join(f"{records[index].decode()}\n" for index in selected)
    )
    selected_ids = sorted(ids[index] for index in selected)
    provenance |= {
        "candidate_records": len(records),
        "skipped_invalid_ids": invalid,
        "skipped_duplicate_ids": duplicate,
        "selected_ids": selected_ids,
        "rare_feature_ids": interesting,
        "features_seen": len(features),
        "xml_bytes": len(xml),
        "xml_sha256": hashlib.sha256(xml).hexdigest(),
    }
    return _pack(entity, tuple(selected_ids), xml, provenance["gzip_level"]), provenance


def extracts(
    directory: Path, *, upstream: bool, releases_only: bool = False
) -> tuple[tuple[Dump, ...], dict[str, Any]]:
    """Sample one dump per entity: upstream's ``.xml`` fixtures, or local ``.xml.gz`` dumps."""
    suffix = "xml" if upstream else "xml.gz"
    paths = {}
    for entity in ("releases",) if releases_only else ENTITIES:
        found = sorted(directory.glob(f"discogs_*_{entity}.{suffix}"))
        if len(found) != 1:
            raise ValueError(
                f"Expected one discogs_*_{entity}.{suffix} file, found {len(found)}"
            )
        paths[entity] = found[0]
    if len({path.name.split("_")[1] for path in paths.values()}) != 1:
        raise ValueError("Qualification requires dumps from the same date")
    samples = [
        _sample(path, entity, _LIMITS[upstream]) for entity, path in paths.items()
    ]
    return tuple(dump for dump, _ in samples), {
        "kind": "upstream" if upstream else "real",
        "scope": "Sample of a bounded prefix of each file; it doesn't validate the whole source, "
        "isn't referentially closed, and doesn't verify the source's gzip trailer unless the end was reached.",
        "selection": "The smallest record for each of the rarest structural or value features, up to half the "
        "limit, then records spread evenly over the prefix. Records keep their source bytes and order.",
        "limits": {
            "records_per_entity": _LIMITS[upstream],
            "scan_bytes": _MAX_SCAN,
            "output_xml_bytes": _MAX_OUTPUT,
        },
        "sources": [provenance for _, provenance in samples],
    }
