"""Compare loaded artists, labels and masters with facts read straight from their XML, without any production parser.

Every field is compared with the XML as written. A mismatch counts as a known difference only when the loaded rows are
exactly what the tool's pinned source would write; anything else stays unexplained.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Callable, Iterable
from typing import Any

from .evidence import Evidence, Rows, _bag

_MISSING = "<missing>"
_INTEGER = re.compile(r"-?[0-9]+")
# The children of each record that are compared or explicitly noted below.
_KNOWN = {
    "artists": {
        "aliases",
        "data_quality",
        "groups",
        "id",
        "images",
        "members",
        "name",
        "namevariations",
        "profile",
        "realname",
        "urls",
    },
    "labels": {
        "contactinfo",
        "data_quality",
        "id",
        "images",
        "name",
        "parentLabel",
        "profile",
        "sublabels",
        "urls",
    },
    "masters": {
        "artists",
        "data_quality",
        "genres",
        "images",
        "main_release",
        "notes",
        "styles",
        "title",
        "videos",
        "year",
    },
}
_REASONS = {
    "discogskit-previous": "discogskit 0.1 stores missing text as empty, drops empty list items and keeps repeats last",
    "xml2db-python": "xml2db trims text, drops blank values and keeps only the last repeated element",
    "xml2db-dotnet": "xml2db trims text, drops blank values and keeps only the last repeated element",
}


def _clean(value: str | None) -> str | None:
    return value.strip() or None if value else None


def _integer(value: str | None) -> int | str | None:
    """Type an integer as PostgreSQL returns it. Anything else stays text, so that it cannot match a typed column."""
    return int(value) if value is not None and _INTEGER.fullmatch(value) else value


def _texts(element: ET.Element, tag: str) -> list[str | None]:
    """The text of every ``tag`` child, or one ``None`` when there is none."""
    return [child.text or "" for child in element.findall(tag)] or [None]


def _positioned(pairs: Iterable[tuple[Any, Any]]) -> list[tuple[Any, int, Any]]:
    """(key, value) pairs as (key, position among that key's values, value)."""
    counts: Counter[Any] = Counter()
    result = []
    for key, value in pairs:
        result.append((key, counts[key], value))
        counts[key] += 1
    return result


class _Comparison:
    def __init__(
        self,
        entity: str,
        records: list[ET.Element],
        tables: Rows,
        tool: str,
        evidence: Evidence,
    ) -> None:
        self.entity, self.records, self.tables, self.tool, self.evidence = (
            entity,
            records,
            tables,
            tool,
            evidence,
        )
        self.xml2db = tool.startswith("xml2db-")
        # The root table, and the prefix of xml2db's child tables and of its parent columns.
        self.singular = entity.removesuffix("s")
        self.root = self.singular if self.xml2db else entity
        self.previous = tool == "discogskit-previous"
        self.unknown: set[str] = set()
        # xml2db-python skips a label without a name, along with everything in it.
        self.kept = records
        if entity == "labels" and tool == "xml2db-python":
            self.kept = [
                record for record in records if _clean(_texts(record, "name")[-1])
            ]

    # -- Source facts and the pinned tools' transformations -----------------------------------------------------------

    def rid(self, record: ET.Element) -> int | str | None:
        return _integer(
            record.get("id") if self.entity == "masters" else record.findtext("id")
        )

    def text(self, value: str | None) -> str | None:
        if self.xml2db:
            return _clean(value)
        return value or "" if self.previous else value

    def number(self, value: Any) -> Any:
        if (self.xml2db or self.previous) and isinstance(value, str):
            return _integer(value.strip() or None)
        return value

    def items(
        self, record: ET.Element, container: str, tag: str, *, last: bool = False
    ) -> list[ET.Element]:
        """The ``tag`` children of every ``container``, or of the final one only."""
        containers = record.findall(container)
        for element in containers:
            self.unknown.update(
                f"{container}/{child.tag}" for child in element if child.tag != tag
            )
        return [
            item
            for element in containers[-1 if last else 0 :]
            for item in element.findall(tag)
        ]

    # -- Loaded rows --------------------------------------------------------------------------------------------------

    def rows(self, table: str, *columns: str) -> list[tuple[Any, ...]]:
        if table not in self.tables:
            return [(_MISSING, table)]
        return [
            tuple(row.get(column, _MISSING) for column in columns)
            for row in self.tables[table]
        ]

    def ordered(self, table: str, parent: str, column: str) -> list[tuple[Any, ...]]:
        """Child rows as (parent, position, value), the position following xml2db's serial id."""
        if table not in self.tables:
            return [(_MISSING, table)]
        rows = sorted(self.tables[table], key=lambda row: row.get("id", 0))
        facts = _positioned(
            (row.get(parent, _MISSING), row.get(column, _MISSING)) for row in rows
        )
        if any("id" not in row for row in rows):
            return [(parent_id, _MISSING, value) for parent_id, _, value in facts]
        return facts

    def compare(
        self,
        field: str,
        source: list[tuple[Any, ...]],
        model: list[tuple[Any, ...]],
        actual: list[tuple[Any, ...]],
        *,
        core: bool = False,
        difference: str | None = None,
        reason: str = "",
    ) -> None:
        found = _bag(actual)
        if found == _bag(model) and found != _bag(source):
            difference = difference or (
                "partial" if len(model) < len(source) else "transformed"
            )
            reason = reason or _REASONS.get(self.tool, "")
        else:
            difference, reason = None, ""
        self.evidence.check(
            f"{self.entity}.{field}",
            source,
            actual,
            core=core,
            difference=difference,
            reason=reason,
        )

    def note(self, field: str, status: str, reason: str) -> None:
        self.evidence.note(f"{self.entity}.{field}", status, reason)

    # -- Shared shapes ------------------------------------------------------------------------------------------------

    def scalar(
        self,
        field: str,
        column: str,
        source: Callable[[ET.Element], list[Any]],
        model: Callable[[Any], Any],
        *,
        core: bool = False,
    ) -> None:
        """One value per record in the root table. Lossy tools keep the last repeated element."""
        lossy = self.xml2db or self.previous
        self.compare(
            field,
            [
                (self.rid(record), value)
                for record in self.records
                for value in source(record)
            ],
            [
                (self.rid(record), model(values[-1]) if lossy else value)
                for record in self.kept
                for values in (source(record),)
                for value in (values[-1:] if lossy else values)
            ],
            self.rows(self.root, "id", column),
            core=core,
        )

    def text_field(
        self, field: str, column: str, tag: str, *, core: bool = False
    ) -> None:
        self.scalar(
            field, column, lambda record: _texts(record, tag), self.text, core=core
        )

    def number_field(self, field: str, column: str, tag: str) -> None:
        self.scalar(
            field,
            column,
            lambda record: [_integer(v) for v in _texts(record, tag)],
            self.number,
        )

    def ids(self) -> None:
        self.compare(
            "id",
            [(self.rid(record),) for record in self.records],
            [(self.rid(record),) for record in self.kept],
            self.rows(self.root, "id"),
            core=True,
        )

    def strings(
        self, field: str, container: str, tag: str, child_table: str, child_column: str
    ) -> None:
        """An ordered list of strings: an array column in discogskit, a child table in xml2db."""
        source = [
            (self.rid(record), position, item.text or "")
            for record in self.records
            for position, item in enumerate(self.items(record, container, tag))
        ]
        model = []
        for record in self.kept:
            values = [
                item.text or ""
                for item in self.items(
                    record, container, tag, last=self.xml2db or self.previous
                )
            ]
            if self.xml2db:
                values = [value.strip() for value in values if value.strip()]
            elif self.previous:
                values = [value for value in values if value]
            model += [
                (self.rid(record), position, value)
                for position, value in enumerate(values)
            ]

        if self.xml2db:
            self.compare(
                field,
                source,
                model,
                self.ordered(child_table, f"{self.singular}_id", child_column),
            )
            if any(
                (element := record.find(container)) is not None and not len(element)
                for record in self.records
            ):
                self.note(
                    f"{field}.presence",
                    "unsupported",
                    "Child tables cannot tell an empty list from a missing one",
                )
            return
        actual: list[tuple[Any, ...]] = []
        presence: list[tuple[Any, ...]] = []
        for row in self.tables.get(self.entity, []):
            values = row.get(field, _MISSING)
            presence.append(
                (row.get("id"), _MISSING if values == _MISSING else values is not None)
            )
            if isinstance(values, list):
                actual += [
                    (row.get("id"), position, value)
                    for position, value in enumerate(values)
                ]
            elif values is not None:
                actual.append((row.get("id"), _MISSING, values))
        if self.entity not in self.tables:
            actual = presence = [(_MISSING, self.entity)]
        self.compare(field, source, model, actual)
        self.compare(
            f"{field}.presence",
            [
                (self.rid(record), record.find(container) is not None)
                for record in self.records
            ],
            [
                (self.rid(record), self.previous or record.find(container) is not None)
                for record in self.kept
            ],
            presence,
        )

    def refs(self, field: str, child_table: tuple[str, str, str, str]) -> None:
        """Aliases, groups or members: unordered (record, referenced id, name) facts."""
        source = [
            (self.rid(record), _integer(item.get("id")), item.text or "")
            for record in self.records
            for item in self.items(record, field, "name")
        ]
        model = []
        for record in self.kept:
            for item in self.items(record, field, "name", last=self.xml2db):
                ref_id, name = (
                    self.number(_integer(item.get("id"))),
                    self.text(item.text or ""),
                )
                if self.tool == "xml2db-python":
                    if field != "members" and name is None:
                        continue
                    if field == "groups" and not isinstance(ref_id, int):
                        continue
                if self.xml2db and field == "aliases":
                    ref_id = None
                model.append((self.rid(record), ref_id, name))
        difference, reason = None, ""
        if self.tool == "xml2db-dotnet" and field == "groups":
            model, difference, reason = (
                [],
                "unsupported",
                "The .NET exporter writes no artist groups",
            )
        actual = self.rows(*child_table)
        self.compare(
            f"{field}.name",
            [(rid, name) for rid, _, name in source],
            [(rid, name) for rid, _, name in model],
            [(row[0], row[-1]) for row in actual],
            difference=difference,
            reason=reason,
        )
        if self.xml2db and field == "aliases":
            difference, reason = "partial", "xml2db does not export alias ids"
        self.compare(
            f"{field}.id", source, model, actual, difference=difference, reason=reason
        )

    # -- Entities -----------------------------------------------------------------------------------------------------

    def artists(self) -> None:
        self.ids()
        self.artist_name()
        for tag in ("realname", "profile", "data_quality"):
            self.text_field(tag, tag, tag)
        self.strings(
            "namevariations", "namevariations", "name", "artist_namevariation", "name"
        )
        self.strings("urls", "urls", "url", "artist_url", "url")
        if self.xml2db:
            self.refs(
                "aliases",
                ("artist_alias", "artist_id", "alias_artist_id", "alias_name"),
            )
            self.refs("groups", ("artist_group", "artist_id", "group_id", "group_name"))
            self.refs(
                "members",
                ("group_member", "group_artist_id", "member_artist_id", "member_name"),
            )
        else:
            for field, column in (
                ("aliases", "alias_id"),
                ("groups", "group_id"),
                ("members", "member_id"),
            ):
                self.refs(field, (f"artist_{field}", "artist_id", column, "name"))

    def artist_name(self) -> None:
        if not self.xml2db:
            self.text_field("name", "name", "name", core=True)
            return
        source = [
            (self.rid(record), value)
            for record in self.records
            for value in _texts(record, "name")
        ]
        model = []
        for record in self.records:
            value = _texts(record, "name")[-1]
            if self.tool == "xml2db-python":
                name = _clean(value) or f"[artist #{self.rid(record)}]"
            else:
                name = (
                    _clean(value)
                    if value
                    else f"[artist #{record.findtext('id')}]".strip()
                )
            model.append((self.rid(record), name))
        reason = "xml2db trims names and substitutes [artist #id] for a missing one"
        self.compare(
            "name",
            source,
            model,
            self.rows("artist", "id", "name"),
            core=True,
            reason=reason,
        )

    def labels(self) -> None:
        self.ids()
        self.text_field("name", "name", "name", core=True)
        self.text_field(
            "contactinfo",
            "contact_info" if self.xml2db else "contactinfo",
            "contactinfo",
        )
        for tag in ("profile", "data_quality"):
            self.text_field(tag, tag, tag)
        self.text_field(
            "parent.name",
            "parent_name" if self.xml2db else "parent_label_name",
            "parentLabel",
        )
        self.scalar(
            "parent.id",
            "parent_id" if self.xml2db else "parent_label_id",
            lambda record: (
                [_integer(e.get("id")) for e in record.findall("parentLabel")] or [None]
            ),
            self.number,
        )
        self.strings("urls", "urls", "url", "label_url", "url")
        self.sublabels()

    def sublabels(self) -> None:
        source = [
            (self.rid(record), _integer(item.get("id")), item.text or "")
            for record in self.records
            for item in self.items(record, "sublabels", "label")
        ]
        if self.xml2db:
            if any(record.find("sublabels") is not None for record in self.records):
                self.note("sublabels", "unsupported", "xml2db has no sublabel table")
            return
        # Both discogskit generations keep every sublabel as written.
        names = [(rid, name) for rid, _, name in source]
        actual = self.rows("label_sublabels", "label_id", "sublabel_id", "name")
        self.compare(
            "sublabels.name", names, names, [(row[0], row[-1]) for row in actual]
        )
        self.compare("sublabels.id", source, source, actual)

    def masters(self) -> None:
        self.ids()
        self.text_field("title", "title", "title", core=True)
        self.number_field("main_release", "main_release", "main_release")
        self.number_field("year", "year", "year")
        self.text_field("data_quality", "data_quality", "data_quality")
        if not self.xml2db:
            self.text_field("notes", "notes", "notes")
        elif any(record.find("notes") is not None for record in self.records):
            self.note("notes", "unsupported", "xml2db does not export master notes")
        self.strings("genres", "genres", "genre", "master_genre", "genre")
        self.strings("styles", "styles", "style", "master_style", "style")
        self.credits()
        self.videos()

    def credits(self) -> None:
        known = {"id", "name", "anv", "join", "role", "tracks"}
        source = [
            (self.rid(record), credit, position)
            for record in self.records
            for position, credit in enumerate(
                self.items(record, "artists", "artist"), 1
            )
        ]
        model = [
            (self.rid(record), credit, position)
            for record in self.kept
            for position, credit in enumerate(
                self.items(record, "artists", "artist", last=self.xml2db), 1
            )
        ]
        for _, credit, _ in source:
            self.unknown.update(
                f"artists/artist/{child.tag}"
                for child in credit
                if child.tag not in known
            )

        def artist_id(credit: ET.Element) -> Any:
            return _integer(_texts(credit, "id")[-1])

        table = "master_artist" if self.xml2db else "master_artists"
        self.compare(
            "artists.id",
            [
                (rid, _integer(v))
                for rid, credit, _ in source
                for v in _texts(credit, "id")
            ],
            [(rid, self.number(artist_id(credit))) for rid, credit, _ in model],
            self.rows(table, "master_id", "artist_id"),
            core=True,
        )
        columns = {"name": "name", "anv": "anv", "join": "join", "role": None}
        if self.xml2db:
            columns = {
                "name": "artist_name",
                "anv": "anv",
                "join": "join_string",
                "role": "role",
            }
        for tag, column in columns.items():
            if column is None:
                if any(credit.find(tag) is not None for _, credit, _ in source):
                    self.note(
                        f"artists.{tag}",
                        "unsupported",
                        "discogskit does not load master credit roles",
                    )
                continue
            self.compare(
                f"artists.{tag}",
                [
                    (rid, artist_id(credit), v)
                    for rid, credit, _ in source
                    for v in _texts(credit, tag)
                ],
                [
                    (
                        rid,
                        self.number(artist_id(credit)),
                        self.text(_texts(credit, tag)[-1]),
                    )
                    for rid, credit, _ in model
                ],
                self.rows(table, "master_id", "artist_id", column),
                core=tag == "name",
            )
        if any(credit.find("tracks") is not None for _, credit, _ in source):
            self.note("artists.tracks", "unsupported", "No master credit tracks column")
        if self.xml2db:
            self.compare(
                "artists.position",
                [
                    (rid, position, artist_id(credit))
                    for rid, credit, position in source
                ],
                [
                    (rid, position, self.number(artist_id(credit)))
                    for rid, credit, position in model
                ],
                self.rows(table, "master_id", "position", "artist_id"),
            )
        else:
            self.note(
                "artists.position",
                "unsupported",
                "No ordinal column: credit order is not recoverable by query",
            )

    def videos(self) -> None:
        source = [
            (self.rid(record), video)
            for record in self.records
            for video in self.items(record, "videos", "video")
        ]
        model = [
            (self.rid(record), video)
            for record in self.kept
            for video in self.items(record, "videos", "video", last=self.xml2db)
        ]
        for _, video in source:
            self.unknown.update(
                f"videos/video/{c.tag}"
                for c in video
                if c.tag not in {"title", "description"}
            )
            self.unknown.update(
                f"videos/video/@{a}"
                for a in video.attrib
                if a not in {"src", "duration", "embed"}
            )

        def src(video: ET.Element) -> str | None:
            return self.text(video.get("src"))

        def embed(video: ET.Element) -> Any:
            value = video.get("embed")
            return (
                {"true": True, "false": False}.get(value, value)
                if value is not None
                else None
            )

        def old_embed(video: ET.Element) -> Any:
            return video.get("embed") == "true" if video.get("embed") else None

        table = "master_video" if self.xml2db else "master_videos"
        column = "uri" if self.xml2db else "src"
        self.compare(
            "videos.src",
            [(rid, video.get("src")) for rid, video in source],
            [(rid, src(video)) for rid, video in model],
            self.rows(table, "master_id", column),
        )
        for tag in ("title", "description"):
            self.compare(
                f"videos.{tag}",
                [
                    (rid, video.get("src"), v)
                    for rid, video in source
                    for v in _texts(video, tag)
                ],
                [
                    (rid, src(video), self.text(_texts(video, tag)[-1]))
                    for rid, video in model
                ],
                self.rows(table, "master_id", column, tag),
            )
        self.compare(
            "videos.duration",
            [
                (rid, video.get("src"), _integer(video.get("duration")))
                for rid, video in source
            ],
            [
                (rid, src(video), self.number(_integer(video.get("duration"))))
                for rid, video in model
            ],
            self.rows(table, "master_id", column, "duration"),
        )
        if not self.xml2db:
            self.compare(
                "videos.embed",
                [(rid, video.get("src"), embed(video)) for rid, video in source],
                [
                    (
                        rid,
                        src(video),
                        old_embed(video) if self.previous else embed(video),
                    )
                    for rid, video in model
                ],
                self.rows(table, "master_id", column, "embed"),
            )
            self.note(
                "videos.position",
                "unsupported",
                "No ordinal column: video order is not recoverable by query",
            )
            return
        if any(video.get("embed") is not None for _, video in source):
            self.note("videos.embed", "unsupported", "xml2db has no embed column")

        self.compare(
            "videos.position",
            _positioned((rid, video.get("src")) for rid, video in source),
            _positioned((rid, src(video)) for rid, video in model),
            self.ordered(table, "master_id", column),
        )

    def uncovered(self) -> None:
        if any(record.find("images") is not None for record in self.records):
            if self.xml2db:
                self.note("images", "unverified", "Image rows are not compared")
            else:
                self.note("images", "unsupported", "discogskit does not load images")
        attributes = {"id"} if self.entity == "masters" else set()
        for record in self.records:
            self.unknown.update(
                child.tag for child in record if child.tag not in _KNOWN[self.entity]
            )
            self.unknown.update(
                f"@{name}" for name in record.attrib if name not in attributes
            )
        for path in sorted(self.unknown):
            self.note(
                f"unknown.{path}", "unverified", "Present in the XML but not compared"
            )


def check(
    entity: str, records: list[ET.Element], tables: Rows, tool: str, evidence: Evidence
) -> None:
    """Record how ``tool`` represents each field of the artists, labels or masters ``records``."""
    comparison = _Comparison(entity, records, tables, tool, evidence)
    {
        "artists": comparison.artists,
        "labels": comparison.labels,
        "masters": comparison.masters,
    }[entity]()
    comparison.uncovered()
