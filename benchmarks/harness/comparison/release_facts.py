"""Compare release XML, read independently of every parser, with the native tables each tool loads.

A mismatch counts as transformed or partial only when the loaded values are exactly what the tool's pinned parser is
known to store. Release credits, labels and the like also get a whole-row check, so values can't swap between rows.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator
from typing import Any, NamedTuple
from xml.etree.ElementTree import Element

from .evidence import Evidence, Rows, _bag

# Stored by discogskit 0.1.0 and by the .NET exporter at one sub-track level only.
_SHALLOW = ("discogskit-previous", "xml2db-dotnet")
_TOOLS = (
    "discogskit-main",
    "discogskit-previous",
    "discogskit-stable",
    "xml2db-dotnet",
    "xml2db-python",
)
_CANONICAL = re.compile("0|-?[1-9][0-9]*")
_INTEGER = re.compile("[+-]?[0-9]+")
_MISSING = "<missing column>"


class Column(NamedTuple):
    name: str
    source: str  # "@attribute", "child" or "child/@attribute"
    discogskit: str | None
    xml2db: str | None
    kind: str = "text"
    core: bool = False


# One item of a collection: its key, its position among its siblings, its element and whether the tool keeps it.
_Item = tuple[tuple[Any, ...], int | None, Element, bool]
# One loaded row of a collection: its key, its stored position and the row itself.
_Row = tuple[tuple[Any, ...], Any, dict[str, Any]]


def _credits(
    join: str | None, role: str | None, tracks: str | None
) -> tuple[Column, ...]:
    """Credit columns. The arguments name discogskit's, which differ between the credit tables."""
    return (
        Column("id", "id", "artist_id", "artist_id", "int", True),
        Column("name", "name", "name", "artist_name", core=True),
        Column("anv", "anv", "anv", "anv"),
        Column("join", "join", join, "join_string"),
        Column("role", "role", role, "role"),
        Column("tracks", "tracks", tracks, "tracks"),
    )


_RELEASE = (
    Column("id", "@id", "id", "id", "int", True),
    Column("status", "@status", "status", "status", "attribute"),
    Column("title", "title", "title", "title", core=True),
    Column("country", "country", "country", "country"),
    Column("released", "released", "released", "released"),
    Column("notes", "notes", "notes", "notes"),
    Column("data_quality", "data_quality", "data_quality", "data_quality"),
    Column("master_id", "master_id", "master_id", "master_id", "int", True),
    Column(
        "is_main_release",
        "master_id/@is_main_release",
        "is_main_release",
        None,
        "bool",
    ),
)
# Container element, discogskit table, discogskit credit columns and whether xml2db flags the rows as extra.
_CREDITS = (
    ("artists", "release_artists", _credits("join", None, None), False),
    ("extraartists", "release_extraartists", _credits(None, "role", "tracks"), True),
)
_TRACK_CREDITS = (
    ("artists", "release_track_artists", _credits("join", None, None), False),
    ("extraartists", "release_track_extraartists", _credits(None, "role", None), True),
)
_TRACK = (
    Column("position", "position", "position", "position"),
    Column("title", "title", "title", "title", core=True),
    Column("duration", "duration", "duration", "duration"),
)
# Name, XML path, discogskit table, xml2db table and columns.
_COLLECTIONS = (
    (
        "labels",
        "labels/label",
        "release_labels",
        "release_label",
        (
            Column("id", "@id", "label_id", "label_id", "int", True),
            Column("name", "@name", "name", "label_name", core=True),
            Column("catno", "@catno", "catno", "catno"),
        ),
    ),
    (
        "series",
        "series/series",
        "release_series",
        None,
        (
            Column("id", "@id", "series_id", None, "int", True),
            Column("name", "@name", "name", None, core=True),
            Column("catno", "@catno", "catno", None),
        ),
    ),
    (
        "formats",
        "formats/format",
        "release_formats",
        "release_format",
        (
            Column("name", "@name", "name", "name"),
            Column("qty", "@qty", "qty", "qty", "qty"),
            Column("text", "@text", "text", "text_string"),
            Column(
                "descriptions",
                "descriptions",
                "descriptions",
                "descriptions",
                "descriptions",
            ),
        ),
    ),
    (
        "identifiers",
        "identifiers/identifier",
        "release_identifiers",
        "release_identifier",
        (
            Column("type", "@type", "type", "type"),
            Column("description", "@description", "description", "description"),
            Column("value", "@value", "value", "value"),
        ),
    ),
    (
        "videos",
        "videos/video",
        "release_videos",
        "release_video",
        (
            Column("src", "@src", "src", "uri"),
            Column("duration", "@duration", "duration", "duration", "duration"),
            Column("title", "title", "title", "title"),
            Column("description", "description", "description", "description"),
            Column("embed", "@embed", "embed", None, "embed"),
        ),
    ),
    (
        "companies",
        "companies/company",
        "release_companies",
        "release_company",
        (
            Column("id", "id", "company_id", "company_id", "int", True),
            Column("name", "name", "name", "company_name", core=True),
            Column("catno", "catno", "catno", None),
            Column(
                "entity_type",
                "entity_type",
                "entity_type",
                "entity_type",
                "entity_type",
            ),
            Column(
                "entity_type_name",
                "entity_type_name",
                "entity_type_name",
                "entity_type_name",
            ),
            Column("resource_url", "resource_url", None, "uri"),
        ),
    ),
    (
        "images",
        "images/image",
        None,
        "release_image",
        (
            Column("type", "@type", None, "type"),
            Column("width", "@width", None, "width", "int"),
            Column("height", "@height", None, "height", "int"),
            Column("uri", "@uri", None, None),
            Column("uri150", "@uri150", None, None),
        ),
    ),
)


def _texts(element: Element, container: str, item: str) -> list[str] | None:
    """The texts of a list element, or None without its container."""
    found = element.findall(container)
    if not found:
        return None
    return [child.text or "" for parent in found for child in parent.findall(item)]


def _value(element: Element, column: Column) -> Any:
    """The source value: None when absent, and every copy when an element that should be single is repeated."""
    if column.kind == "descriptions":
        return _texts(element, "descriptions", "description")
    if column.source.startswith("@"):
        return element.get(column.source[1:])
    tag, _, attribute = column.source.partition("/@")
    values = [
        value
        for child in element.findall(tag)
        if (value := child.get(attribute) if attribute else child.text or "")
        is not None
    ]
    if len(values) > 1:
        return values
    return values[0] if values else None


def _number(raw: Any) -> Any:
    if isinstance(raw, str) and _INTEGER.fullmatch(raw):
        return int(raw)
    return raw


def _exact(kind: str, raw: Any) -> Any:
    """The source value in the database type that loses nothing; leading zeros and the like stay text."""
    if isinstance(raw, str):
        if kind in ("duration", "int") and _CANONICAL.fullmatch(raw):
            return int(raw)
        if kind in ("bool", "embed"):
            return {"false": False, "true": True}.get(raw, raw)
    return raw


def _native(kind: str, tool: str, raw: Any) -> tuple[Any, bool]:
    """What the tool's parser is known to store, and whether that loses part of the source."""
    previous = tool == "discogskit-previous"
    xml2db = tool.startswith("xml2db-")
    if kind in ("descriptions", "list"):
        values = raw or []
        if previous:
            return [value for value in values if value], "" in values
        if not xml2db:
            return raw, False
        kept = [value for value in values if value.strip()]
        lossy = len(kept) < len(values)
        if kind == "list":
            return [value.strip() for value in kept] or None, lossy
        if tool == "xml2db-python":
            kept = [value.strip() for value in kept]
        lossy = lossy or any(";" in value for value in kept)
        return "; ".join(kept).strip() or None, lossy

    # Every other native parser keeps the last copy of a repeated element.
    lossy = isinstance(raw, list)
    if lossy:
        raw = raw[-1]
    if previous:
        if kind == "duration":
            try:
                return int(raw or "0"), lossy
            except ValueError:
                return 0, True
        if kind in ("bool", "embed"):
            lossy = lossy or raw not in (None, "false", "true")
            return (None if raw is None and kind == "bool" else raw == "true"), lossy
        if kind == "int":
            return (_number(raw.strip()) if raw else None), lossy
        return raw or "", lossy
    if not xml2db:
        if kind in ("duration", "int"):
            return _number(raw), lossy
        return _exact(kind, raw), lossy
    if raw is None:
        return None, lossy
    if kind == "attribute" and tool == "xml2db-python":
        return raw or None, lossy
    value: Any = raw.strip()
    if kind in ("duration", "int"):
        value = _number(value)
    elif kind == "entity_type" and tool == "xml2db-python":
        value = str(_number(value)) if value else value
    return (None if value == "" else value), lossy


def _compare(
    evidence: Evidence,
    field: str,
    expected: list[tuple[Any, ...]],
    native: list[tuple[Any, ...]],
    actual: list[tuple[Any, ...]],
    *,
    core: bool = False,
    lossy: bool = False,
) -> None:
    difference, reason = None, ""
    if _bag(native) == _bag(actual):
        difference = "partial" if lossy else "transformed"
        reason = "Matches the tool's known conversion of the source" + (
            ", which loses part of it" if lossy else ""
        )
    evidence.check(
        field, expected, actual, core=core, difference=difference, reason=reason
    )


def _collection(
    evidence: Evidence,
    name: str,
    columns: tuple[Column, ...],
    items: list[_Item],
    rows: list[_Row] | None,
    tool: str,
    *,
    ordered: bool = False,
) -> None:
    family = "xml2db" if tool.startswith("xml2db-") else "discogskit"
    # Per item: key and position prefix, whether the tool keeps it, then one (exact, native, lossy) per column.
    facts: list[tuple[tuple[Any, ...], tuple[Any, ...], bool]] = [
        (key, (position,) if ordered else (), kept) for key, position, _, kept in items
    ]
    dropped = not all(kept for _, _, kept in facts)
    wanted_rows: list[list[Any]] = [[] for _ in items]
    native_rows: list[list[Any]] = [[] for _ in items]
    found_rows: list[list[Any]] = [[] for _ in rows or ()]
    any_lossy = dropped
    core_columns = []
    width = 0

    for column in columns:
        field = f"{name}.{column.name}"
        target = getattr(column, family)
        if target is None:
            evidence.note(field, "unsupported", f"No {family} column")
            continue
        if column.core:
            core_columns.append(width)
        width += 1
        kind = column.kind
        if kind == "qty":
            # discogskit keeps the text; xml2db loads it into NUMERIC.
            kind = "int" if family == "xml2db" else "text"
        expected, native, lossy = [], [], dropped
        for index, ((key, _, kept), (_, _, element, _)) in enumerate(
            zip(facts, items, strict=True)
        ):
            raw = _value(element, column)
            exact = _exact(kind, raw)
            expected.append((*key, exact))
            wanted_rows[index].append(exact)
            if not kept:
                continue
            stored, loses = _native(kind, tool, raw)
            native.append((*key, stored))
            native_rows[index].append(stored)
            lossy = lossy or loses
        if rows is None:
            actual = [("<missing table>",)]
        else:
            actual = []
            for index, (key, _, row) in enumerate(rows):
                stored = row.get(target, _MISSING)
                actual.append((*key, stored))
                found_rows[index].append(stored)
        _compare(
            evidence,
            field,
            expected,
            native,
            actual,
            core=column.core,
            lossy=lossy,
        )
        any_lossy = any_lossy or lossy

    # A change to notes must not count as a changed title. Still catch swaps
    # between credits even when all individual column multisets match.
    if core_columns and (ordered or len(core_columns) > 1) and rows is not None:
        evidence.check(
            f"{name}.core",
            (
                (*key, *position, *(values[i] for i in core_columns))
                for (key, position, _), values in zip(facts, wanted_rows, strict=True)
            ),
            (
                (
                    *key,
                    *((position,) if ordered else ()),
                    *(values[i] for i in core_columns),
                )
                for (key, position, _), values in zip(rows, found_rows, strict=True)
            ),
            core=True,
        )

    _compare(
        evidence,
        name,
        [
            (*key, *position, *values)
            for (key, position, _), values in zip(facts, wanted_rows, strict=True)
        ],
        [
            (*key, *position, *values)
            for (key, position, kept), values in zip(facts, native_rows, strict=True)
            if kept
        ],
        [("<missing table>",)]
        if rows is None
        else [
            (*key, *((position,) if ordered else ()), *values)
            for (key, position, _), values in zip(rows, found_rows, strict=True)
        ],
        lossy=any_lossy,
    )


def _words(
    evidence: Evidence,
    name: str,
    records: list[tuple[Any, Element]],
    tables: Rows,
    tool: str,
) -> None:
    """Genres and styles: arrays in discogskit, child tables in xml2db."""
    item = name.removesuffix("s")
    xml2db = tool.startswith("xml2db-")
    # xml2db's style table has no id, so its order can't be recovered.
    unordered = xml2db and name == "styles"

    def arrange(values: Any) -> Any:
        return sorted(values, key=repr) if unordered and values else values

    expected, native, lossy = [], [], False
    for rid, record in records:
        raw = _texts(record, name, item)
        stored, loses = _native("list", tool, raw)
        expected.append((rid, arrange(raw)))
        native.append((rid, arrange(stored)))
        lossy = lossy or loses

    table = f"release_{item}" if xml2db else "releases"
    rows = tables.get(table)
    if rows is None:
        actual = [("<missing table>",)]
    elif xml2db:
        if not unordered:
            rows = sorted(rows, key=lambda row: row.get("id") or 0)
        groups: dict[Any, list[Any]] = {}
        for row in rows:
            groups.setdefault(row.get("release_id"), []).append(row.get(item, _MISSING))
        rids = [rid for rid, _ in records]
        actual = [(rid, arrange(groups.get(rid))) for rid in rids]
        actual += [
            (rid, arrange(values))
            for rid, values in groups.items()
            if rid not in set(rids)
        ]
    else:
        actual = [(row.get("id"), row.get(name, _MISSING)) for row in rows]
    _compare(evidence, f"releases.{name}", expected, native, actual, lossy=lossy)
    if unordered:
        evidence.note(f"releases.{name}.order", "unsupported", "No ordering column")


def _walk(
    parents: list[Element], prefix: tuple[int, ...] = ()
) -> Iterator[tuple[tuple[int, ...], Element]]:
    """Tracks in document order with their logical path: (2, 1) is the second track's first sub-track."""
    tracks = (track for parent in parents for track in parent.findall("track"))
    for number, track in enumerate(tracks, 1):
        path = (*prefix, number)
        yield path, track
        yield from _walk(track.findall("sub_tracks"), path)


def _paths(
    rows: list[dict[str, Any]], tool: str
) -> list[tuple[tuple[Any, ...], dict[str, Any]]]:
    """Turn each tool's track numbering and parent references back into logical paths."""
    if tool.startswith("discogskit-"):
        order, parent, ref = "track_idx", "parent_idx", "track_idx"
    else:
        order, parent = "sequence", "parent"
        ref = "track_id" if tool == "xml2db-dotnet" else "sequence"
    found: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    siblings: Counter[tuple[Any, tuple[Any, ...]]] = Counter()
    by_ref: dict[tuple[Any, str], tuple[Any, ...]] = {}

    def sort_key(row: dict[str, Any]) -> tuple[str, int]:
        number = row.get(order)
        return str(row.get("release_id")), number if isinstance(number, int) else -1

    for row in sorted(rows, key=sort_key):
        rid = row.get("release_id")
        above = row.get(parent, _MISSING)
        if above is None:
            base: tuple[Any, ...] = ()
        else:
            base = by_ref.get((rid, str(above)), ("orphan",))
        siblings[rid, base] += 1
        path = (*base, siblings[rid, base])
        by_ref[rid, str(row.get(ref))] = path
        found.append((path, row))
    return found


def _tracks(
    evidence: Evidence, records: list[tuple[Any, Element]], tables: Rows, tool: str
) -> None:
    xml2db = tool.startswith("xml2db-")
    shallow = tool in _SHALLOW
    items: list[_Item] = [
        ((rid, path), None, track, not shallow or len(path) <= 2)
        for rid, record in records
        for path, track in _walk(record.findall("tracklist"))
    ]
    table = tables.get("release_track" if xml2db else "release_tracks")
    paths = None if table is None else _paths(table, tool)
    rows: list[_Row] | None = None
    if paths is not None:
        rows = [((row.get("release_id"), path), None, row) for path, row in paths]

    _compare(
        evidence,
        "releases.tracks.hierarchy",
        [key for key, _, _, _ in items],
        [key for key, _, _, kept in items if kept],
        [("<missing table>",)] if rows is None else [key for key, _, _ in rows],
        lossy=not all(kept for _, _, _, kept in items),
    )
    _collection(evidence, "releases.tracks", _TRACK, items, rows, tool)

    # The reference credit rows hold: discogskit's per-release index or xml2db's generated id.
    ref = "track_id" if xml2db else "track_idx"
    links: dict[tuple[Any, str], tuple[tuple[Any, ...], Any]] = {}
    for path, row in paths or ():
        key = row.get("release_id"), str(row.get(ref))
        links[key] = (
            (("ambiguous",), None) if key in links else (path, row.get("sequence"))
        )

    for container, discogskit_table, columns, extra in _TRACK_CREDITS:
        credits: list[_Item] = [
            (key, position, artist, kept)
            for key, _, track, kept in items
            for position, artist in enumerate(
                track.findall(f"{container}/artist"), start=1
            )
        ]
        loaded = tables.get("release_track_artist" if xml2db else discogskit_table)
        credit_rows: list[_Row] | None = None
        if loaded is not None:
            credit_rows = []
            for row in loaded:
                if xml2db and bool(row.get("extra")) != extra:
                    continue
                rid = row.get("release_id")
                path, sequence = links.get(
                    (rid, str(row.get(ref))), (("unmapped",), None)
                )
                if (
                    xml2db
                    and sequence is not None
                    and str(row.get("track_sequence")) != str(sequence)
                ):
                    path = ("inconsistent",)
                credit_rows.append(((rid, path), row.get("position"), row))
        name = f"releases.tracks.{container}"
        _collection(evidence, name, columns, credits, credit_rows, tool, ordered=xml2db)
        if not xml2db:
            evidence.note(f"{name}.order", "unsupported", "No ordering column")


def _known_paths() -> set[str]:
    """XML paths covered by the projections, with nested tracks treated like top-level tracks."""
    paths = {
        "genres/genre",
        "styles/style",
        "formats/format/descriptions/description",
        "tracklist/track/sub_tracks",
    }
    for prefix, columns in [("", _RELEASE), ("tracklist/track/", _TRACK)]:
        paths.update(prefix + column.source for column in columns)
    for _, path, _, _, columns in _COLLECTIONS:
        paths.update(f"{path}/{column.source}" for column in columns)
    for prefix, credits in [("", _CREDITS), ("tracklist/track/", _TRACK_CREDITS)]:
        for container, _, columns, _ in credits:
            paths.update(
                f"{prefix}{container}/artist/{column.source}" for column in columns
            )
    return {parent for path in paths for parent in _prefixes(path)}


def _prefixes(path: str) -> Iterator[str]:
    while path:
        yield path
        path = path.rpartition("/")[0]


_KNOWN = _known_paths()


def _unverified(records: list[Element], evidence: Evidence) -> None:
    unknown = set()
    stack = [("", record) for record in records]
    while stack:
        prefix, elem = stack.pop()
        for attr in elem.attrib:
            path = f"{prefix}@{attr}"
            if path not in _KNOWN:
                unknown.add(path)
        for child in elem:
            path = prefix + child.tag
            if path == "tracklist/track/sub_tracks/track":
                path = "tracklist/track"
            if path in _KNOWN:
                stack.append((path + "/", child))
            else:
                unknown.add(path)
    for path in sorted(unknown):
        evidence.note(
            f"releases.unknown.{path}", "unverified", "Present in XML but not compared"
        )


def check(
    entity: str, records: list[Element], tables: Rows, tool: str, evidence: Evidence
) -> None:
    if entity != "releases":
        raise ValueError(f"Not a release comparison: {entity}")
    if tool not in _TOOLS:
        raise ValueError(f"Unknown comparison tool: {tool}")
    xml2db = tool.startswith("xml2db-")
    _unverified(records, evidence)
    releases = [(_number(record.get("id")), record) for record in records]

    root = tables.get("release" if xml2db else "releases")
    _collection(
        evidence,
        "releases",
        _RELEASE,
        [((rid,), None, record, True) for rid, record in releases],
        None if root is None else [((row.get("id"),), None, row) for row in root],
        tool,
    )
    for name in ("genres", "styles"):
        _words(evidence, name, releases, tables, tool)

    for container, discogskit_table, columns, extra in _CREDITS:
        items: list[_Item] = [
            ((rid,), position, artist, True)
            for rid, record in releases
            for position, artist in enumerate(
                record.findall(f"{container}/artist"), start=1
            )
        ]
        loaded = tables.get("release_artist" if xml2db else discogskit_table)
        rows: list[_Row] | None = None
        if loaded is not None:
            rows = [
                ((row.get("release_id"),), row.get("position"), row)
                for row in loaded
                if not xml2db or bool(row.get("extra")) == extra
            ]
        name = f"releases.{container}"
        _collection(evidence, name, columns, items, rows, tool, ordered=xml2db)
        if not xml2db:
            evidence.note(f"{name}.order", "unsupported", "No ordering column")

    for collection, xml_path, discogskit_table, xml2db_table, columns in _COLLECTIONS:
        name = f"releases.{collection}"
        table = xml2db_table if xml2db else discogskit_table
        if table is None:
            family = "xml2db" if xml2db else "discogskit"
            evidence.note(name, "unsupported", f"No {family} table")
            continue
        items = [
            ((rid,), None, element, True)
            for rid, record in releases
            for element in record.findall(xml_path)
        ]
        loaded = tables.get(table)
        _collection(
            evidence,
            name,
            columns,
            items,
            None
            if loaded is None
            else [((row.get("release_id"),), None, row) for row in loaded],
            tool,
        )

    _tracks(evidence, releases, tables, tool)
