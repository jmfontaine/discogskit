"""The tables, keys and indexes a load created, checked against audited catalogs of the pinned tools.

Objects are matched by table and columns, never by name, and each tool only against its own catalog: a different
set of native objects is a difference in capability, not a defect.
"""

from __future__ import annotations

import json
import subprocess
from collections import Counter
from collections.abc import Iterator
from typing import Any

from . import adapters, postgres

# The three discogskit builds create the same objects, for the selected entities only. Each has a root
# table keyed on id and child tables indexed on one link column, which also carries the optional foreign key.
_DISCOGSKIT = {
    "artists": ("artist_id", ("artist_aliases", "artist_groups", "artist_members")),
    "labels": ("label_id", ("label_sublabels",)),
    "masters": ("master_id", ("master_artists", "master_videos")),
    "releases": (
        "release_id",
        (
            "release_artists",
            "release_companies",
            "release_extraartists",
            "release_formats",
            "release_identifiers",
            "release_labels",
            "release_series",
            "release_track_artists",
            "release_track_extraartists",
            "release_tracks",
            "release_videos",
        ),
    ),
}

# discogs-xml2db runs its SQL scripts whole, so every table exists whatever the selection.
# Table: (has a primary key on id, indexed columns, {foreign key column: referenced table}).
_XML2DB: dict[str, tuple[bool, tuple[str, ...], dict[str, str]]] = {
    "artist": (True, (), {}),
    "artist_alias": (
        False,
        ("artist_id",),
        {"artist_id": "artist", "alias_artist_id": "artist"},
    ),
    "artist_group": (False, ("artist_id", "group_id"), {"artist_id": "artist"}),
    "artist_image": (False, (), {}),
    "artist_namevariation": (True, ("artist_id",), {"artist_id": "artist"}),
    "artist_url": (True, ("artist_id",), {"artist_id": "artist"}),
    "group_member": (
        False,
        ("group_artist_id", "member_artist_id"),
        {"group_artist_id": "artist"},
    ),
    "label": (True, ("parent_id",), {"parent_id": "label"}),
    "label_image": (False, (), {}),
    "label_url": (True, ("label_id",), {"label_id": "label"}),
    "master": (True, (), {}),
    "master_artist": (True, ("artist_id", "master_id"), {"master_id": "master"}),
    "master_genre": (True, ("master_id",), {"master_id": "master"}),
    "master_image": (False, (), {}),
    "master_style": (True, ("master_id",), {"master_id": "master"}),
    "master_video": (True, ("master_id",), {"master_id": "master"}),
    "release": (True, ("master_id",), {}),
    "release_artist": (
        True,
        ("artist_id", "release_id"),
        {"artist_id": "artist", "release_id": "release"},
    ),
    "release_company": (
        True,
        ("company_id", "release_id"),
        {"company_id": "label", "release_id": "release"},
    ),
    "release_format": (True, ("release_id",), {"release_id": "release"}),
    "release_genre": (True, ("release_id",), {"release_id": "release"}),
    "release_identifier": (True, ("release_id",), {"release_id": "release"}),
    "release_image": (False, (), {}),
    "release_label": (
        True,
        ("label_id", "release_id"),
        {"label_id": "label", "release_id": "release"},
    ),
    "release_style": (False, ("release_id",), {"release_id": "release"}),
    "release_track": (
        True,
        ("parent", "release_id", "sequence", "title"),
        {"release_id": "release"},
    ),
    "release_track_artist": (
        True,
        ("artist_id", "release_id", "track_id", "track_sequence"),
        {"artist_id": "artist", "release_id": "release"},
    ),
    "release_video": (True, ("release_id",), {"release_id": "release"}),
}

# Every schema but PostgreSQL's own, so an object outside public cannot go unnoticed.
_QUERY = """
WITH relations AS (
    SELECT c.oid, c.relkind AS kind, c.relpersistence AS persistence,
        CASE n.nspname WHEN 'public' THEN c.relname::text ELSE n.nspname || '.' || c.relname END AS name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
)
SELECT json_build_object(
    'tables', (SELECT coalesce(json_agg(t ORDER BY t."table"), '[]') FROM (
        SELECT name AS "table", kind, persistence FROM relations WHERE kind IN ('r', 'p', 'v', 'm', 'f')
    ) t),
    'indexes', (SELECT coalesce(json_agg(t ORDER BY t."table", t.name), '[]') FROM (
        SELECT r.name AS "table", x.relname AS name, am.amname AS method, i.indisprimary AS "primary",
            i.indisunique AS "unique", i.indisvalid AS valid, i.indimmediate AS immediate,
            i.indpred IS NOT NULL AS partial, i.indnkeyatts AS key_columns,
            ARRAY(
                SELECT coalesce(a.attname::text, '<expression>')
                FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, position)
                LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                ORDER BY k.position
            ) AS columns
        FROM pg_index i
        JOIN relations r ON r.oid = i.indrelid
        JOIN pg_class x ON x.oid = i.indexrelid
        JOIN pg_am am ON am.oid = x.relam
    ) t),
    'foreign_keys', (SELECT coalesce(json_agg(t ORDER BY t."table", t.name), '[]') FROM (
        SELECT r.name AS "table", c.conname AS name, f.name AS target_table,
            c.convalidated AS validated, c.conenforced AS enforced, c.condeferrable AS "deferrable",
            c.confupdtype AS on_update, c.confdeltype AS on_delete, c.confmatchtype AS match,
            ARRAY(
                SELECT a.attname
                FROM unnest(c.conkey) WITH ORDINALITY k(attnum, position)
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
                ORDER BY k.position
            ) AS columns,
            ARRAY(
                SELECT a.attname
                FROM unnest(c.confkey) WITH ORDINALITY k(attnum, position)
                JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum
                ORDER BY k.position
            ) AS target_columns
        FROM pg_constraint c
        JOIN relations r ON r.oid = c.conrelid
        JOIN relations f ON f.oid = c.confrelid
        WHERE c.contype = 'f'
    ) t)
)
"""

_KINDS = {
    "f": "foreign table",
    "m": "materialized view",
    "p": "partitioned table",
    "r": "table",
    "v": "view",
}


def _catalog(
    plan: adapters.Plan,
) -> Iterator[tuple[str, bool, tuple[str, ...], dict[str, str]]]:
    """The entries of ``_XML2DB``'s shape for each table this load must create."""
    if plan.tool in ("xml2db-dotnet", "xml2db-python"):
        for table, entry in _XML2DB.items():
            yield table, *entry
    elif plan.tool in ("discogskit-main", "discogskit-previous", "discogskit-stable"):
        for dump in plan.inputs:
            column, children = _DISCOGSKIT[dump.entity]
            yield dump.entity, True, (), {}
            for child in children:
                yield child, False, (column,), {column: dump.entity}
    else:
        raise ValueError(f"No audited object catalog for {plan.tool}")


def _expected(plan: adapters.Plan) -> Iterator[str]:
    persistence = "unlogged" if plan.profile == "unlogged" else "logged"
    for table, primary_key, indexed, references in _catalog(plan):
        yield f"{persistence} table {table}"
        if primary_key:
            yield f"primary key {table}(id)"
        for column in indexed:
            yield f"index {table}({column})"
        if plan.profile == "foreign-keys":
            for column, target in references.items():
                yield f"foreign key {table}({column}) -> {target}(id)"


def _words(*words: str) -> str:
    return " ".join(filter(None, words))


def _actual(observed: dict[str, Any]) -> Iterator[str]:
    """Describe objects like ``_expected``, adding every property that departs from a plain one."""
    for table in observed["tables"]:
        persistence = "unlogged" if table["persistence"] == "u" else "logged"
        yield f"{persistence} {_KINDS[table['kind']]} {table['table']}"
    for index in observed["indexes"]:
        keys = index["key_columns"]
        included = ", ".join(index["columns"][keys:])
        yield _words(
            "primary key" if index["primary"] else "index",
            f"{index['table']}({', '.join(index['columns'][:keys])})",
            f"include ({included})" if included else "",
            f"using {index['method']}" if index["method"] != "btree" else "",
            "unique" if index["unique"] and not index["primary"] else "",
            "partial" if index["partial"] else "",
            "" if index["valid"] else "not valid",
            "" if index["immediate"] else "deferrable",
        )
    for key in observed["foreign_keys"]:
        yield _words(
            f"foreign key {key['table']}({', '.join(key['columns'])})",
            f"-> {key['target_table']}({', '.join(key['target_columns'])})",
            "" if key["validated"] else "not validated",
            "" if key["enforced"] else "not enforced",
            "deferrable" if key["deferrable"] else "",
            f"on update {key['on_update']}" if key["on_update"] != "a" else "",
            f"on delete {key['on_delete']}" if key["on_delete"] != "a" else "",
            f"match {key['match']}" if key["match"] != "s" else "",
        )


def inspect(plan: adapters.Plan, db: postgres.Database) -> dict[str, Any]:
    """Return the loaded database's native objects and how they differ from the tool's catalog.

    Raises ``VerificationError`` if they cannot be read. The client's message names private paths, so it is dropped.
    """
    expected = Counter(_expected(plan))
    try:
        observed = json.loads(db.query(_QUERY))
    except (TimeoutError, subprocess.TimeoutExpired):
        raise
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        raise adapters.VerificationError(
            "Cannot read native database objects"
        ) from None
    actual = Counter(_actual(observed))
    differences = [
        f"{label} {description}"
        for label, objects in (
            ("missing", expected - actual),
            ("unexpected", actual - expected),
        )
        for description in sorted(objects.elements())
    ]
    return {
        "valid": not differences,
        "differences": differences,
        "tables": observed["tables"],
        "primary_keys": [index for index in observed["indexes"] if index["primary"]],
        "indexes": [index for index in observed["indexes"] if not index["primary"]],
        "foreign_keys": observed["foreign_keys"],
    }
