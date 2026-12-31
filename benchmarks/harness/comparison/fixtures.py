"""Small, referentially closed inputs for adapter checks, independent of the tools under test."""

from __future__ import annotations

import gzip
from dataclasses import dataclass
from io import BytesIO


@dataclass(frozen=True)
class Dump:
    entity: str
    ids: tuple[int, ...]
    payload: bytes

    @property
    def filename(self) -> str:
        return f"discogs_20000101_{self.entity}.xml.gz"


def _dump(entity: str, ids: tuple[int, ...], records: str) -> Dump:
    # The oldest splitter includes the newline after each closing tag in the record boundary.
    xml = f'<?xml version="1.0" encoding="UTF-8"?>\n<{entity}>\n{records}</{entity}>\n'
    stream = BytesIO()
    with gzip.GzipFile(fileobj=stream, mode="wb", mtime=0, compresslevel=9) as archive:
        archive.write(xml.encode())
    return Dump(entity, ids, stream.getvalue())


_DUMPS = (
    _dump(
        "artists",
        (11, 12),
        """\
<artist><id>11</id><name>River</name><aliases><name id="12">Brook</name></aliases></artist>
<artist><id>12</id><name>Brook</name></artist>
""",
    ),
    _dump(
        "labels",
        (21, 22),
        """\
<label><id>21</id><name>Delta</name><sublabels><label id="22">Estuary</label></sublabels></label>
<label><id>22</id><name>Estuary</name><parentLabel id="21">Delta</parentLabel></label>
""",
    ),
    _dump(
        "masters",
        (31,),
        """\
<master id="31">
  <main_release>41</main_release><title>Current</title><year>1999</year>
  <artists><artist><id>11</id><name>River</name></artist></artists>
  <genres><genre>Electronic</genre></genres>
</master>
""",
    ),
    _dump(
        "releases",
        (41,),
        """\
<release id="41" status="Accepted">
  <title>Current</title><master_id is_main_release="true">31</master_id>
  <artists><artist><id>11</id><name>River</name></artist></artists>
  <extraartists><artist><id>12</id><name>Brook</name><role>Producer</role></artist></extraartists>
  <labels><label id="22" name="Estuary" catno="EST001"/></labels>
  <tracklist><track><position>A1</position><title>Flow</title><duration>3:20</duration></track></tracklist>
</release>
""",
    ),
)


def inputs(workload: str) -> tuple[Dump, ...]:
    if workload == "complete":
        return _DUMPS
    for dump in _DUMPS:
        if dump.entity == workload:
            return (dump,)
    raise ValueError(f"Unknown comparison workload: {workload}")
