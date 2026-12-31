# discogskit

A fast tool for converting and loading [Discogs data dumps](https://www.discogs.com/data/) into Parquet, JSONL, SQLite,
and PostgreSQL.

## Why discogskit?

With one command, you can convert a dump to Parquet or JSONL for analysis without a database, or load it into
SQLite or PostgreSQL without setting up the schema yourself. We run unit and integration tests for every release.
See [Benchmarks](#benchmarks) for a PostgreSQL comparison with custom worker counts.

### Design priorities

When we have to make a tradeoff, we use this order:

1. **Data integrity.** Never trade correctness for speed. Reject invalid values in supported fields rather than
   silently changing them. Within a record, discogskit skips unhandled XML paths by default. Use `--strict` to
   report those paths and stop the run.
2. **Duration.** Minimize the time from starting the command to finishing the output, including decompression
   and database indexing.
3. **Memory.** Prefer lower memory use when it costs no time. When memory is tight, favor a slower run that
   finishes over a faster one that runs out of memory.
4. **Disk space.** Minimize temporary storage and output size without compromising the higher priorities.

Our goal is for most users to get fast results with the defaults. We should offer an override only when
measurements show that it helps users with a particular workload or hardware configuration.

## Installation

Requires Python 3.11+. Tested on Linux and macOS; Windows support is untested.

```bash
pipx install discogskit
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
# Install locally
uv tool install discogskit

# Run without installing
uvx discogskit
```

### AI coding agent skill

Install the skill so your AI coding agent can find and drive discogskit:

```bash
npx skills add jmfontaine/discogskit
```

The installed skill is a thin pointer. The usage guide ships inside the package, so it always matches the installed
version: `discogskit skills get core` prints it, `discogskit skills get core --full` adds every command and option,
the table schemas, the DDL `load` runs and example queries, and `discogskit skills path` prints where the files are.

## Usage

```text

 Usage: discogskit [OPTIONS] COMMAND [ARGS]...

 discogskit: Discogs Data Dumps Toolkit

╭─ Options ────────────────────────────────────────────────────────────────────────────────────╮
│ --version                     Show version and exit.                                         │
│ --install-completion          Install completion for the current shell.                      │
│ --show-completion             Show completion for the current shell, to copy it or customize │
│                               the installation.                                              │
│ --help                        Show this message and exit.                                    │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Commands ───────────────────────────────────────────────────────────────────────────────────╮
│ convert  Convert Discogs XML dumps into flat files (Parquet or JSONL).                       │
│ load     Load Discogs XML dumps into a database.                                             │
│ skills   List or print the bundled agent skills: usage guides matching this version.         │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯

```

Each run takes at most one dump per entity. A directory holding two months of one entity, a directory plus one of its
files, or the same file given twice stops the run before any work, e.g. with `two inputs for artists: <a> and <b>`.
Before the first entity starts, the run also checks every entity's output: without `--overwrite`, existing output for
any of them stops the run before anything is written.

The progress bar shows only on a terminal. When output goes to a pipe, a file or CI, a run prints one line per chunk as
it's written instead, as with `--no-progress`. With `--strict`, once an entity's records are parsed, the run prints a
`Strict` line for each path no parser handled: an element, such as `unhandled XML element <videos/video/foo> in
<master>`, an attribute, such as `unhandled XML attribute <videos/video/@foo> in <master>`, or text other than
whitespace that no parser reads, such as `unhandled XML text <urls/text()> in <artist>`: any in an element whose text
no parser reads, before its first child or after any, and any after a child in one whose text is read up to that child.
It then fails with `--strict: 1 unhandled XML path in <master>; see the Strict lines above` and exits 1. Like any
failed run, it stops before finishing that entity: `convert` doesn't move its files into the output directory, and
`load` builds no indexes, though the rows it wrote stay in the tables. Entities earlier in
the run are already done; later ones don't run. Without `--strict`, those elements, attributes and text are dropped
silently.

Both commands decompress each `.xml.gz` to a `.xml` next to it, and delete the `.xml` after a successful run unless
`--keep-xml` is set. A run that fails or is interrupted (including Ctrl+C) after decompression finished keeps the
`.xml`, and the next run reuses it instead of decompressing again. One stopped during decompression leaves no `.xml`.
discogskit rejects reserved flags and incorrect optional header checksums in every gzip member.
A truncated, corrupt or non-gzip `.xml.gz` stops the run with `failed to decompress <name> (truncated, corrupt, or
not a gzip file)`, followed by what the decompressor printed about it, if anything. Some truncated files make the
decompressor hang instead of failing: a decompression that produces no output for 60 seconds is reported the same way.
Runs on the same dump can overlap, e.g. a `convert` and a `load`: one decompresses while the others wait, then they all
read the same `.xml`. A run that finishes while another still reads it leaves it in place for that run. They coordinate
through a `<name>.xml.lock` file, which stays next to the dump; delete it only while no run is using that dump.

discogskit only reuses or deletes a `.xml` it decompressed itself. Next to each one it writes a `<name>.xml.discogskit`
marker recording the `.xml.gz` it came from (path, size and modification time) and the `.xml` itself (inode, size and
modification time), and removes the marker along with the `.xml`. A `.xml` is reused only when its marker matches both
it and the `.xml.gz` named on the command line. When only the `.xml.gz` differs, such as for a `--keep-xml` copy from an
older dump of the same name, or when a `.xml` with a marker is empty, it is decompressed again. The first run
after upgrading also rebuilds a recognized cache created before gzip header validation. Size and modification
time are a freshness check, not a content check: a different `.xml.gz` with the same path, size and modification time
would not be noticed, nor would a `.xml` edited in place that keeps its size and modification time.

When discogskit can't tell that it wrote the `.xml`, it doesn't read, replace or delete it. The run stops with one of
these messages:

- `<name>.xml exists but wasn't written by discogskit; move or delete it`: there is no marker, as for a `.xml` made with
  `gunzip -k`, or the file appeared while the run was checking or decompressing the dump.
- `<name>.xml was replaced or modified after discogskit wrote it; move or delete it`: the marker records another file.
  Copying a kept `.xml` to another disk or restoring it from a backup has the same effect. If the filesystem doesn't
  keep inode numbers stable, this can also happen to a `.xml` nobody replaced.
- `<name>.xml can't be confirmed as discogskit's (its marker, <name>.xml.discogskit, is damaged or from an older
  version); move or delete it`: older versions recorded only the `.xml.gz` in the marker, so a `.xml` they left behind
  stops the first run after an upgrade.

In each case, move the `.xml` to another directory or rename it if you want to keep it, or delete it if you don't, then
run the command again: it decompresses the `.xml.gz` anew. The marker can stay. If the `.xml` is replaced or modified
while a run uses it, that run leaves it in place when it finishes. Still, don't put a file at that path during a run:
discogskit checks right before it replaces or deletes the `.xml`, but a file that arrives between that check and the
next step is lost.

In every output format, a value missing from the XML is `NULL` (`null` in JSONL), while a text value that is present but
empty is an empty string: `<country/>` gives `""`, no `<country>` element gives `NULL`. List columns follow the same
rule: no `<genres>` element gives `NULL`, and an empty `<genre/>` stays in the list as `""`. Only each record's own
`id` and the keys linking child tables to their parent (`release_id`, `track_idx`, ...) are never `NULL`; ids that
reference other entities, such as `artist_id` or `label_id`, are `NULL` when the dump doesn't give one.

discogskit stores values exactly as the dump has them, including values that look like placeholders rather than real
data. Seen in the 2026-10-01 dump (other dumps may differ); the meanings are interpretations, not documented by
Discogs:

| Value | Where | Likely meaning |
|---|---|---|
| `0` | `releases.master_id` | the release has no master (no master has id 0) |
| `0` | `masters.year` | the year is unknown |
| `0` | `artist_id` in `release_extraartists`, `release_track_artists` and `release_track_extraartists` | no linked Discogs entity |
| `65535` | `duration` in `master_videos` and `release_videos` | possibly a value capped at the 16-bit maximum upstream rather than a real duration |

`release_artists.artist_id` and `release_companies.company_id` hold no `0` in that dump: a release artist or company
without an id has `NULL` there.

Filter them in your queries where they matter, e.g. `WHERE master_id <> 0`.

No output guarantees a row order: use `ORDER BY` wherever order matters, and always before `LIMIT`. discogskit
writes each chunk of records as soon as a parse worker finishes it, so chunks land in the order the workers finish
them. In two conversions of the 2026-10-01 releases dump to Parquet, each file's 234 row groups came out in a
different order (10 positions differed), and the first run's weren't in id order. The artists, labels and masters
outputs weren't checked for id order.

A record with a missing or empty id stops the run, and so do a release sub-track with `<sub_tracks>` of its own
(discogskit reads one level of sub-tracks), a non-empty `<tracks>` in a track's or sub-track's extra artist (only
release-level extra artists have a `tracks` column) and a second copy of an element discogskit reads one of, such as
two `<title>` in a record, two `<artists>` in a release, master or track or two `<name>` in an artist credit (keeping
one would drop the other); the 2026-10-01 dumps repeat none of them. A repeated `<labels>`, `<series>`, `<formats>`,
`<identifiers>`, `<videos>` or `<companies>` in a release, `<aliases>`, `<groups>` or `<members>` in an artist,
`<sublabels>` in a label, or `<videos>` in a master is read in full instead, its items added to the others'. Typed
values are never coerced: every id, a master's `main_release` and `year`, a release's `master_id` and a video's
`duration` must be an integer from -2147483648 to 2147483647 written in ASCII digits with an optional leading `-`, so a
`+`, an underscore, whitespace or another script's digits fail; `embed` and `is_main_release` must be `true` or
`false`. A missing value is `NULL`, except a record's id, and any other value, including an empty one (`<year/>` or
`id=""`), stops the run. The error names the `.xml` file, the byte range of the chunk being parsed, the record's line,
counted from the chunk's first byte, its id when it has one, and the value's field, as in `invalid alias id '+7',
expected an integer from -2147483648 to 2147483647`. When the record fails for one of the elements above (a repeated
one, a nested `<sub_tracks>` or a track-level `<tracks>` value), the error adds that element's line, or `unknown` when
it can't be found.

Only records and whitespace may appear directly in a dump's container (`<artists>`, `<labels>`, `<masters>` or
`<releases>`), plus comments and processing instructions after the first record, which are skipped as they are inside
records. Anything else between two records, such as an element, text or a namespaced record like `<artist
xmlns="urn:x">`, stops the run, since discogskit would drop it. The error names the `.xml` file, the byte range of the
chunk being parsed and the content's line, counted from the chunk's first byte, e.g. `text 'STRAY' on line 120; only
<artist> records may appear in <artists>`. Two more things stop the run, with a byte offset, before any of the dump's
output is created or replaced: content before the first record, comments included, and anything after the last record
other than the container's closing tag, whitespace, and well-formed comments and processing instructions. So a dump
with a second XML declaration at its end is rejected, with or without `--strict`. Between two records, an XML
declaration, a DOCTYPE, an unclosed or unmatched tag, another start tag of the container, a comment with `--` in it, or
text in CDATA stops the run just as early, with its byte offset. So a dump with another document after the first is
rejected too, even when the first one's closing tag is missing, broken or has the wrong name. Not every one is, though:
a first document that ends inside a record, a comment or a processing instruction can hide the start of the next one.

### Memory

A run's memory goes mostly to its parse workers, each holding the chunk it parses as Python objects and then as
Arrow tables, and to the main process, which holds the parsed chunks waiting to be written. `--chunk-mb` and
`--parse-workers` set the peak; a larger `--write-queue` lets more parsed chunks wait in the main process. Loading a
6.4 GB stretch of the 2026-10-01 releases dump (2,019,143 releases) into a local PostgreSQL 18 on an Apple M3 (8
cores, 24 GB RAM, macOS), once per setting, discogskit's processes together peaked at:

| Options | All processes | Main process | Largest parse worker |
|---|---:|---:|---:|
| defaults (two runs) | 3.9 GiB, 4.4 GiB | 1.5 GiB, 1.4 GiB | 1.1 GiB, 1.2 GiB |
| `--chunk-mb 64` | 1.7 GiB | 0.6 GiB | 0.3 GiB |
| `--chunk-mb 128` | 2.4 GiB | 0.8 GiB | 0.5 GiB |
| `--chunk-mb 512` | 7.6 GiB | 2.4 GiB | 1.8 GiB |
| `--parse-workers 2` | 3.2 GiB | 1.2 GiB | 1.2 GiB |
| `--parse-workers 8` | 6.4 GiB | 1.8 GiB | 1.1 GiB |
| `--write-queue 1` | 4.3 GiB | 1.3 GiB | 1.1 GiB |
| `--write-queue 4` | 4.4 GiB | 1.7 GiB | 1.2 GiB |
| `--write-queue 8` | 5.2 GiB | 1.6 GiB | 1.1 GiB |
| `--pg-write-workers 3` | 4.6 GiB | 1.4 GiB | 1.1 GiB |

The defaults are 4 parse workers, 256 MiB chunks, a write queue of 2 and 1 write worker. These are peak footprints
(macOS `phys_footprint`, which Activity Monitor shows as Memory), summed over the main process and its parse workers
every 0.25 s; the two default runs differ by 0.5 GiB, so smaller differences are noise. On macOS, a worker keeps
memory it has freed for reuse, so its footprint grows over its first few chunks: at 256 MiB, from about 0.9 GiB during
its first chunk to about 1.1 GiB by its tenth. On Linux (Python 3.13 in Docker on the same Mac), the same worker's
peak resident set stayed at about 0.9 GiB from its first chunk to its tenth; the table above wasn't measured there.
Sending each table's Arrow buffer to the main process as it is, instead of a pickled copy, cut that worker's peak from
2.0 GiB to 1.1 GiB on macOS but left it unchanged on Linux
([#31](https://github.com/jmfontaine/discogskit/issues/31)).
`/usr/bin/time -l` reports something else: the largest single process's peak resident set, which leaves out memory
the system has compressed. Converting the whole releases dump (62.7 GB of XML) to Parquet with the defaults peaked at
5.7 GiB, 1.2 GiB of it in the main process.

### discogskit convert

Convert Discogs XML dumps into flat files.

Each entity gets its own directory, e.g. `<output>/artists/artists.parquet`. Files are written to a temporary
directory and moved into place, one at a time, only after all of them are complete. If a run fails before that
point, no files appear under their final names and any previous output stays unchanged, including with
`--overwrite`. Without `--overwrite`, moving the files into place never replaces one either: if a file with the same
name appeared during the run, the run leaves it unchanged, stops there and names it. On Linux and macOS, on a
filesystem without hard links, such as exFAT and some network shares, `convert` without `--overwrite` copies each file
into place instead of moving it. That takes longer and needs free space for a second copy of the file. An I/O error
during a copy, such as a full disk, or Ctrl+C can leave an incomplete file in `<output>/<entity>/`; the message names
it, and the finished files are kept as described below.

Ctrl+C before the first file is in place leaves any previous output unchanged. Once files are being moved, the run
finishes moving them, which is nearly instant, then stops and says that the output is complete. Only a copy stops at
once. The message then names the directory with the finished files not in place yet, as when a move fails. Either way,
the exit code is 130. Another Ctrl+C while the run is ending doesn't hide that message.

If a run failed or was interrupted and you have no message that names a directory, e.g. because the output was lost,
look for an `<entity>.partial-*` directory in the output directory. It can hold the only complete files: run the
conversion again with `--overwrite` before you delete it.

Don't run two conversions of the same entity into the same output directory at once: their files can end up mixed. A
process killed mid-run can leave an `<entity>.partial-*` directory behind; it's safe to delete once you have complete
output. A failed run removes the output directory (and its parents) if it created them and they're still empty;
directories that existed before stay.

For JSONL, existing output means a `.jsonl`, `.jsonl.gz` or `.jsonl.bz2` file in `<output>/<entity>/`, whichever
`--compression` the run uses, so a reader globbing `*.jsonl*` doesn't read two runs' files. For the same reason,
once the new files are in place, `--overwrite` also deletes the entity's table files of the other codecs, e.g.
`artists.jsonl` after a `--compression gzip` run. It deletes only files named after one of the entity's tables with
one of those three extensions; anything else in the directory stays.

Before it decompresses anything, a run checks that it can create files in the output directory (or, if that doesn't
exist yet, in its nearest existing parent) and move them into an existing `<output>/<entity>/`, and fails early if it
can't (e.g. a directory isn't writable, or a parent is a file). If moving the finished files fails anyway, the run keeps
them: the error names the `<entity>.partial-*` directory that holds the files not moved yet, which can then be
moved by hand. Files moved before the failure are already in `<output>/<entity>/`, next to any older files. After
moving the rest of a JSONL run with `--overwrite` by hand, also delete the entity's table files of the other codecs.

| Option | Values |
|-----------------|-------------------------------|
| Output formats | `parquet`, `jsonl` |
| Compression (Parquet) | `zstd` (default), `snappy`, `gzip`, `brotli`, `none` |
| Compression (JSONL) | `gzip`, `bzip2`, `none` (default) |

`--compression-level` overrides the codec's default level. Valid ranges come from each library: JSONL gzip 0-9
(defaults to **6**: on the 2026-10-01 dump, gzip output was 4.15% larger at level 6 than 9 across all four
entities, for roughly 56-68% less compression CPU — see [#32](https://github.com/jmfontaine/discogskit/issues/32)),
JSONL bzip2 1-9, Parquet brotli 0-11, Parquet gzip 1-9, Parquet zstd -131072 to 22. `snappy` and `none` don't take a
level and reject one, as does JSONL without `--compression`, which is uncompressed. Codec names are lowercase: any
other name, such as `GZIP` or `lz4`, fails with `unsupported compression`.

Converting the 2026-10-01 releases dump (62.7 GB of XML) to Parquet with each codec at its default level, on an Apple
M3 (8 cores, 24 GB RAM, macOS) and otherwise default options:

| Codec (default level) | Output | Run time | Parquet writes |
|---|---:|---:|---:|
| `zstd` (1) | 9,434 MiB | 840 s | 192 s |
| `gzip` (9) | 8,326 MiB (−12%) | 1,886 s | 1,677 s |
| `brotli` (8) | 7,625 MiB (−19%) | 1,126 s | 934 s |

The Parquet writes run on one thread, which compresses every row group, so once a codec makes them slower than
parsing, the whole run slows with them: `gzip` took more than twice as long as `zstd`. `brotli` makes the smallest
files; `gzip` makes larger files than `brotli`, and more slowly.

Parquet `zstd` defaults to pyarrow's level 1, not zstd's own default of 3, and a Parquet file records its codec but
not its level. In another series of single runs on the same machine, `--compression-level 3` wrote 8,572 MiB (−9%)
and `--compression-level 9` 8,087 MiB (−14%), against 9,434 MiB at level 1. Leaving decompression out, those two
runs took 807 s and 855 s, and three runs at level 1 took 689 s, 840 s (the table above) and 859 s (with `--strict`):
with one run per level and that much spread between runs, what the higher levels cost in time isn't measured.

<details>
<summary>Full command help</summary>

```text

 Usage: discogskit convert [OPTIONS] {paths}...

 Convert Discogs XML dumps into flat files (Parquet or JSONL).

╭─ Arguments ──────────────────────────────────────────────────────────────────────────────────╮
│ *    paths      <path>  One or more .xml.gz files or directories containing them [required]  │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Options ────────────────────────────────────────────────────────────────────────────────────╮
│ --compression                              <codec>             Compression codec. Parquet:   │
│                                                                brotli, gzip, snappy, zstd    │
│                                                                (default), none. JSONL:       │
│                                                                bzip2, gzip, none (default).  │
│ --compression-level                        <int>               Compression level for codecs  │
│                                                                that support one: JSONL       │
│                                                                gzip/bzip2, Parquet           │
│                                                                brotli/gzip/zstd. Rejected    │
│                                                                for snappy and none. Default: │
│                                                                JSONL gzip uses level 6       │
│                                                                (faster, slightly larger      │
│                                                                output than 9); every other   │
│                                                                codec uses its own library    │
│                                                                default.                      │
│ --format             -f                    <jsonl|parquet>     Output format                 │
│                                                                [default: parquet]            │
│ --output                                   <path>              Output directory [default: .] │
│ --chunk-mb                                 <int range> [x>=1]  Split XML into chunks of      │
│                                                                roughly this size (MiB)       │
│                                                                [default: 256]                │
│ --parse-workers                            <int range> [x>=1]  Number of parallel parse      │
│                                                                workers                       │
│                                                                [default: (half the CPU       │
│                                                                count, at least 1)]           │
│ --write-queue                              <int range> [x>=1]  Chunks parsing may run ahead  │
│                                                                of writing: at most           │
│                                                                --parse-workers plus this     │
│                                                                many chunks are parsing or    │
│                                                                waiting to be written         │
│                                                                [default: 2]                  │
│ --keep-xml               --no-keep-xml                         Keep decompressed XML file    │
│                                                                after converting              │
│                                                                [default: no-keep-xml]        │
│ --overwrite              --no-overwrite                        Overwrite existing output     │
│                                                                files                         │
│                                                                [default: no-overwrite]       │
│ --profile                --no-profile                          Print detailed per-table      │
│                                                                timing breakdown after        │
│                                                                convert                       │
│                                                                [default: no-profile]         │
│ --progress               --no-progress                         Show a progress bar instead   │
│                                                                of per-chunk output           │
│                                                                [default: progress]           │
│ --strict                 --no-strict                           Fail on unhandled XML         │
│                                                                elements, attributes and      │
│                                                                text, after listing them all  │
│                                                                [default: no-strict]          │
│ --help                                                         Show this message and exit.   │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯

```

</details>

#### JSONL output

Each JSONL file holds one record per line: a JSON object with the table's columns as keys, in the table's column
order, and list columns as arrays. Every line ends in `\n`, on every platform. Separators are compact (`,` and `:`,
no spaces). Text is UTF-8, with non-ASCII characters written as they are, except U+2028, U+2029 and U+0085: JSON
allows them raw, but Python's `str.splitlines()` and some editors and log tools treat them as line breaks, so they're
escaped as `\u2028`, `\u2029` and `\u0085`, which decode to the same text. gzip output records no creation time or
file name in its header, so the same rows in the same order give the same bytes. Rows are written in the order the
parse workers finish their chunks.

DuckDB and Polars read uncompressed and gzipped JSONL, but not bzip2: on a `.jsonl.bz2` file, DuckDB fails with
`Malformed JSON` and Polars with `stream did not contain valid UTF-8`. `jq` reads one through `bzip2 -dc`; for DuckDB
and Polars, decompress it first, or convert with `--compression gzip`. Both infer column types from the data: Polars
from the first 100 lines, which fails on sparse columns such as `release_tracks.parent_idx`, and both mistype a column
with no value in the whole file, such as `releases.status` in the 2026-10-01 dump (Polars as `Null`, DuckDB as
`JSON`). Pass the types instead: the agent skill's
[example queries](src/discogskit/skills/core/references/queries.md#jsonl) show how.

JSONL is much slower to write than Parquet. One writer thread serializes, and compresses, every row, so the parse
workers wait on it: with `gzip` at level 6 they were blocked for 2,622 of the run's 2,986 s. Converting the
2026-10-01 releases dump (19,492,392 records) on a quiet Apple M3, before the compact separators described above
(which made the uncompressed labels file of the same dump 6.5% smaller):

| Codec (level) | Run time | Output |
|---|---:|---:|
| `none` | 2,142–2,248 s | 71,879 MiB |
| `gzip` (1) | 2,477 s | 13,136 MiB |
| `gzip` (6, default) | 2,986 s | 11,141 MiB |
| `gzip` (9) | 4,828 s | 10,675 MiB |
| `bzip2` (9, default) | 9,085 s | 7,507 MiB |

Peak memory was about 4 GiB summed over the processes, 5.7 GiB with `--strict`. Parquet with `zstd` took 840 s on
the same dump (see above), so prefer Parquet for large dumps. For JSONL, prefer `gzip` at level 1 to 6 over `bzip2`
unless size matters most: `bzip2` takes three times as long as `gzip` at level 6, and DuckDB and Polars can't read it.

#### Examples

```shell
# Convert releases to Parquet (default)
discogskit convert --format parquet discogs_20260301_releases.xml.gz

# Convert to JSONL with gzip compression
discogskit convert --format jsonl --compression gzip discogs_20260301_artists.xml.gz

# Convert to JSONL with gzip at a specific level instead of the default (6)
discogskit convert --format jsonl --compression gzip --compression-level 9 discogs_20260301_artists.xml.gz

# Convert all dump files in the current directory
discogskit convert --format parquet .

# Keep decompressed XML after converting
discogskit convert --format parquet --keep-xml discogs_20260301_releases.xml.gz
```

### discogskit load

Load Discogs XML dumps into a database.

In PostgreSQL, tables are created in the current schema — the first existing schema on `search_path` (usually `public`),
or the schema given with `--pg-schema` (which must already exist, unless `--pg-create-schema` is also passed).
`--pg-schema` adds `search_path` to the libpq `options` of the write and index connections, after the options the DSN
sets or, if it sets none, those in `PGOPTIONS`, so settings such as `-c maintenance_work_mem=4GB` apply to every
connection. Without `--overwrite`, the load stops if any of its tables already exist there, including one the role
can't read or one another session creates just before the load creates its own, and creates none of that entity's
tables. With `--overwrite`, the existing tables are dropped and recreated, all in one transaction; if your own views or
foreign keys depend on them, the load stops and lists those objects instead of dropping them. The write connections open
before anything is dropped, so a load that can't open them (for example, when the server reaches `max_connections`)
leaves the existing tables as they were.
Every connection uses UTF-8, the encoding of the text discogskit sends: a different `client_encoding` in the DSN, its
`options`, `PGCLIENTENCODING` or `PGOPTIONS` is ignored. If something between discogskit and the server, such as a
connection pooler, still gives a write connection another encoding, the load stops before it drops or creates any of the
entity's tables.

Load into a database whose own encoding is UTF-8 (`SHOW server_encoding` prints `UTF8`). In one with another encoding,
such as `LATIN1`, text that encoding can't represent, such as `東京`, stops the load partway through, after `--overwrite`
has already dropped the existing tables.

`--pg-write-workers` splits each entity's tables into groups, one per worker, and writes each group on its own
connection. An entity with fewer tables than workers gets one worker per table. With more than one worker, each group
commits separately, so a failed load can leave part of a chunk in some tables: those of the groups that committed, but
not the others. When one group fails, the load waits for the other groups to finish before it reports the error.
After any failure, re-run the whole load with `--overwrite`.

In SQLite, `--overwrite` likewise drops and recreates the tables in one transaction: if a drop fails (e.g. with `--fk`,
a table of your own references `artists` and has rows), the load stops and every table stays as it was. Without it, an
existing table stops the load, including one another connection creates just before the load creates its own. During the
load, the file is in WAL journal mode with `synchronous=OFF`, for speed, so an OS crash or power loss mid-load can
corrupt it. When the load finishes, discogskit sets `synchronous=FULL`, checkpoints the WAL into the database file,
and switches the file back to the journal mode it had before (rollback-journal `delete` for a new file); a failed
load tries the same before it exits. The finished database is then durable. A new file, or one that wasn't in WAL
mode before, then opens without `-wal`/`-shm` files, even from a read-only directory; a file that was already in WAL
mode stays in WAL mode, with WAL's usual side files. List columns (e.g. `namevariations`, `genres`) are stored as
compact JSON text with non-ASCII characters as-is, e.g. `["Björk","ビョーク"]`, so `LIKE` matches them;
`json_each()` reads them as arrays.

At the end of a SQLite load, SQLite builds the indexes by sorting in temporary files rather than in memory, so Ctrl+C
stops a build at once instead of after it. These files need free disk space in SQLite's temporary directory: up to
2.1 GiB for the 2026-10-01 releases dump, while its largest index (`release_tracks`) builds. SQLite deletes each file
as soon as it opens it, so they don't show up in the directory, and their space comes back once the index is built.
On Linux and macOS, the directory is the first of `$SQLITE_TMPDIR`, `$TMPDIR`, `/var/tmp`, `/usr/tmp`, `/tmp` and the
current directory that exists and is writable: a variable naming a missing directory is skipped. To put the files on
another disk, set `SQLITE_TMPDIR` to a directory there, e.g.
`SQLITE_TMPDIR=/mnt/scratch discogskit load --dsn discogs.db discogs_20261001_releases.xml.gz`.

After a failed or interrupted `load` (crash, Ctrl+C, lost connection), re-run it with `--overwrite`: the tables
aren't consistent until a load finishes. Chunks commit as they go, so earlier chunks stay in the tables after a
failure. With `--pg-write-workers 1` (the default) and with SQLite, a chunk commits in a single transaction on one
connection, so it's never partially written, but earlier, already-committed chunks are still not rolled back. With
`--pg-write-workers` above 1, the chunk that was in progress can itself end up partially written, as described above.

On Ctrl+C, a PostgreSQL load cancels the write in progress on the server instead of waiting for it, so it stops
promptly even when that write waits on a lock held by another session. The cancelled transaction commits nothing,
though with `--pg-write-workers` above 1, other table groups may already have committed their part of that chunk. A
server that doesn't answer the cancel request at all can still hold the load until its write ends.

| Database | Versions |
|----------|----------|
| SQLite | 3.x |
| PostgreSQL | 14+ |

`--dsn` accepts `postgresql://` or `postgres://` (both work identically) for PostgreSQL. A DSN libpq can't parse, such
as one with an unencoded `%` in the password (write it `%25`), or one with a value that isn't valid UTF-8, such as
`%ff`, is rejected before connecting, with an error that shows the DSN with its password and query string hidden. For
SQLite, it accepts `sqlite:///<path>` (`sqlite:///discogs.db` is relative to the current directory,
`sqlite:////data/discogs.db` is absolute) or a plain path ending in `.db`, `.sqlite`, or `.sqlite3`. Other `sqlite:`
forms, paths containing `?` (SQLite URI parameters such as `?mode=ro` aren't supported) and in-memory databases
(`sqlite:///:memory:`, `file::memory:`), which would discard the load when the run ends, are rejected before any file is
created. A database file that doesn't exist yet is created only once the input has been decompressed and checked, so a
run that fails before that, such as on a truncated `.xml.gz` or Ctrl+C during decompression, leaves none; the run still
fails before any work if the file's directory can't hold it.

<details>
<summary>Full command help</summary>

```text

 Usage: discogskit load [OPTIONS] {paths}...

 Load Discogs XML dumps into a database.

╭─ Arguments ──────────────────────────────────────────────────────────────────────────────────╮
│ *    paths      <path>  One or more .xml.gz files or directories containing them [required]  │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Options ────────────────────────────────────────────────────────────────────────────────────╮
│ --dsn                                <str>               Database DSN (e.g.,                 │
│                                                          postgresql://localhost/postgres) or │
│                                                          path to SQLite file                 │
│                                                          [env var: DATABASE_URL]             │
│                                                          [default:                           │
│                                                          postgresql://localhost/discogskit]  │
│ --chunk-mb                           <int range> [x>=1]  Split XML into chunks of roughly    │
│                                                          this size (MiB)                     │
│                                                          [default: 256]                      │
│ --parse-workers                      <int range> [x>=1]  Number of parallel parse workers    │
│                                                          [default: (half the CPU count, at   │
│                                                          least 1)]                           │
│ --write-queue                        <int range> [x>=1]  Chunks parsing may run ahead of     │
│                                                          writing: at most --parse-workers    │
│                                                          plus this many chunks are parsing   │
│                                                          or waiting to be written            │
│                                                          [default: 2]                        │
│ --fk               --no-fk                               Enforce foreign key constraints     │
│                                                          (SQLite and PostgreSQL)             │
│                                                          [default: no-fk]                    │
│ --keep-xml         --no-keep-xml                         Keep decompressed XML file after    │
│                                                          loading                             │
│                                                          [default: no-keep-xml]              │
│ --overwrite        --no-overwrite                        Overwrite existing tables in the    │
│                                                          database                            │
│                                                          [default: no-overwrite]             │
│ --profile          --no-profile                          Print detailed per-table timing     │
│                                                          breakdown after load                │
│                                                          [default: no-profile]               │
│ --progress         --no-progress                         Show a progress bar instead of      │
│                                                          per-chunk output                    │
│                                                          [default: progress]                 │
│ --strict           --no-strict                           Fail on unhandled XML elements,     │
│                                                          attributes and text, after listing  │
│                                                          them all                            │
│                                                          [default: no-strict]                │
│ --help                                                   Show this message and exit.         │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ PostgreSQL ─────────────────────────────────────────────────────────────────────────────────╮
│ --pg-create-schema    --no-pg-create-schema                        Create --pg-schema if it  │
│                                                                    doesn't exist             │
│                                                                    [default:                 │
│                                                                    no-pg-create-schema]      │
│ --pg-index-workers                             <int range> [x>=1]  Number of parallel index  │
│                                                                    creation workers          │
│                                                                    [default: 2]              │
│ --pg-schema                                    <str>               Schema to create tables   │
│                                                                    in (must exist unless     │
│                                                                    --pg-create-schema)       │
│ --pg-unlogged         --no-pg-unlogged                             Skip WAL for faster       │
│                                                                    writes (tables stay       │
│                                                                    unlogged; data lost on    │
│                                                                    crash)                    │
│                                                                    [default: no-pg-unlogged] │
│ --pg-write-workers                             <int range> [x>=1]  Number of parallel        │
│                                                                    database write workers.   │
│                                                                    Above 1, each table group │
│                                                                    commits separately, so a  │
│                                                                    failed load can leave     │
│                                                                    part of a chunk in some   │
│                                                                    tables: re-run the whole  │
│                                                                    load with --overwrite     │
│                                                                    [default: 1]              │
╰──────────────────────────────────────────────────────────────────────────────────────────────╯

```

</details>

#### Examples

```shell
# Load releases into PostgreSQL (default DSN: postgresql://localhost/discogskit)
discogskit load discogs_20260301_releases.xml.gz

# Load into a specific PostgreSQL database. Keep the password off the command line
# (it would show up in `ps` and shell history): put it in ~/.pgpass (or $PGPASSFILE)
# for libpq to read, and use a passwordless DSN.
discogskit load --dsn "postgresql://user@localhost/discogs" discogs_20260301_releases.xml.gz

# Or set DATABASE_URL instead of --dsn, loaded from a secrets file rather than typed,
# so the password never hits shell history either.
export DATABASE_URL="$(cat ~/.discogskit-dsn)"
discogskit load discogs_20260301_releases.xml.gz

# Load into SQLite
discogskit load --dsn discogs.db discogs_20260301_releases.xml.gz

# Load all dump files from a directory
discogskit load --dsn discogs.db .

# Use UNLOGGED tables for faster PostgreSQL writes (~2x speedup)
discogskit load --pg-unlogged discogs_20260301_releases.xml.gz

# Enforce foreign key constraints (SQLite and PostgreSQL)
discogskit load --fk discogs_20260301_releases.xml.gz

# Use multiple write workers for parallel PostgreSQL inserts
discogskit load --pg-write-workers 4 discogs_20260301_releases.xml.gz

# Load into a specific schema, creating it if it doesn't exist
discogskit load --pg-schema discogs --pg-create-schema discogs_20260301_releases.xml.gz
```

#### PostgreSQL tuning

`discogskit load` doesn't tune the server: `--pg-tune` used to run `ALTER SYSTEM SET max_wal_size = '16GB'` before
the load and `ALTER SYSTEM RESET max_wal_size` on close, but `RESET` deletes the setting instead of restoring
whatever value the user had before, it needed superuser, changed a server-wide setting from a data-loading tool,
and a killed process (`SIGKILL`, OOM, or a timed out `close()`) left the tuned value on the server permanently
([#26](https://github.com/jmfontaine/discogskit/issues/26)).

Raising `max_wal_size` is optional and can reduce checkpoint I/O on the server during a load; it did **not** make the
load faster in our measurement. Loading the 2026-10-01 dump (all four entities) into a local PostgreSQL 18 on a 24 GB
Apple Silicon Mac, one run per setting (1GB first), fresh database each time:

| `max_wal_size` | load time | checkpoints requested / timed / completed | buffers written by checkpoints |
|---|---:|---:|---:|
| 1GB | 43.9 min | 182 / 0 / 181 | 423,976 |
| 16GB | 53.0 min | 7 / 6 / 13 | 3,518 |

Both runs wrote about 117 GB of WAL. With a single run each, in a fixed order, neither difference is proven to be
caused by the setting; the time difference may be run-to-run variation, and the drop in checkpoints is consistent
with the larger WAL limit. So consider it if checkpoint I/O matters on your server (e.g. other workloads share it),
not as a speed-up. Apply it yourself before the load, either in `postgresql.conf` or with `ALTER SYSTEM`
(requires superuser; reload the server to apply):

```sql
ALTER SYSTEM SET max_wal_size = '16GB';
SELECT pg_reload_conf();
```

Afterwards, undo exactly what you changed. If you had already set `max_wal_size` with `ALTER SYSTEM` before (check
`postgresql.auto.conf`), set it back to that value: `ALTER SYSTEM SET max_wal_size = '<previous value>';`.
Otherwise remove the override with `ALTER SYSTEM RESET max_wal_size;`; the value from `postgresql.conf` (or the
built-in default) applies again. Either way, follow it with `SELECT pg_reload_conf();`, then check `SHOW max_wal_size;`.

## Python API

discogskit can also run from Python. The supported API is what the `discogskit` package exports; every other module
and name may change in any release.

| Name | What it is |
|---|---|
| `run(config, writer, *, console=None)` | Runs one dump through the pipeline and returns a `PipelineResult` |
| `PipelineConfig` | `run()`'s settings: the dump, its entity, and the options `convert` and `load` take |
| `PipelineResult` | Records loaded and seconds spent per stage |
| `ProfileData` | The timings in `PipelineResult.profile_data` when `PipelineConfig.profile` is set: seconds the writer waited for parsed chunks (`get_wait`), seconds parsing waited for the writer (`put_blocked`) and seconds spent writing each table (`table_timings`, with any shared commit time under `_commit`) |
| `get_writer(dsn, ...)` | A SQLite or PostgreSQL `Writer` for a DSN, with `load`'s options as keyword arguments |
| `get_file_writer(output_dir, output_format, ...)` | A Parquet (`"parquet"`) or JSONL (`"jsonl"`) `Writer` that writes under `output_dir`, with `convert`'s `compression`, `compression_level` and `overwrite` options as keyword arguments |
| `Writer` | The protocol every writer implements |
| `ENTITIES` | Every entity (`artists`, `labels`, `masters`, `releases`) by name, as an `EntityDef` |
| `EntityDef` | One entity's tables and Arrow schemas |
| `detect_entity(filename)` | The entity a Discogs dump file name holds, e.g. `artists` |
| `OutputExistsError` | Raised when the output exists and the writer doesn't overwrite it |
| `DecompressError` | Raised when a `.xml.gz` is truncated, corrupt or not gzip |
| `ForeignXmlError` | Raised when the `.xml` next to the dump can't be shown to be the one discogskit wrote; move or delete it |
| `UnhandledElementsError` | Raised by a `strict` run whose input has XML elements, attributes or text no parser handled, before the writer's `finalize()`; its `entity` and `paths` attributes name them |

`get_writer()` and `get_file_writer()` raise `ValueError` for an option they can't use, such as a codec the format
doesn't support, a compression level that isn't an `int` or is out of the codec's range, a `write_workers` below 1 or
`create_schema` without `schema`, before creating any file or connecting to PostgreSQL. `run()` raises `ValueError` for
a `PipelineConfig` with a `chunk_mb` or `parse_workers` below 1 or a negative `write_queue`, before it decompresses the
dump or touches the output.
Other failures raise other exceptions, e.g. `ValueError` for a value discogskit can't store. Ctrl+C raises
`KeyboardInterrupt`; if it came while a file writer moved its files into place, the exception's message says that the
output is complete, or names the directory that holds the files not moved yet. Another Ctrl+C before `run()` has ended
can replace such an exception, or the error for a failed move, with a `KeyboardInterrupt` without a message; the
replaced one is normally in its chain of `__context__` attributes. If you find neither message, look for an
`<entity>.partial-*` directory in the output directory.

```python
from pathlib import Path

from rich.console import Console

import discogskit

if __name__ == "__main__":
    gz_path = Path("discogs_20260301_artists.xml.gz")
    config = discogskit.PipelineConfig(
        chunk_mb=256,
        entity=discogskit.detect_entity(gz_path.name),
        gz_path=gz_path,
        keep_xml=False,
        parse_workers=4,
        profile=False,
        progress=False,
        strict=False,
        write_queue=2,
    )
    # Writes output/artists/*.parquet. Pass "jsonl" for JSONL files instead, or use
    # discogskit.get_writer("discogs.db") to load a SQLite database.
    writer = discogskit.get_file_writer("output", "parquet", overwrite=True)
    try:
        result = discogskit.run(config, writer, console=Console(quiet=True))
    finally:
        writer.close()
    print(f"{result.total_records:,} artists in {result.t_total:.1f}s")
```

Decompression and the parse workers run in separate processes started with `spawn`, which imports the calling script
again in each one: keep the code that calls `run()` under `if __name__ == "__main__":`. Without it, the first of those
processes calls `run()` again, which raises a `RuntimeError` there, so the run fails at once, whether or not the XML is
already decompressed, with an error that names this requirement: a `RuntimeError` when decompression runs, or a
`BrokenProcessPool` when the XML is already decompressed and a parse worker starts first.

`run()` prints the status and progress lines the CLI shows during a run, to stdout by default. Pass a
[Rich](https://rich.readthedocs.io/) `Console` as `console` to change that: `Console(quiet=True)` prints nothing, and
`Console(file=...)` writes the output to a file or a buffer of your own. The progress bar shows only when that console
is a terminal, `config.progress` is set and `config.profile` isn't. The console covers everything the run prints,
including the messages of the writer's `setup()` and `finalize()`. It doesn't cover the writer's `close()`, which
prints only when a PostgreSQL connection doesn't close in time.

## Benchmarks

Full load of the `20260301` data dump (artists, labels, masters, releases) into PostgreSQL 18
on a 24 GB Apple MacBook Air M3.

| | discogs-xml2db Python | discogs-xml2db .NET | discogskit | discogskit `--pg-unlogged` |
|---|---:|---:|---:|---:|
| Parse + load | 0:59:11 | 1:01:08 | 18:55 | 9:25 |
| Indexes | 0:43:24 | 0:43:24 | 14:53 | 1:56 |
| **Total** | **1:42:35** | **1:44:32** | **33:49** | **11:22** |
| **Speedup** | **baseline** | **0.98x** | **3.0x** | **9.0x** |

<details>
<summary>Commands and detailed output</summary>

**discogs-xml2db Python**

```shell
python3 run.py --apicounts --export artist --export label --export master --export release --output ./csv-dir [path]
python3 postgresql/psql.py < postgresql/sql/CreateTables.sql
python3 postgresql/importcsv.py ./csv-dir/*
python3 postgresql/psql.py < postgresql/sql/CreatePrimaryKeys.sql
python3 postgresql/psql.py < postgresql/sql/CreateFKConstraints.sql
python3 postgresql/psql.py < postgresql/sql/CreateIndexes.sql
```

| Step | Time |
|---|---:|
| Export to CSV | 0:41:14 |
| Table creation | 0:00:01 |
| Data import | 0:17:56 |
| Primary keys | 0:19:21 |
| Foreign keys | 0:02:12 |
| Indexes | 0:21:51 |
| **Total** | **1:42:35** |

**discogs-xml2db .NET**

```shell
discogs [paths]
python3 postgresql/psql.py < postgresql/sql/CreateTables.sql
python3 postgresql/importcsv.py ./csv-dir/*
python3 postgresql/psql.py < postgresql/sql/CreatePrimaryKeys.sql
python3 postgresql/psql.py < postgresql/sql/CreateFKConstraints.sql
python3 postgresql/psql.py < postgresql/sql/CreateIndexes.sql
```

| Step | Time |
|---|---:|
| Export to CSV | 0:43:11 |
| Table creation | 0:00:01 |
| Data import | 0:17:56 |
| Primary keys | 0:19:21 |
| Foreign keys | 0:02:12 |
| Indexes | 0:21:51 |
| **Total** | **1:44:32** |

**discogskit**

```shell
discogskit load --dsn postgresql://localhost:5432/discogskit --chunk-mb 256 \
  --parse-workers 6 --pg-write-workers 3 --pg-index-workers 6 [path]
```

| Entity | Records | Parse + load | Indexes | Total |
|---|---:|---:|---:|---:|
| Artists | 9,957,079 | 40.40s | 14.77s | 55.15s |
| Labels | 2,349,729 | 9.27s | 0.67s | 9.95s |
| Masters | 2,530,697 | 34.45s | 19.94s | 54.36s |
| Releases | 18,952,204 | 1,051.37s | 857.89s | 1,909.24s |
| **Total** | **33,789,709** | **1,135.49s** | **893.27s** | **2,028.70s** |

**discogskit `--pg-unlogged`**

```shell
discogskit load --dsn postgresql://localhost:5432/discogskit --chunk-mb 256 --pg-unlogged \
  --parse-workers 6 --pg-write-workers 3 --pg-index-workers 6 [path]
```

| Entity | Records | Parse + load | Indexes | Total |
|---|---:|---:|---:|---:|
| Artists | 9,957,079 | 27.73s | 2.52s | 30.22s |
| Labels | 2,349,729 | 8.84s | 0.51s | 9.34s |
| Masters | 2,530,697 | 23.38s | 1.93s | 25.29s |
| Releases | 18,952,204 | 505.45s | 111.46s | 616.86s |
| **Total** | **33,789,709** | **565.40s** | **116.42s** | **681.71s** |

</details>

### On GitHub Actions

The [Benchmark workflow](.github/workflows/benchmark.yml) runs discogskit on a standard `ubuntu-24.04` runner (4 vCPU,
16 GB RAM), which anyone can reproduce. Start it from the Actions tab, or with `gh workflow run benchmark.yml`. It
benchmarks the first million releases of the latest dump by default, into JSONL, Parquet, SQLite and PostgreSQL 18,
3 times each. Inputs select the dump date, entities, record count, targets and repeats.

The full dump doesn't fit on the runner's disk, so `benchmarks/subset.py` streams the start of each dump and stops
after N records, so only that part is downloaded. It closes the root element after the last record so the subset
is a valid dump. The workflow caches the subset by dump date and record count, and records its SHA-256: Discogs'
checksum covers the whole `.gz`, so it can't verify a partial download.

`benchmarks/ci.py` times each run and reads its peak memory from a dedicated cgroup's `memory.peak`, which covers
every process discogskit starts, plus the page cache they fill; the PostgreSQL server runs in its own container
and isn't included. Every run starts with the page cache dropped, so repeats are equally cold. Downloading, cutting
and resetting the target stay outside the timed sections. The run page shows the medians with the fastest and slowest
runs, and the `benchmark-results` artifact holds every run's numbers and logs, with the runner image, CPU model, dump
date, subset SHA-256, commit and tool versions.

Compare numbers only within one run: shared runners vary from run to run, and so can their CPU model. A subset is the
start of the dump, not a random sample, so its throughput may not match the full dump's.


### Comparing hardware and settings

The research harness runs one configuration at a time on Linux or macOS. `just study inspect` shows the hardware,
effective resource limits and current CLI defaults. Preview the [pilot](benchmarks/experiments/pilot.yaml) without
a dataset or an AWS account:

```shell
just study plan benchmarks/experiments/pilot.yaml
```

Use a directory prepared by `benchmarks/subset.py fetch`, or run `just study index DIR` once on local
`discogs_YYYYMMDD_ENTITY.xml.gz` files from one date. This writes `subset.json` alongside the dumps. The pilot
needs one million releases. Include `--dataset DIR` in the preview to check the record count and see which
configurations may have too few chunks to keep the workers busy.

```shell
just study run benchmarks/experiments/pilot.yaml --dataset DIR --output RESULTS
just study resume RESULTS
just study report RESULTS
```

`run` needs a new output directory with space for the XML and one conversion. For PostgreSQL, set
`DISCOGSKIT_BENCH_DSN` to the URL of a dedicated `discogskit_benchmark` database. The remote experiments also
need `DISCOGSKIT_BENCH_REMOTE_DSN`. Use a password file. The harness ignores `DATABASE_URL` and creates and
removes a separate schema for each run. `resume` skips recorded outcomes, including failures, and rejects
changes to the code, inputs, execution plan or machine. `report` can also read a directory of collected studies.
Both commands check that each result belongs to its study, machine, planned run and dataset. Cross-machine
comparisons group studies by source and lockfile contents, not just the Git commit.

The study time limit includes preparation, uploads and interrupted runs. Time between a clean stop and
`resume` does not count. If the harness dies without recording a stop time, the interval until `resume`
counts toward the limit.

Compare like measurements. The Linux cgroup peak includes page cache, while macOS samples process footprints.
The harness leaves caches alone by default. Only on a dedicated Linux host, `DISCOGSKIT_BENCH_DEDICATED=1`
allows dropping the host's page cache and issuing a PostgreSQL checkpoint. The memory, CPU quota and disk
controls require a delegated cgroup v2 directory in `DISCOGSKIT_BENCH_CGROUP`. The rankings exclude diagnostic
runs, imposed limits, remote servers, reused XML and configurations with missing or unsuccessful repetitions.

#### Preparing tools for comparison

`prepare` installs the [selected tools](benchmarks/experiments/comparison.yaml) in a **new** directory.
It resolves the two newest stable discogskit tags and `main` from GitHub, not from the working tree. Both
discogs-xml2db exporters use the same upstream commit and Python importer. Remove entries from `tools` to
prepare fewer subjects.

```shell
just study prepare benchmarks/experiments/comparison.yaml --output benchmarks/output/tools
just study smoke benchmarks/output/tools
```

Preparation needs Git, uv and network access. It builds upstream code, so use a trusted build host.
Each discogskit version gets a non-editable environment from its own `uv.lock`. The xml2db importer uses
`psycopg2-binary`. Selecting .NET downloads a checksum-verified private SDK and publishes a self-contained
Release executable. No system .NET installation is needed.

Keep both pin files. To repeat `prepare`, use a new output directory and one of these options:

- `--sources benchmarks/output/tools/sources.json` installs the same commits on another machine. Each
  platform resolves its own dependencies without looking up branch heads or tags again.
- `--pins benchmarks/output/tools/pins.json` also requires the same platform, Python, uv and dependencies.

Use only trusted pin files. `tools.json` identifies the installed files and both pin files. Keep the
installation in place, including its `.discogskit-comparison` marker. `smoke` refuses to write results
without that marker. A failed preparation records its stage and a bounded diagnostic in `failure.json` instead.

`smoke` checks the installation hashes and launches each entry point offline. It requires `sandbox-exec`
on macOS or Bubblewrap (`bwrap`) with user namespaces on Linux. Each check gets a temporary workspace,
read-only access to its installation and a clean environment. The workspace limit caps individual files
and stops the run if sampled total usage exceeds the limit. The sandbox is for cooperating tools, not
hostile code. `smoke.json` reports verification failures, exporter startup and driver checks. The harness
checks for the shared import scripts and SQL files without executing them.
Neither command connects to PostgreSQL or needs a Discogs dump.

#### Checking PostgreSQL comparison workflows

After `prepare`, preview the matrix and run it in a new directory:

```shell
just study compare benchmarks/experiments/comparison-postgresql.yaml --tools benchmarks/output/tools --plan-only
just study compare benchmarks/experiments/comparison-postgresql.yaml --tools benchmarks/output/tools --output benchmarks/output/comparison
```

Use the same sandbox as `smoke`. Put PostgreSQL 18 binaries on `PATH` or pass `--pg-bin DIR`.
The harness starts its own server without a TCP listener. Each case gets a fresh database, restricted
login and working directory. It never uses an existing database or needs a Discogs dump.

The standard profile keeps native defaults, primary keys and indexes. Both xml2db exporters write plain
CSV for their shared importer. The harness runs the upstream SQL unchanged with `psql -X` and
`ON_ERROR_STOP=1` so a failed statement stops the case. The foreign-key profile adds each tool's own
constraints on the complete fixture only. Unlogged tables are a separate discogskit profile.

Read `summary.md` and `results.json` in the output directory. Keep the raw logs private.
These small synthetic loads check execution, not speed or full data fidelity. Elapsed time includes
the native workflow from process launch through indexing, not staging, database setup or verification.
Workspace sizes include staged inputs. Server memory is the sampled sum of resident process sizes
(shared pages may count more than once); a missing sample is not zero. Do not add client and server peaks.

#### Qualifying comparison results

Run the same tools on synthetic records, the upstream parser fixtures and small samples from one
month's four local `.xml.gz` dumps. Use the complete tool installation, which includes the upstream
fixtures. `--plan-only` in place of `--output DIR` reads the samples but does not run the tools.

```shell
just study compare benchmarks/experiments/comparison-qualification.yaml \
  --tools benchmarks/output/tools --qualify DUMPS --output benchmarks/output/qualification
```

`summary.md` separates execution status from data quality. A nonzero exit can mean a completed
qualification found differences that rule out a headline comparison. Check `results.json` for an
abort before interpreting `qualification.json`. Requalify when the platform, builds, settings,
fixtures or validation rules change.

- **Qualified:** the tested profile and workload met the core checks. Read `coverage.json` for
  differences in features and representations. An untested field is not proof of equivalence.
- **Reference only:** exclude from headline speedups. A workflow can be useful on checked input
  even if it loses non-core information or mishandles malformed archives.
- **Disqualified:** a required load failed, core information or database objects were wrong, or
  the run did not produce trustworthy evidence. Unsupported profiles are listed separately.

The checks compare values and relationships, not table counts across different schemas. They
preserve duplicates and distinguish missing from empty text. Each run's `inspection.json` records
the actual indexes and constraints when inspection was reached. The foreign-key profile uses
ordinary and unusual synthetic records plus a dangling reference. The verdict applies to those
cases only, not to arbitrary extracts that can omit referenced entities. A database input error
that identifies the tested defect counts as a rejection. An unhandled exporter exception counts
as a crash.
Keep the `samples/` directory and raw logs private. The samples are not a validation of entire archives.

#### Measuring PostgreSQL release regressions

Use the installation from `prepare` above. To recheck eligibility for just the standard release
workload, use [comparison-releases.yaml](benchmarks/experiments/comparison-releases.yaml) with
`compare --qualify DUMPS`. The regression itself compares discogskit builds, not other tools.

```shell
just study regression benchmarks/experiments/release-regression.yaml \
  --tools benchmarks/output/tools --dataset SUBSET --output benchmarks/output/regression
```

`SUBSET` must match the pinned million-release December 2026 manifest. The harness checks both
checksums and every ID, then repeats the small release qualification on the measurement host,
including the upstream fixtures and a sample of the subset. Only qualified stable and `main`
builds can be compared. The preceding release is a separate historical reference.

Each build loads a fresh, checksum-verified copy of the gzip file once to warm up and three more
times in rotating order. No XML is reused. Wall time starts at launch and includes decompression,
loading and indexing. Staging, creating the empty database and validation are outside the clock.
After each load the harness checks objects, all release IDs, orphan rows and the values and links
of 100 releases spread across the subset. It compares fingerprints of every table between stable
and `main` and within each build. Identical errors outside the sample can escape detection.

Read `summary.md` for paired time savings, spread and resource use. A failed check stops the
experiment without a speedup. `plan.json` identifies the inputs and builds; `runs/` contains
measurements and validation results. Keep `private/` on the measurement host. Use a new output
directory for each run.

#### Screening gzip decoders

Run the [decoder screen](benchmarks/experiments/gzip-decode.yaml) in a separate environment, with GNU gzip
(`ggzip` or `gzip`) and `pigz` on `PATH`. Apple's `gzip` is not GNU gzip. The `gzip-screen` dependency group
adds `isal` and `zlib-ng` for this experiment only.

```shell
UV_PROJECT_ENVIRONMENT=.venv-gzip uv run --locked --group gzip-screen python -m benchmarks.study gzip \
  benchmarks/experiments/gzip-decode.yaml \
  SUBSET/discogs_20261201_releases.xml.gz ORIGINAL/discogs_20261201_artists.xml.gz \
  --output NEW_RESULTS
```

Supply one to four files, each beside its `subset.json` or the publisher's `discogs_YYYYMMDD_CHECKSUM.txt`.
The screen checks the compressed and decompressed bytes, not the XML schema or record
count. `inputs.json` records hashes, sizes and gzip member boundaries. `screen.json` records the machine,
software, experiment and resolved decoder configurations.

G0 checks each decoder and discogskit's production decompression in separate processes against each
supplied file and valid, corrupt and truncated streams. Both single and concatenated streams cross 4 GiB
after decompression. Only the production check writes XML. It verifies the published file's size and SHA-256
in a fresh temporary directory and checks for partial or published files after a rejection. Allow space
for the larger of 4,097 MiB and the largest decompressed input, plus 512 MiB of scratch space. This does
not test crash recovery or cache reuse. `--qualify-only` stops here.

Only an explicit format rejection passes a malformed-input case. A crash, timeout, output limit or ambiguous
error does not. `qualification.json` distinguishes format errors, such as reserved flags in any member,
from strict policy checks, such as accepting zero padding or ignoring a bad optional header checksum.
For each case, `fixtures` records the compressed size and SHA-256, the expected action and the original
XML size and SHA-256 when known. Compare those with the actual output in `cases` to distinguish an
accepted header error from missing or changed bytes. Matching bytes never excuse a required rejection.
`--qualify-only` exits nonzero if any configuration fails. A production failure blocks all G1 timings.
A complete screen can succeed with disqualified decoders, but not with an adapter failure, no eligible
decoders or incomplete measurements.

`rapidgzip-raw` measures the library alone. `rapidgzip-guarded` adds header, compressed consumption and
output CRC and length checks. If the last footer does not describe the whole output or a bounded read
cannot confirm that the first member produces data, the guarded adapter checks the members with a second
streaming pass. That time counts. Neither adapter runs the production
XML-backed footer check. The `-crc` diagnostic isolates checkpoint bookkeeping on the raw decoder.

G1 randomizes the order within each repetition, then runs one diagnostic block with detailed process
sampling. Only configurations that passed G0 enter the standard comparisons. With
`disqualified_references: true`, decoders whose only failures were accepting malformed input get the
same unprofiled repetitions on verified inputs. Their paired comparisons appear separately under
`references` in `summary.json`. They are not eligible for ranking. The CRC control is diagnostic only.

`plan.json` gives the order, `runs/` the measurements and `summary.json` the comparisons and separate
diagnostics. Each run warms the input before launching a fresh process. Physical reads above 1% of the
compressed size or 1 MiB, whichever is larger, invalidate a run. Missing or sampled counters cannot confirm
residency and are labeled `unverified`. `wall_seconds` includes startup. `mib_per_second` uses decoded bytes
and decoder time, excluding imports.

Compare decoder times within the same input and repetition against guarded rapidgzip at the CLI's default
`--parse-workers` count. Production qualification uses that same count. If affinity or a CPU quota limits
the machine, the screen also measures half the available CPU count (at least one worker) when it differs
from the default. Both counts are included even if the worker list omits them, and all runs count against
`max_runs`. The summary reports the range, median absolute deviation, median paired
speedup and wins. A direction needs at least three complete pairs, a majority of wins or losses and a median
time difference of at least 5% that exceeds the median absolute deviation of the paired fractions. Otherwise,
or without the baseline, the comparison is inconclusive. These are screening rules, not a significance test
or a prediction of conversion time. Use a new directory to rerun a screen.

#### Reusable datasets

Cut the pilot input locally, without changing the original dump:

```shell
uv run python benchmarks/subset.py cut --source discogs_20261201_releases.xml.gz --records 1000000 --output DIR
```

Both `cut` and `fetch` write gzip/DEFLATE. They use the first gzip member's compression hint (`XFL`):
maximum selects level 9, fastest selects level 1, and an absent or unrecognized hint falls back to level 6.
The header doesn't identify the publisher's exact level or tool. Each new subset's `subset.json` records
the hint, how the level was chosen, and the Python gzip and zlib versions used to write it. Later members
may use different settings. A subset is recompressed, not a byte-for-byte slice of the publisher's archive.
Dataset verification and gzip screening both check the subset's own gzip hint against the recorded writer
level when present. They cannot distinguish levels that share a hint. Older subsets without compression
metadata still work. Older harness versions that predate the `compression` field cannot read new manifests.

Use the **same prepared files** for the local study and the AWS pilot. The dataset ID is the SHA-256 of a
canonical `subset.json`. It covers the date, provenance, record counts, compressed and XML sizes and checksums,
and whether each file is a subset or a complete dump. The recorded Python and zlib versions are part of
the provenance. Changing either version changes the dataset ID even if the compressed bytes are identical.
Results from different dataset IDs are ranked separately.

The following commands use the `DiscogskitBenchmark` sandbox profile described below. Review the templates
first. `create-foundation` creates the shared network and private bucket, not the benchmark machines.

```shell
just aws-bench create-foundation --profile PROFILE --account-id ACCOUNT
just aws-bench dataset publish DIR --profile PROFILE --account-id ACCOUNT
just aws-bench dataset list --profile PROFILE --account-id ACCOUNT
just aws-bench dataset inspect ID --profile PROFILE --account-id ACCOUNT
just aws-bench dataset fetch ID NEW_DIR --profile PROFILE --account-id ACCOUNT
```

Use the full dataset ID. `fetch --manifest-only` downloads just the manifest for offline planning. A full fetch
verifies the downloads before making the directory available. Keep or remove local copies as needed.
Publishing verifies the files and uploads missing objects before the manifest. Rerun after interruption:
completed files are checked, not replaced. S3 aborts unfinished multipart uploads after a day.

`datasets/` uses S3 Standard and has no automatic expiration. Budget for storage, requests and downloads
outside AWS separately from the machine ceilings. To recover space, first destroy campaigns that reference
the dataset, then use `just aws-bench dataset delete ID --confirm-delete ID --profile PROFILE --account-id ACCOUNT`.
`just aws-bench dataset prune --profile PROFILE --account-id ACCOUNT` previews unpublished groups of files
older than seven days. Pass `--apply` to delete them. Interrupted operations can leave temporary claims
under `inputs/` that prevent deletion until they expire.

#### Disposable AWS machines

`just aws-bench plan pilot --account-id ACCOUNT --dataset subset=DIR` is offline. `run` requires a published
dataset matching that manifest. It does not upload dumps. For the full study, use a larger
subset for screening and `--dataset full=DIR` for all four complete dumps from a different date. Pass
`--pricing-report FILE` to compare the planned usage with a priced AWS Pricing Calculator JSON report.
The ceilings apply to one pass, not retries, and are not a spending cap.

For the [release regression](#measuring-postgresql-release-regressions), plan one worker:

```shell
just aws-bench plan c1 --account-id ACCOUNT --dataset subset=SUBSET --pricing-report FILE
```

Check the [source pins](benchmarks/aws/c1-sources.json) in the plan. The worker prepares those
commits, including xml2db for its fixtures, without resolving branch heads. It runs 15 qualification
cases and up to 12 subset loads on one `m8i.xlarge`. PostgreSQL runs on the same host, not as a
separate service. The four-hour host limit includes preparation. With the guard allowance, approve
at most one instance, 5.5 instance-hours and 128 GiB of gp3. C1 refuses a high estimate over $1.31
and does not allow `--retry`. This checks the estimate, not the bill.

Collect `release-regression/summary.md` and `summary.json` with the plan, qualification, PostgreSQL
inventory and run results. A partial upload without a completed summary and a successful worker
status is not a comparison. The host uploads after qualification and each block, not during a load.
If the worker stops early, check the stage in `status.json`, `prepare-failure.json` for a failed
installation, or the reasons in `summary.json` for an aborted experiment. The `sandbox` stage tests
Bubblewrap as the worker before downloading the subset. On Ubuntu 24.04 it can add a
[per-executable user namespace rule](https://documentation.ubuntu.com/release-notes/24.04#unprivileged-user-namespace-restrictions)
for `/usr/bin/bwrap` without disabling AppArmor system-wide.

For the gzip screen, plan both datasets together:

```shell
just aws-bench plan gzip --account-id ACCOUNT --dataset subset=SUBSET --dataset full=ARTISTS
```

Use the million-release subset and a separate directory containing only the original artists dump and
its manifest. Both must match `dump_date` in [the campaign](benchmarks/aws/campaigns/gzip.yaml)
(`20261201`). Each Linux machine qualifies both inputs before timing them, without PostgreSQL. Workers
upload results after qualification, between repetition blocks and at the end. Run the same approved
command again after the first machine finishes to start the second architecture.

Before paying for timing runs, check `failed.production` in a local `--qualify-only` run's
`qualification.json`. It must be empty, even if other decoders failed. Until production passes,
expect qualification results only, not speed comparisons.

Review the plan, the [templates](benchmarks/aws/templates) and the price report before using `just aws-bench run`.
It requires a clean reviewed commit, the plan digest, explicit resource ceilings, a report covering EC2, gp3 and
public IPv4 usage, and a sandbox IAM Identity Center profile in `us-east-2` with the `DiscogskitBenchmark`
permission set. Administrator profiles are rejected. The account administrator must provision the
`discogskit-benchmark-execution` CloudFormation role and the `discogskit-benchmark-boundary` permissions
boundary first. Stack roles and instance profiles use the `/discogskit-benchmark/` path. The launcher checks
the template policies with IAM Access Analyzer before deployment. The plan pins the archive checksum;
both the launcher and each host verify the archive before use. Launch and destruction take the same
exclusive campaign lock, even across phases. An abandoned lock expires with campaign inputs.
If CloudFormation rejects a worker request, the launcher releases the reservation and removes any
database server it started for that worker. Correct the error and run again. If the outcome is uncertain,
the launcher leaves the server running and keeps the reservation until the worker reports completion
or its deadline passes. If the worker stack fails after launch, check `status`. When the assignment
shows `active: false`, use `--retry` with its ID. Retrying replaces that assignment's previous results.
See `just aws-bench run --help` for options.

Use `status` to check progress and `collect` to download results to a new directory **before** `destroy` deletes
the campaign's stacks and objects. A host watchdog and an independent AWS schedule limit instance lifetimes.
They don't remove the stacks. `destroy` keeps the shared `dkbench-foundation` network, bucket and datasets.
Campaign inputs expire after seven days and results after 30 days. After deleting the datasets, remove the network and
bucket with `just aws-bench destroy-foundation --account-id ACCOUNT --profile PROFILE --confirm-destroy dkbench-foundation`.
This refuses to delete the foundation while benchmark stacks, objects or multipart uploads remain.


## Development

[just](https://github.com/casey/just) runs the development tasks: `just --list` shows them all.

### Releasing

Between releases, `main` carries the next version as a [PEP 440](https://peps.python.org/pep-0440/) development
release, such as `0.2.0.dev0`, which sorts below `0.2.0`, so installers never prefer a build from `main` over a
release. `main` only changes through pull requests, so a release takes three steps, each run from a clean `main` equal
to `origin/main`:

1. `just release-prepare` opens a pull request that sets the release version (`0.2.0.dev0` → `0.2.0`) and changes
   nothing else. Merging it is the go/no-go decision.
2. After it merges, update `main` and run `just release`. It refuses a development or release-candidate version and an
   existing tag, creates the signed tag `v0.2.0` on the release commit, and pushes only the tag. The tag starts the
   [release workflow](.github/workflows/release.yml), which checks that the tag matches the version, publishes to
   PyPI and creates the GitHub release, and `just release` waits for it.
3. `just release-next` opens a pull request that starts the next minor version's development (`0.2.0` →
   `0.3.0.dev0`). Pass `patch` or `major` for `0.2.1.dev0` or `1.0.0.dev0` instead.

Each recipe takes `--dry-run`, which runs its checks and prints what it would do without creating a branch, a tag or a
pull request.

## License

discogskit is licensed under the [Apache License 2.0](LICENSE.txt).
