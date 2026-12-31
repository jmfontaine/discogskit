# AGENTS.md

Guidance for AI coding agents working in this repository.

## Project

discogskit is a CLI toolkit for converting and loading Discogs XML data dumps into Parquet, JSONL, SQLite, and PostgreSQL.

## Commands

All commands use [just](https://github.com/casey/just) as the task runner and [uv](https://docs.astral.sh/uv/) for package management.

```bash
just setup              # Install deps + pre-commit hooks
just test               # All tests
just test-unit          # Unit tests only (no Docker needed)
just test-integration   # Integration tests (needs Docker for PostgreSQL)
just test-cov           # Tests with coverage
just test -k "test_name"  # Run a single test by name
just format             # Auto-format (ruff + pyproject-fmt)
just lint-fix           # Lint and auto-fix (ruff)
just type-check         # Type check (ty)
just verify-types       # Public API type coverage (pyright)
just qa                 # All quality checks
just dead-code          # Find unused code
just deps-unused        # Find unused/undeclared deps
just skill-references   # Regenerate the agent skill's command, schema and DDL references
just version-only N     # Check, as CI does, whether pull request N changes the project version and nothing else
```

## Architecture

### Pipeline (5 stages)

The core is a multi-process pipeline in `src/discogskit/pipeline.py`:

1. **Decompress** — `rapidgzip` parallel decompression of .xml.gz, run in a child process (spawn start method) so that rapidgzip aborting or hanging on truncated input ends in `DecompressError`: the parent raises it when the child dies or exits non-zero (even after reporting success) or reports no progress for `_STALL_TIMEOUT`, and kills the child on every failure. Before publication, zlib checks the gzip headers through the first byte of the last member or to EOF for an empty last member. A `filelock.ReadWriteLock` on `<name>.xml.lock` lets concurrent runs share the XML (write lock to decompress/delete, read lock to read). A `<name>.xml.discogskit` marker recording the source .gz and the XML's inode, size and mtime marks that XML as discogskit's own, the only kind it reuses or deletes. An owned cache without `gzip_headers_checked: true` is rebuilt before reuse.
2. **Split** — Memory-mapped scanning for XML element boundaries, producing byte-range chunks (`entities/_split.py`)
3. **Parse** — Worker processes the pipeline starts itself (`multiprocessing`, spawn start method), each with a connection of its own, run the shared `entities/_worker.py` worker on each chunk with lxml and emit Arrow IPC buffers, plus, with `--strict`, the paths of the elements no parser handled; workers print nothing, and the main process reports each path once per entity
4. **Write** — Single writer thread (one-worker `ThreadPoolExecutor`) deserializes IPC and writes to target format. A chunk counts against a budget of `parse_workers + write_queue` from parse submission until its write completes, and the main thread submits chunks only while under it, so a slow writer idles the workers instead of piling parsed chunks up in memory. The main thread waits on the workers' connections, their process sentinels and the writes together (`multiprocessing.connection.wait`), so parse errors, a dead worker (`BrokenProcessPool`, even one killed halfway through sending its result) and writer errors re-raise as soon as they happen. Once every chunk is written, the main process closes the workers' task pipes so they exit by themselves, and kills any still running after `_EXIT_GRACE`; any failure kills the parse workers at once. Always with SIGKILL, never SIGTERM, which a worker can ignore or handle. On Ctrl+C the main thread calls the writer's `cancel()`, because ADBC cancels a statement on SIGINT only on the main thread
5. **Index/Cleanup** — Parallel index creation for DB targets, optional XML cleanup

Multiprocessing is used because lxml is CPU-bound and holds the GIL. Arrow IPC is the inter-process format: each worker sends its chunk's table names pickled, then writes each table's Arrow IPC buffer to its connection as it is, so nothing walks the rows as Python objects or copies the buffers on the way out.

### Key modules

- **`entities/`** — One module per Discogs entity (artists, labels, masters, releases) with its table schemas and record parser, plus the definitions and parsers they share (`_def.py`: `EntityDef`, `ChunkArgs`, `Cols`, and the artist-credit, video and ref parsers `parse_artist_children`, `parse_video`, `parse_refs`), the shared splitter (`_split.py`) and chunk worker (`_worker.py`). `entities/__init__.py` builds `ENTITIES` from an explicit tuple of the modules' `ENTITY` definitions. Writers generate SQL DDL from the schemas. Releases is the most complex (12 normalized tables).
- **`writers/`** — Output format implementations (parquet, jsonl, sqlite, postgresql); the two file writers share their output checks, staging and cleanup through `_FileWriter` in `_files.py`. In `__init__.py`, `get_writer` picks the database writer from a DSN and `get_file_writer` the file writer from a format; `convert` and `load` build their writers through them, and both reject an unusable option with `ValueError` before any file exists.
- **`cli.py`** — Typer CLI with `convert`, `load` and `skills` commands.
- **`_skills.py` and `skills/`** — `discogskit skills` serves the agent guide bundled in `skills/core/` (`SKILL.md` and `references/*.md`); `skills/discogskit/SKILL.md` at the repository root is only the discovery stub agents install. `references/commands.md`, `schemas.md` and `ddl.md` are generated by `scripts/skill_references.py` from the CLI, the entity schemas and the writers' DDL: run `just skill-references` after changing any of them (`tests/test_skills.py` fails until you do). `SKILL.md` and `references/queries.md` are hand-written; the SQLite queries are run by the tests.
- **`decompress.py`** — Gzip decompression wrapper using rapidgzip; `ensure_xml` returns an `XmlLease` the pipeline holds while it reads the XML.
- **`__init__.py`** — The supported Python API is the package's `__all__`, documented in the README's "Python API" section; `pipeline`, `writers` and `entities` declare their share in their own `__all__`. Changing it means updating the README too.
- **`_console.py`** — All output goes through `status()`, `error()` and `current()`, never `print()`: `pipeline.run()` points `current()` at the caller's console for the run, including the writer thread.

### Entity pattern

Each entity module (e.g., `artists.py`) imports what it shares from `entities/_def.py`, never from the `entities` package, and defines this interface, plus any private helpers its parser needs (e.g. `_append_refs`):
- `SCHEMAS: dict[str, pa.Schema]` — one Arrow schema per table; the first table is the root table, and dict order is the table order
- `TABLE_WEIGHTS` — relative flush cost per table, used to balance PostgreSQL write workers
- `append_record(cols, elem, unknown)` — parses one record element into the column accumulators
- `record_id(elem)` — returns a record element's id as written in the XML, or `None` when it has none
- `ENTITY = EntityDef(...)`. `name` is the XML container (`artists`), which the worker uses for the XML envelope; `root_tag` is the record element (`artist`), which the splitter uses for its patterns and the worker for the records it parses; `fk_column` (required) is the column every non-root table uses to reference the root table's `id`, which the SQLite and PostgreSQL writers index and, with `--fk`, constrain

A new entity module also needs its `ENTITY` added to the tuple in `entities/__init__.py`.

## Testing

- Unit tests run without external services. Integration tests are the ones that need a PostgreSQL container (testcontainers, Docker); mark only those `integration`. SQLite, JSONL, Parquet and decompression tests are unit tests.
- PostgreSQL container tests skip when Docker is unavailable. With `DISCOGSKIT_REQUIRE_DOCKER=1`, set on the Ubuntu CI jobs, they fail instead. The `benchmarks/run.py` tests that need GNU `time` do the same with `DISCOGSKIT_REQUIRE_GNU_TIME=1`. The Ubuntu Python 3.13 job also sets `DISCOGSKIT_REQUIRE_BWRAP=1` and `DISCOGSKIT_REQUIRE_PG18=1` for the comparison isolation tests. These use a private, socket-only server from native PostgreSQL 18 binaries on `PATH`, never an existing service. All four checks use `require_or_skip()` in `tests/conftest.py`.
- Test markers: `unit` (default), `integration`.
- Fixtures with XML snippets in `tests/conftest.py`, with shared helpers such as `parse_file()` (parse a file as one chunk), `write_dump()` (write a gzipped dump) and `unstyle()` (strip ANSI styling from CLI output); use them rather than repeating their code.

## Quality gates

Before finishing a change, run `just format && just lint-fix && just type-check && just test-unit`. Pre-commit hooks run the same checks plus dead-code detection and deptry.

`CI passed`, the `ci-passed` job in `.github/workflows/qa.yml`, is the only required status check. It needs every other job in that workflow and runs `scripts/check_ci_jobs.py`, which requires each job of the selected checks to have succeeded, every matrix entry included. A job added there must be added to its `needs` and to that script, and a job renamed or resized there changed in the script too; no ruleset change is required.

QA runs on pull requests to `main`, including every layer of a GitHub stack based on `main`. Upper layers run full QA without loading the version check from an unmerged branch.

The `select` job runs `version-only` only for a pull request directly targeting `main` that changes just the project version in `pyproject.toml` and `uv.lock`, the way `just release-prepare` or `just release-next` does. That job checks the lockfile, then the built wheel, source archive and installed CLI (`scripts/check_package.py`). `scripts/check_version_only.py`, whose docstring gives the rule, decides from the whole diff, never from a title, label or branch name. Every other pull request in the workflow, one the script can't judge, a push to `main`, a manual run and a release get the full QA. A change to what the two recipes write must update that script too, or their pull requests run the full QA.

## Design principles

Apply the [design priorities](README.md#design-priorities) in order when choosing implementations, evaluating
benchmarks and setting defaults:

1. **Data integrity.** Reject any optimization that compromises correctness or hides errors.
2. **Duration.** Minimize end-to-end time, including decompression and index creation. A faster stage alone
   does not justify a change.
3. **Memory.** Prefer lower memory use at equal speed. Under memory pressure, reduce throughput as needed to
   finish the job rather than run out of memory.
4. **Disk space.** Reduce temporary storage and output size only after satisfying the higher priorities.

Keep tuning out of the common workflow. Choose defaults that work well without user intervention. Expose an
override only when measurements show a meaningful benefit for a specific workload or environment that the
defaults cannot cover. Keep other implementation details internal.

### Implementation guidelines

- **Never assume anything about Discogs data; always confirm** — The dumps are inconsistent in many surprising ways. Don't rely on any property of their content or formatting (line breaks, indentation, nesting, comments/CDATA, encoding, which fields are present, value types, unique IDs) unless it's confirmed against real dumps, and even then handle the other cases or fail loudly. Fixtures and generated samples only show which cases the code supports; they never confirm what real dumps contain. Mark an unconfirmed claim as an assumption; never base a design on one.
- **Fail early, fail hard** — Discogs data can be inconsistent. Never silently ingest bad data. Validation errors surface at parse time. When in doubt, reject with a helpful error.
- **Explicit over implicit** — No magic auto-discovery. Users specify exactly what to process.
- **Profile before optimizing** — Don't optimize on speculation. Measure first.

## Conventions

- Python 3.11+ (developed on 3.13)
- Type annotations throughout; `py.typed` marker for PEP 561
- `ty` is the primary type checker; `pyright` is used only for `--verifytypes`
- `rapidgzip` has no type stubs — it's in `allowed-unresolved-imports`
- **Alphabetical ordering** for: class attributes, CLI options, database columns, dict keys, enum members, function definitions in a class, imports, just recipes, keyword arguments. Exception: `id` always comes first in DB tables.
- **No `# type: ignore`** — Use `cast()`, `TypeGuard`, or `Protocol` instead.
- **Annotate `@contextmanager` functions `-> Generator[T, None, None]`**, never `-> Iterator[T]`: `ty` reports the `Iterator` form as a deprecated overload and `ty check` exits 1 on that warning, which fails CI. Spell the `Generator` arguments out, as `_console.using()` and `_interruptible()` do
- **Comment tags**: `TODO` (planned work), `FIXME` (known bug), `HACK` (temporary workaround), `KLUDGE` (intentional deviation with documented reason — not temporary, include why and a reference).

## Shared Workflow

This repository follows the shared workflow: the `github-workflow` skill's repository
setup describes its GitHub settings, rulesets, labels and templates. Those settings are
managed as code outside this repository; change them there, never with `gh api` or the
GitHub web UI.

### Deviations From the Shared Workflow

- **Version-only pull requests skip the automatic agent review.** Pull request `N` qualifies only when `just version-only N` exits 0, run from an up-to-date checkout of `main`, never from the pull request's branch, which could change the recipe or this entry. It is the check CI selects its jobs with. An unattended run calls it in the environment its launcher provides, which reaches GitHub over HTTPS and never through a personal SSH agent. Run it again whenever the head or the base changes; when it fails or can't run, for any reason, do the agent review. A stack and an explicit request for a review always get one. The required checks, the maintainer's review and the manual merge stay.
