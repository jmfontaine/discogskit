"""Run repository-internal experiments, without provisioning any infrastructure."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import psycopg
from filelock import Timeout

from .ci import BenchmarkError
from .harness import dataset, environment, plan, results, runner


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("inspect", help="Show available resources and CLI defaults")
    commands.add_parser(
        "index", help="Index full dumps from one date without replacing a manifest"
    ).add_argument("directory", type=Path)
    prepare = commands.add_parser(
        "prepare", help="Resolve and install comparison subjects into a new directory"
    )
    prepare.add_argument("experiment", type=Path)
    prepare.add_argument("--output", required=True, type=Path)
    replay = prepare.add_mutually_exclusive_group()
    replay.add_argument(
        "--pins", type=Path, help="Replay a trusted platform-specific pins.json"
    )
    replay.add_argument(
        "--sources", type=Path, help="Use commits from a portable sources.json"
    )
    commands.add_parser(
        "smoke", help="Check installed comparison subjects in offline sandboxes"
    ).add_argument("directory", type=Path)
    compare = commands.add_parser(
        "compare", help="Exercise prepared tools on small PostgreSQL fixtures"
    )
    compare.add_argument("experiment", type=Path)
    compare.add_argument("--tools", required=True, type=Path)
    compare.add_argument(
        "--qualify",
        type=Path,
        metavar="DUMPS",
        help="Check semantics and failure behavior using small samples of the four local dumps",
    )
    compare.add_argument("--pg-bin", type=Path, help="PostgreSQL 18 binary directory")
    destination = compare.add_mutually_exclusive_group(required=True)
    destination.add_argument(
        "--output", type=Path, help="New private results directory"
    )
    destination.add_argument(
        "--plan-only",
        action="store_true",
        help="Preview without executing any subjects",
    )
    regression = commands.add_parser(
        "regression", help="Compare pinned discogskit builds on a release subset"
    )
    regression.add_argument("experiment", type=Path)
    regression.add_argument("--dataset", required=True, type=Path)
    regression.add_argument("--tools", required=True, type=Path)
    regression.add_argument("--output", required=True, type=Path)
    regression.add_argument(
        "--pg-bin", type=Path, help="PostgreSQL 18 binary directory"
    )
    screen = commands.add_parser(
        "gzip", help="Qualify gzip decoders and measure warmed-input decoding"
    )
    screen.add_argument("experiment", type=Path)
    screen.add_argument(
        "inputs", nargs="+", type=Path, help="Verified Discogs .xml.gz files"
    )
    screen.add_argument(
        "--output", required=True, type=Path, help="New results directory"
    )
    screen.add_argument(
        "--qualify-only", action="store_true", help="Stop after integrity checks"
    )
    for command in ("plan", "run"):
        sub = commands.add_parser(
            command,
            help="Preview resolved runs" if command == "plan" else "Run a new study",
        )
        sub.add_argument("experiment", type=Path)
        sub.add_argument(
            "--dataset",
            type=Path,
            required=command == "run",
            help="Directory containing subset.json and dumps",
        )
        if command == "run":
            sub.add_argument(
                "--output",
                type=Path,
                required=True,
                help="New directory for results and temporary workspace",
            )
    commands.add_parser("resume", help="Continue an interrupted study").add_argument(
        "directory", type=Path
    )
    commands.add_parser(
        "report", help="Rebuild summaries from completed runs"
    ).add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "inspect":
            print(
                json.dumps(
                    environment.discover(Path.cwd())
                    | {"defaults": {k: plan.defaults(k) for k in plan.TARGETS}},
                    indent=2,
                )
            )
        elif args.command == "prepare":
            from .harness.comparison.prepare import prepare as install

            install(args.experiment, args.output, args.pins, source_file=args.sources)
            print(args.output / "sources.json")
            print(args.output / "pins.json")
        elif args.command == "smoke":
            from .harness.comparison.smoke import smoke

            return int(not smoke(args.directory))
        elif args.command == "compare":
            from .harness.comparison.runner import compare as run_comparison

            return int(
                not run_comparison(
                    args.experiment,
                    args.tools,
                    args.output,
                    binaries=args.pg_bin,
                    qualify=args.qualify,
                )
            )
        elif args.command == "regression":
            from .harness.comparison.regression import run

            return int(
                not run(
                    args.experiment,
                    args.dataset,
                    args.tools,
                    args.output,
                    binaries=args.pg_bin,
                )
            )
        elif args.command == "gzip":
            from .harness.gzip.screen import screen_decoders

            return int(
                not screen_decoders(
                    args.experiment,
                    args.inputs,
                    args.output,
                    qualify_only=args.qualify_only,
                )
            )
        elif args.command == "index":
            dataset.index(args.directory)
            print(
                dataset.dataset_id(dataset.read_manifest(args.directory, verify=False))
            )
        elif args.command == "plan":
            data = (
                dataset.read_manifest(args.dataset, verify=False)
                if args.dataset
                else None
            )
            schedule = plan.build(
                plan.load(args.experiment),
                environment.discover(Path.cwd())["cpus"],
                data,
                host_cpus=os.cpu_count() or 1,
            )
            print(json.dumps({"count": len(schedule["runs"]), **schedule}, indent=2))
        elif args.command == "run":
            return int(
                not runner.run(
                    args.output, experiment=args.experiment, source=args.dataset
                )
            )
        elif args.command == "resume":
            return int(not runner.run(args.directory))
        else:
            print(results.report(args.directory))
    except KeyboardInterrupt:
        return 130
    except psycopg.Error as exc:
        print(f"PostgreSQL error: {type(exc).__name__}", file=sys.stderr)
        return 1
    except (
        BenchmarkError,
        KeyError,
        TypeError,
        ValueError,
        OSError,
        RuntimeError,
        Timeout,
        EOFError,
        subprocess.SubprocessError,
    ) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
