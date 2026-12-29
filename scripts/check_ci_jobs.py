"""Fail unless every job of the selected checks succeeded in a run of ``qa.yml``.

Usage::

    python scripts/check_ci_jobs.py <repository> <run-id> <attempt> <selection> \\
        --needs <json> [--macos true|false] [--wait <seconds>]

<selection> is the answer of the ``select`` job: ``full``, every job of the QA, or ``version-only``, the one job that
replaces them. Any other answer, an empty one included, fails. ``--macos`` says whether the run was asked for the macOS
jobs too, which are then required.

Two sources have to agree. ``--needs`` is the ``needs`` context of the ``ci-passed`` job, one result per job id: the
selected jobs must be ``success``, the others ``skipped``, and an id this script does not know fails, so a new job can't
be left out. Those results merge the entries of a matrix and only name the job ids, so the jobs API must also list each
job by name, one per matrix entry, with the conclusion ``success``.

GitHub can list a job, or its conclusion, some seconds after the jobs that need it start. ``--wait``, 0 by default, is
how long to wait for the list. A job that ended without success fails the script at once.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from typing import Any

# The jobs of qa.yml by id, with the `name` of each matrix entry. Keep in step with the workflow.
PYTHONS = ("3.11", "3.12", "3.13", "3.14", "3.15")
FULL = {
    "dead-code": ("Dead code",),
    "lint": ("Lint",),
    "test": tuple(f"Test (Python {python})" for python in PYTHONS),
    "test-lowest": ("Test (lowest dependencies)",),
    "typecheck": ("Type check",),
}
MACOS = (
    *(f"Test (Python {python}, macOS)" for python in PYTHONS),
    "Type check (macOS)",
)
SELECT = {"select": ("Select checks",)}
VERSION_ONLY = {"version-only": ("Version-only checks",)}
SELECTIONS = {"full": SELECT | FULL, "version-only": SELECT | VERSION_ONLY}

POLL_SECONDS = 5
# gh has no time limit of its own.
REQUEST_SECONDS = 30


def fail(errors: list[str]) -> None:
    for error in errors:
        print(f"check_ci_jobs: {error}", file=sys.stderr)
    raise SystemExit(1)


def judge_needs(needs: dict[str, dict[str, Any]], selection: str) -> list[str]:
    """What is wrong with the result of each job id."""
    known = SELECT | FULL | VERSION_ONLY
    errors = []
    for job in sorted(known.keys() | needs.keys()):
        result = needs[job]["result"] if job in needs else "missing from needs"
        if job not in known:
            errors.append(f"{job}: unknown to scripts/check_ci_jobs.py")
        elif job in SELECTIONS[selection]:
            if result != "success":
                errors.append(f"{job}: {result}")
        elif result != "skipped":
            errors.append(
                f"{job}: {result}, though the {selection} checks leave it out"
            )
    return errors


def judge_jobs(
    jobs: list[dict[str, Any]], expected: list[str]
) -> tuple[list[str], list[str]]:
    """What is wrong for good, and what may still change while GitHub updates its list."""
    final, pending = [], []
    listed = set()
    for job in jobs:
        # In a run of release.yml, GitHub puts the name of the calling job first: "QA / Lint".
        name = job["name"].rpartition(" / ")[2]
        if name not in expected:
            continue
        listed.add(name)
        if job["status"] != "completed":
            pending.append(f"{name}: {job['status']}")
        elif job["conclusion"] != "success":
            final.append(f"{name}: {job['conclusion']}")
    pending += [
        f"{name}: missing from the run" for name in expected if name not in listed
    ]
    return final, pending


def read_jobs(repository: str, run_id: str, attempt: str) -> list[dict[str, Any]]:
    """The jobs of one attempt of the run. Raises ValueError when GitHub does not list them."""
    path = f"repos/{repository}/actions/runs/{run_id}/attempts/{attempt}/jobs"
    try:
        result = subprocess.run(
            ["gh", "api", f"{path}?per_page=100"],
            capture_output=True,
            check=False,
            text=True,
            timeout=REQUEST_SECONDS,
        )
    except subprocess.TimeoutExpired as error:
        raise ValueError(
            f"could not list the jobs of run {run_id}: no answer in {REQUEST_SECONDS} s"
        ) from error
    if result.returncode != 0:
        reason = result.stderr.strip() or f"gh exited {result.returncode}"
        raise ValueError(f"could not list the jobs of run {run_id}: {reason}")
    return json.loads(result.stdout)["jobs"]


def main() -> None:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("repository")
    parser.add_argument("run_id")
    parser.add_argument("attempt")
    parser.add_argument("selection")
    parser.add_argument("--macos", choices=("true", "false"), default="false")
    parser.add_argument("--needs", required=True, type=json.loads)
    parser.add_argument("--wait", default=0, type=float)
    args = parser.parse_args()

    if args.selection not in SELECTIONS:
        fail([f"no checks were selected: the selection is {args.selection!r}"])
    if errors := judge_needs(args.needs, args.selection):
        fail(errors)

    expected = [name for names in SELECTIONS[args.selection].values() for name in names]
    if args.selection == "full" and args.macos == "true":
        expected += MACOS
    deadline = time.monotonic() + args.wait
    while True:
        try:
            jobs = read_jobs(args.repository, args.run_id, args.attempt)
            final, pending = judge_jobs(jobs, expected)
        except ValueError as error:
            final, pending = [], [str(error)]
        if not final and not pending:
            break
        left = deadline - time.monotonic()
        if final or left <= 0:
            fail(final + pending)
        time.sleep(min(POLL_SECONDS, left))
    print(
        f"{args.selection}: all {len(expected)} jobs succeeded: {', '.join(expected)}"
    )


if __name__ == "__main__":
    main()
