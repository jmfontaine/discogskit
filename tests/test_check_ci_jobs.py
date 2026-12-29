"""Tests for scripts/check_ci_jobs.py: when the required check ``CI passed`` is green.

A fake ``gh`` answers with the job lists the GitHub API would send.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import check_ci_jobs

FULL_IDS = ("dead-code", "lint", "test", "test-lowest", "typecheck")
LINUX = (
    "Dead code",
    "Lint",
    "Test (Python 3.11)",
    "Test (Python 3.12)",
    "Test (Python 3.13)",
    "Test (Python 3.14)",
    "Test (Python 3.15)",
    "Test (lowest dependencies)",
    "Type check",
)
MACOS = (
    "Test (Python 3.11, macOS)",
    "Test (Python 3.12, macOS)",
    "Test (Python 3.13, macOS)",
    "Test (Python 3.14, macOS)",
    "Test (Python 3.15, macOS)",
    "Type check (macOS)",
)

# Answers the nth call with the nth list, then repeats the last one. A string is an error `gh` prints.
_FAKE_GH = """#!{python}
import json, pathlib, sys
here = pathlib.Path(__file__).parent
calls = here / "calls"
asked = calls.read_text().splitlines() if calls.exists() else []
calls.write_text("\\n".join([*asked, " ".join(sys.argv[1:])]))
answers = json.loads((here / "answers.json").read_text())
answer = answers[min(len(asked), len(answers) - 1)]
if isinstance(answer, str):
    sys.exit(answer)
print(json.dumps({{"jobs": answer}}))
"""

Jobs = list[dict[str, str | None]]


def _needs(selection: str, **changes: str) -> dict[str, dict[str, object]]:
    """The ``needs`` context of a run whose selected jobs succeeded, except ``changes``."""
    full = selection == "full"
    results = {
        "select": "success",
        "version-only": "skipped" if full else "success",
        **dict.fromkeys(FULL_IDS, "success" if full else "skipped"),
        **{job.replace("_", "-"): result for job, result in changes.items()},
    }
    return {job: {"outputs": {}, "result": result} for job, result in results.items()}


def _jobs(
    *names: str, changes: dict[str, str | None] | None = None, prefix: str = ""
) -> Jobs:
    """The API's list: every named job succeeded, except ``changes``, where None leaves the job out."""
    states: dict[str, str | None] = {
        "Select checks": "success",
        **dict.fromkeys(names, "success"),
        **(changes or {}),
        # The gate's own job is always there, still running.
        "CI passed": "in_progress",
    }
    running = {"in_progress", "queued"}
    return [
        {
            "conclusion": None if state in running else state,
            "name": prefix + name,
            "status": state if state in running else "completed",
        }
        for name, state in states.items()
        if state is not None
    ]


class Gate:
    def __call__(
        self,
        selection: str,
        needs: dict[str, dict[str, object]],
        *answers: Jobs | str,
        options: tuple[str, ...] = (),
    ) -> list[str]:
        """The errors of the script, none when it passes."""
        (self._path / "answers.json").write_text(json.dumps(answers))
        arguments = ["owner/repo", "42", "2", selection, "--needs", json.dumps(needs)]
        self._monkeypatch.setattr(sys, "argv", ["gate", *arguments, *options])
        try:
            check_ci_jobs.main()
        except SystemExit as error:
            assert error.code == 1
            captured = self._capsys.readouterr()
            assert captured.out == ""
            assert captured.err
            return [
                line.removeprefix("check_ci_jobs: ")
                for line in captured.err.splitlines()
            ]
        assert self._capsys.readouterr().err == ""
        return []

    def __init__(
        self,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
        path: Path,
    ) -> None:
        self._capsys = capsys
        self._monkeypatch = monkeypatch
        self._path = path
        gh = path / "gh"
        gh.write_text(_FAKE_GH.format(python=sys.executable))
        gh.chmod(0o755)
        # Nothing but the fake `gh`, so no call can reach GitHub.
        monkeypatch.setenv("PATH", str(path))
        self.now = 0.0
        # The script's own `time`, not the module: subprocess sleeps too while it waits for `gh` to exit.
        clock = SimpleNamespace(monotonic=lambda: self.now, sleep=self._sleep)
        monkeypatch.setattr(check_ci_jobs, "time", clock)

    def _sleep(self, seconds: float) -> None:
        self.now += seconds

    @property
    def calls(self) -> list[str]:
        calls = self._path / "calls"
        return calls.read_text().splitlines() if calls.exists() else []


@pytest.fixture
def gate(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Gate:
    return Gate(capsys, monkeypatch, tmp_path)


def test_passes_when_every_job_of_the_full_qa_succeeded(gate: Gate) -> None:
    assert gate("full", _needs("full"), _jobs(*LINUX)) == []
    assert gate.calls == [
        "api repos/owner/repo/actions/runs/42/attempts/2/jobs?per_page=100"
    ]


def test_passes_when_the_version_only_job_succeeded(gate: Gate) -> None:
    # GitHub lists a skipped matrix job once, under its unexpanded name.
    skipped: dict[str, str | None] = {
        "Lint": "skipped",
        "Test (Python ${{ matrix.python-version }})": "skipped",
    }
    jobs = _jobs("Version-only checks", changes=skipped)
    assert gate("version-only", _needs("version-only"), jobs) == []


def test_a_release_needs_the_macos_jobs(gate: Gate) -> None:
    """``release.yml`` calls the workflow with ``macos``, and GitHub prefixes each job with the calling job's name."""
    options = ("--macos", "true")
    jobs = _jobs(*LINUX, *MACOS, prefix="QA / ")
    assert gate("full", _needs("full"), jobs, options=options) == []
    without = _jobs(*LINUX, prefix="QA / ")
    assert gate("full", _needs("full"), without, options=options) == [
        f"{name}: missing from the run" for name in MACOS
    ]


@pytest.mark.parametrize("result", ["cancelled", "failure", "skipped"])
@pytest.mark.parametrize("job", ["select", *FULL_IDS])
def test_full_qa_fails_unless_each_job_succeeded(
    gate: Gate, job: str, result: str
) -> None:
    needs = _needs("full", **{job: result})
    assert gate("full", needs, _jobs(*LINUX)) == [f"{job}: {result}"]


@pytest.mark.parametrize("result", ["cancelled", "failure", "skipped"])
@pytest.mark.parametrize("job", ["select", "version-only"])
def test_version_only_fails_unless_each_job_succeeded(
    gate: Gate, job: str, result: str
) -> None:
    needs = _needs("version-only", **{job: result})
    jobs = _jobs("Version-only checks")
    assert gate("version-only", needs, jobs) == [f"{job}: {result}"]


@pytest.mark.parametrize(
    ("state", "message"),
    [
        ("cancelled", "cancelled"),
        ("failure", "failure"),
        ("queued", "queued"),
        ("skipped", "skipped"),
        ("timed_out", "timed_out"),
        (None, "missing from the run"),
    ],
)
def test_one_matrix_entry_is_enough_to_fail(
    gate: Gate, state: str | None, message: str
) -> None:
    jobs = _jobs(*LINUX, changes={"Test (Python 3.13)": state})
    assert gate("full", _needs("full"), jobs) == [f"Test (Python 3.13): {message}"]


def test_the_short_set_never_passes_for_the_full_one(gate: Gate) -> None:
    needs, jobs = _needs("version-only"), _jobs("Version-only checks")
    assert gate("full", needs, jobs) == [
        *(f"{job}: skipped" for job in FULL_IDS),
        "version-only: success, though the full checks leave it out",
    ]
    assert gate("full", _needs("full"), jobs) == [
        f"{name}: missing from the run" for name in sorted(LINUX, key=_job_order)
    ]


def _job_order(name: str) -> int:
    return [n for names in check_ci_jobs.FULL.values() for n in names].index(name)


def test_version_only_refuses_a_run_of_the_full_qa(gate: Gate) -> None:
    needs = _needs("full", version_only="success")
    assert gate("version-only", needs, _jobs("Version-only checks", *LINUX)) == [
        f"{job}: success, though the version-only checks leave it out"
        for job in FULL_IDS
    ]


@pytest.mark.parametrize("selection", ["", "anything"])
def test_fails_without_a_selection(gate: Gate, selection: str) -> None:
    """A failed ``select`` job answers nothing, whatever else succeeded."""
    assert gate(selection, _needs("full"), _jobs(*LINUX)) == [
        f"no checks were selected: the selection is {selection!r}"
    ]


@pytest.mark.parametrize(("result", "code"), [("failure", 1), ("success", 0)])
def test_the_exit_status_of_the_script_as_ci_runs_it(
    gate: Gate, tmp_path: Path, result: str, code: int
) -> None:
    needs = _needs("full", lint=result)
    gate("full", needs, _jobs(*LINUX))
    script = Path(check_ci_jobs.__file__)
    completed = subprocess.run(
        [sys.executable, script, "owner/repo", "42", "2", "full"]
        + ["--macos", "false", "--needs", json.dumps(needs), "--wait", "0"],
        capture_output=True,
        check=False,
        env={"PATH": str(tmp_path)},
    )
    assert completed.returncode == code


def test_fails_on_a_job_it_does_not_know(gate: Gate) -> None:
    needs = _needs("full", new="success")
    assert gate("full", needs, _jobs(*LINUX)) == [
        "new: unknown to scripts/check_ci_jobs.py"
    ]


def test_fails_on_a_job_the_gate_no_longer_needs(gate: Gate) -> None:
    needs = _needs("full")
    del needs["lint"]
    assert gate("full", needs, _jobs(*LINUX)) == ["lint: missing from needs"]


class TestWaiting:
    WAIT = ("--wait", "60")

    def test_a_failed_job_ends_the_wait(self, gate: Gate) -> None:
        jobs = _jobs(*LINUX, changes={"Lint": None, "Dead code": "cancelled"})
        assert "Dead code: cancelled" in gate(
            "full", _needs("full"), jobs, options=self.WAIT
        )
        assert len(gate.calls) == 1

    def test_a_rerun_is_judged_by_its_own_attempt(self, gate: Gate) -> None:
        """The rerun of a failed version-only job, still listed as queued at first."""
        answers = (
            _jobs("Version-only checks", changes={"Version-only checks": "queued"}),
            _jobs("Version-only checks"),
        )
        needs = _needs("version-only")
        assert gate("version-only", needs, *answers, options=self.WAIT) == []
        assert all("/attempts/2/" in call for call in gate.calls)

    def test_an_unreadable_list_fails(self, gate: Gate) -> None:
        assert gate("full", _needs("full"), "gh: Not Found (HTTP 404)") == [
            "could not list the jobs of run 42: gh: Not Found (HTTP 404)"
        ]

    @pytest.mark.parametrize(
        "first",
        [
            pytest.param(_jobs(*LINUX, changes={"Lint": None}), id="not-listed-yet"),
            pytest.param(
                _jobs(*LINUX, changes={"Lint": "in_progress"}), id="not-completed-yet"
            ),
            pytest.param("HTTP 502", id="api-error"),
        ],
    )
    def test_asks_again_until_the_list_is_up_to_date(
        self, gate: Gate, first: Jobs | str
    ) -> None:
        answers = (first, first, _jobs(*LINUX))
        assert gate("full", _needs("full"), *answers, options=self.WAIT) == []
        assert len(gate.calls) == 3
        assert gate.now == 10

    def test_gives_up_when_the_wait_is_over(self, gate: Gate) -> None:
        jobs = _jobs(*LINUX, changes={"Lint": None})
        assert gate("full", _needs("full"), jobs, options=self.WAIT) == [
            "Lint: missing from the run"
        ]
        assert gate.now == 60
