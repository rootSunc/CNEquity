"""CI evidence is keyed by source tree, so re-dated commits keep it."""

from __future__ import annotations

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "ci_evidence", ROOT / "scripts" / "dev" / "ci_evidence.py"
)
assert _spec and _spec.loader
ci_evidence = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ci_evidence)


def _run(tree="t1", *, branch="dev", event="push", conclusion="success", created="2026-12-21"):
    return {
        "event": event,
        "conclusion": conclusion,
        "head_branch": branch,
        "head_commit": {"tree_id": tree},
        "created_at": created,
        "html_url": f"https://example/{branch}/{tree}/{event}/{created}",
    }


def test_a_green_dev_run_of_the_same_tree_is_evidence():
    assert ci_evidence.matching_run([_run()], "t1") is not None


def test_a_different_tree_is_not_evidence():
    assert ci_evidence.matching_run([_run("t2")], "t1") is None


def test_manual_failed_and_other_branch_runs_are_not_evidence():
    runs = [
        _run(event="workflow_dispatch"),
        _run(event="pull_request"),
        _run(conclusion="failure"),
        _run(conclusion="cancelled"),
        _run(branch="feature"),
        _run(branch="release/v0.30.0"),
    ]
    assert ci_evidence.matching_run(runs, "t1") is None


def test_find_searches_dev_and_main_newest_first():
    fetched = []

    def fetch(repo, branch):
        fetched.append((repo, branch))
        if branch == "main":
            return [_run(branch="main", created="2026-12-20")]
        return [_run(created="2026-12-21")]

    run = ci_evidence.find("t1", "owner/repo", fetch)
    assert fetched == [("owner/repo", "dev"), ("owner/repo", "main")]
    assert run is not None and run["head_branch"] == "dev"
