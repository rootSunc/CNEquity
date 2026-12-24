"""Find a green CI run for this exact source tree.

Commits are re-dated before they reach main, which gives them new SHAs while
the files stay the same. CI evidence is therefore keyed by the git tree: a
successful push run of ci.yml on ``dev`` or ``main`` whose head commit has the
same tree proves the same code passed. A manual run is never evidence (it may
cover one platform only), nor is a pull request (its code may come from a fork).

    python scripts/dev/ci_evidence.py --tree <tree-sha>
    python scripts/dev/ci_evidence.py --commit HEAD

Prints the matching run's URL and exits 0, or exits 1 when there is none.
Reads the repository from ``GITHUB_REPOSITORY`` or ``gh``'s current repo.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterable

BRANCHES = ("dev", "main")


def matching_run(runs: Iterable[dict], tree: str) -> dict | None:
    """The newest successful push run on dev or main that tested *tree*."""
    for run in runs:
        if (
            run.get("event") == "push"
            and run.get("conclusion") == "success"
            and run.get("head_branch") in BRANCHES
            and (run.get("head_commit") or {}).get("tree_id") == tree
        ):
            return run
    return None


def _gh_runs(repo: str, branch: str) -> list[dict]:
    out = subprocess.run(
        [
            "gh",
            "api",
            "--method",
            "GET",
            f"repos/{repo}/actions/workflows/ci.yml/runs",
            "-f",
            "event=push",
            "-f",
            f"branch={branch}",
            "-f",
            "status=success",
            "-F",
            "per_page=50",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)["workflow_runs"]


def _repo() -> str:
    repo = os.environ.get("GITHUB_REPOSITORY")
    if repo:
        return repo
    return subprocess.run(
        ["gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def find(tree: str, repo: str, fetch: Callable[[str, str], list[dict]] = _gh_runs) -> dict | None:
    runs = [run for branch in BRANCHES for run in fetch(repo, branch)]
    runs.sort(key=lambda run: run.get("created_at", ""), reverse=True)
    return matching_run(runs, tree)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tree")
    group.add_argument("--commit", help="a local commit-ish; its tree is looked up")
    args = parser.parse_args(argv)
    tree = (
        args.tree
        or subprocess.run(
            ["git", "rev-parse", f"{args.commit}^{{tree}}"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    )
    run = find(tree, _repo())
    if run is None:
        print(f"ci_evidence: no green CI push run on dev or main for tree {tree}", file=sys.stderr)
        return 1
    print(run["html_url"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
