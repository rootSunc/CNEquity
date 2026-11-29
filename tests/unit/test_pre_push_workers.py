"""The pre-push worker budget stays inside the machine."""

import runpy
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PLAN = runpy.run_path(str(ROOT / "scripts/dev/pre_push_workers.py"))
suite_plan = PLAN["suite_plan"]
GIB = 1024**3


def test_two_suites_on_a_24gb_machine_get_four_workers_each():
    # 15 cores and half of them per suite is what killed the workers.
    assert suite_plan(24 * GIB, 15, 2) == (4, "parallel")


def test_a_4gb_machine_runs_the_two_suites_one_after_another():
    assert suite_plan(4 * GIB, 4, 2) == (1, "serial")


def test_one_suite_uses_the_cores_when_memory_allows():
    assert suite_plan(64 * GIB, 8, 1) == (8, "serial")


def test_unknown_memory_uses_a_single_worker():
    assert suite_plan(0, 15, 2) == (1, "serial")
