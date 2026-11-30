"""The pre-push worker budget stays inside the machine."""

import runpy
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
worker_count = runpy.run_path(str(ROOT / "scripts/dev/pre_push_workers.py"))["worker_count"]
GIB = 1024**3


def test_a_24gb_machine_gets_four_workers():
    assert worker_count(24 * GIB, 15) == 4


def test_a_small_machine_still_gets_one_worker():
    assert worker_count(4 * GIB, 4) == 1


def test_the_cores_cap_the_count_when_memory_allows():
    assert worker_count(64 * GIB, 8) == 8


def test_unknown_memory_uses_a_single_worker():
    assert worker_count(0, 15) == 1
