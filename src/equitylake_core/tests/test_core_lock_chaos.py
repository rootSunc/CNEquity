"""kill -9 a holder of each kind of lock: the next taker gets it at once."""

from __future__ import annotations

import subprocess
import sys
import time

import pytest

from equitylake_core.lock import (
    LockUnavailable,
    lake_lock,
    lake_maintenance,
    lake_operation,
    snapshot_lock,
)
from equitylake_core.rate_limit import SourceConcurrencyLimiter
from equitylake_core.runs import run_lock

_HOLDERS = {
    "run": "from equitylake_core.runs import run_lock as f; cm = f(root, 'job')",
    "lake-write": "from equitylake_core.lock import lake_lock as f; cm = f(root / 'lake')",
    "lake-read": "from equitylake_core.lock import lake_read as f; cm = f(root / 'lake')",
    "maintenance": "from equitylake_core.lock import lake_maintenance as f; cm = f(root / 'lake')",
    "operation": "from equitylake_core.lock import lake_operation as f; cm = f(root / 'lake')",
    "snapshot": "from equitylake_core.lock import snapshot_lock as f; cm = f(root / 'lake', 7, shared=True)",
    "slot": (
        "from equitylake_core.rate_limit import SourceConcurrencyLimiter as L; "
        "cm = L('src', 1, root / 'rl').slot()"
    ),
}

_TAKERS = {
    "run": lambda root: run_lock(root, "job"),
    "lake-write": lambda root: lake_lock(root / "lake"),
    "lake-read": lambda root: lake_lock(root / "lake"),
    "maintenance": lambda root: lake_maintenance(root / "lake"),
    "operation": lambda root: lake_maintenance(root / "lake"),
    "snapshot": lambda root: snapshot_lock(root / "lake", 7, shared=False, timeout=0),
    "slot": lambda root: SourceConcurrencyLimiter("src", 1, root / "rl").slot(timeout=2),
}


def _child(kind: str, root) -> subprocess.Popen:
    script = (
        "import sys, time\nfrom pathlib import Path\nroot = Path(sys.argv[1])\n"
        f"{_HOLDERS[kind]}\n"
        "with cm:\n    print('held', flush=True)\n    time.sleep(60)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(root)], stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout.readline().strip() == "held"
    return proc


@pytest.mark.parametrize("kind", sorted(_HOLDERS))
def test_a_killed_holder_frees_its_lock_at_once(tmp_path, kind):
    (tmp_path / "lake").mkdir()
    proc = _child(kind, tmp_path)
    proc.kill()
    proc.wait(timeout=10)
    started = time.monotonic()
    with _TAKERS[kind](tmp_path):
        pass
    assert time.monotonic() - started < 2


def test_operation_holder_blocks_maintenance_until_killed(tmp_path):
    """Sanity check that the child really held something the taker needs."""
    (tmp_path / "lake").mkdir()
    proc = _child("operation", tmp_path)
    try:
        with pytest.raises(LockUnavailable):
            with lake_maintenance(tmp_path / "lake", timeout=0):
                pass
    finally:
        proc.kill()
        proc.wait(timeout=10)
    with lake_operation(tmp_path / "lake"):
        pass
