"""`held_locks` asks the kernel, so a killed holder disappears at once."""

from __future__ import annotations

import subprocess
import sys

from equitylake_core.lock import LockLevel, exclusive_lock
from equitylake_core.lock_view import held_locks

_HOLD = """
import sys, time
from equitylake_core.lock import LockLevel, exclusive_lock
with exclusive_lock(sys.argv[1], record_holder=True, level=LockLevel.DATA):
    print("held", flush=True)
    time.sleep(60)
"""


def test_a_held_lock_is_listed_with_its_holder_until_the_holder_dies(tmp_path):
    held = tmp_path / "locks" / "job.lock"
    held.parent.mkdir()
    (tmp_path / "locks" / "free.lock").touch()
    proc = subprocess.Popen(
        [sys.executable, "-c", _HOLD, str(held)], stdout=subprocess.PIPE, text=True
    )
    try:
        assert proc.stdout.readline().strip() == "held"
        [lock] = held_locks([tmp_path])
        assert lock.path == held
        assert f"pid {proc.pid}" in (lock.holder or "")
        if lock.processes:
            assert any(f"pid {proc.pid}" in who for who in lock.processes)
    finally:
        proc.kill()
        proc.wait(timeout=10)
    assert held_locks([tmp_path]) == []


def test_shallow_places_skip_lock_files_below_them(tmp_path):
    (tmp_path / "deep").mkdir()
    with (
        exclusive_lock(tmp_path / "top.lock", level=LockLevel.DATA),
        exclusive_lock(tmp_path / "deep" / "x.lock", blocking=False, level=LockLevel.DATA),
    ):
        # Held by this process: flock conflicts per open file, so the probe sees it.
        assert [lock.path.name for lock in held_locks([], shallow=[tmp_path])] == ["top.lock"]


def test_probing_creates_no_files(tmp_path):
    assert held_locks([tmp_path / "missing"]) == []
    assert not (tmp_path / "missing").exists()
