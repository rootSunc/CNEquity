"""Run locks and run state (`equitylake_core.runs`)."""

from __future__ import annotations

import subprocess
import sys
import textwrap
import threading
from datetime import datetime, timedelta, timezone

import pytest

from equitylake_core import hooks
from equitylake_core.runs import (
    RunLockError,
    held_elsewhere,
    held_here,
    is_run_locked,
    lock_path,
    reentrant_run_lock,
    run_lock,
    run_state,
)

NOW = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)


def _hold_elsewhere(root, run_id):
    """A child process that holds *run_id*'s lock until its stdin closes."""
    code = textwrap.dedent(
        f"""
        import sys
        from pathlib import Path
        from equitylake_core.runs import run_lock
        with run_lock(Path({str(root)!r}), {run_id!r}):
            print("held", flush=True)
            sys.stdin.read()
        """
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert child.stdout.readline().strip() == "held"
    return child


def test_lock_path_and_held_here(tmp_path):
    assert lock_path(tmp_path, "r1") == tmp_path / "locks" / "r1.lock"
    assert not is_run_locked(tmp_path, "r1")
    with run_lock(tmp_path, "r1"):
        assert held_here(tmp_path, "r1")
        assert not held_elsewhere(tmp_path, "r1")
    assert not held_here(tmp_path, "r1")
    assert not is_run_locked(tmp_path, "r1")


def test_state_follows_the_lock_not_the_clock(tmp_path):
    old = NOW - timedelta(days=3)
    child = _hold_elsewhere(tmp_path, "r1")
    try:
        assert is_run_locked(tmp_path, "r1") and held_elsewhere(tmp_path, "r1")
        # Held for days is still running: the lock, not a timeout, decides.
        assert run_state(tmp_path, "r1", last_activity=old, now=NOW) == "running"
    finally:
        child.stdin.close()
        child.wait()
    # The owner is gone; the lock went with it.
    assert run_state(tmp_path, "r1", last_activity=old, now=NOW) == "interrupted"


def test_unlocked_runs_get_a_grace_window(tmp_path):
    recent = NOW - timedelta(seconds=30)
    assert run_state(tmp_path, "r1", last_activity=recent, now=NOW) == "starting"
    assert run_state(tmp_path, "r1", last_activity=recent, now=NOW, grace=10) == "interrupted"
    edge = NOW - timedelta(seconds=60)
    assert run_state(tmp_path, "r1", last_activity=edge, now=NOW) == "interrupted"


def test_busy_lock_names_its_holder_and_takes_the_market_message(tmp_path, monkeypatch):
    child = _hold_elsewhere(tmp_path, "job")
    try:
        with pytest.raises(RunLockError, match="locked by another process") as plain:
            with run_lock(tmp_path, "job"):
                pass
        assert "Held by" in str(plain.value)
        monkeypatch.setattr(hooks, "run_busy", lambda name: f"{name} overran its slot.")
        with pytest.raises(RunLockError, match="job overran its slot"):
            with run_lock(tmp_path, "job"):
                pass
        monkeypatch.setattr(hooks, "status_command", lambda: "`mkt status`")
        with pytest.raises(RunLockError, match="`mkt status` shows"):
            with run_lock(tmp_path, "job", blocking=True, timeout=0.2):
                pass
    finally:
        child.stdin.close()
        child.wait()


def test_reentrant_lock_passes_through_for_its_thread_only(tmp_path):
    with reentrant_run_lock(tmp_path, "r1"):
        with reentrant_run_lock(tmp_path, "r1"):
            assert held_here(tmp_path, "r1")
        errors: list[BaseException] = []

        def other():
            try:
                with reentrant_run_lock(tmp_path, "r1"):
                    pass
            except RunLockError as exc:
                errors.append(exc)

        thread = threading.Thread(target=other)
        thread.start()
        thread.join()
        assert errors and "another thread" in str(errors[0])
    assert not is_run_locked(tmp_path, "r1")
