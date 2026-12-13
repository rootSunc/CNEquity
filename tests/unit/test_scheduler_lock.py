"""The lock scheduled and panel jobs hold on their schedule group."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from cnequity.config import Config
from cnequity.orchestrator.scheduler_lock import (
    SchedulerLockError,
    _proc_state,
    lock_directory,
    pid_alive,
    scheduler_lock,
    scheduler_lock_holder,
)

ROOT = Path(__file__).resolve().parents[2]


def test_an_unreaped_exit_is_not_a_live_process(monkeypatch):
    assert _proc_state("12 (cne job) Z 1 1") == "Z"
    assert _proc_state("12 (name) with) paren) S 1") == "S"
    if sys.platform == "win32":
        return
    monkeypatch.setattr(
        "cnequity.orchestrator.scheduler_lock._zombie",
        lambda pid: True,
    )
    assert pid_alive(os.getpid()) is False


def test_lock_directory_follows_the_data_root_unless_overridden(tmp_path, monkeypatch):
    config = Config(data_root=tmp_path / "lake")
    monkeypatch.delenv("CNE_SCHEDULER_LOCK_DIR", raising=False)
    monkeypatch.delenv("CNE_LOCK_DIR", raising=False)
    assert lock_directory(config) == (tmp_path / "lake" / "locks").resolve()
    monkeypatch.setenv("CNE_SCHEDULER_LOCK_DIR", str(tmp_path / "custom"))
    assert lock_directory(config) == (tmp_path / "custom").resolve()


def _hold_in_child(root: Path, name: str) -> subprocess.Popen:
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time\n"
            "from pathlib import Path\n"
            "from cnequity.orchestrator.scheduler_lock import scheduler_lock\n"
            "with scheduler_lock(Path(sys.argv[1]), sys.argv[2]):\n"
            "    print('held', flush=True)\n"
            "    time.sleep(60)\n",
            str(root),
            name,
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert child.stdout.readline().strip() == "held"
    return child


def test_another_process_blocks_until_it_exits(tmp_path):
    root = tmp_path / "locks"
    child = _hold_in_child(root, "events")
    holder = scheduler_lock_holder(root, "events")
    assert holder and f"pid {child.pid}" in holder
    with pytest.raises(SchedulerLockError) as caught:
        with scheduler_lock(root, "events"):
            pass
    assert caught.value.code == 1
    child.kill()  # no chance to clean up: the kernel releases the lock
    child.wait(timeout=5)
    assert scheduler_lock_holder(root, "events") is None
    with scheduler_lock(root, "events"):
        assert scheduler_lock_holder(root, "events")
    assert scheduler_lock_holder(root, "events") is None


def test_a_left_over_directory_lock_from_another_host_blocks_nothing(tmp_path):
    """#78: a dead owner whose host identity no longer matched held it forever."""
    legacy = tmp_path / "daily.lock"
    legacy.mkdir()
    (legacy / "pid").write_text(
        json.dumps({"pid": 999999, "host": "box:0242ac110002", "start": "x", "token": "t"})
    )
    assert scheduler_lock_holder(tmp_path, "daily") is None
    with scheduler_lock(tmp_path, "daily"):
        pass
    assert not legacy.exists()


def test_an_error_inside_the_job_is_not_reported_as_a_busy_lock(tmp_path):
    with pytest.raises(OSError, match="disk full"):
        with scheduler_lock(tmp_path, "daily"):
            raise OSError("disk full")
    assert scheduler_lock_holder(tmp_path, "daily") is None


def test_the_panel_names_the_job_holding_the_lock(tmp_path, monkeypatch):
    from cnequity.ops.preflight import scheduler_blockers

    monkeypatch.setenv("CNE_SCHEDULER_LOCK_DIR", str(tmp_path / "locks"))
    config = Config(data_root=tmp_path / "lake")
    assert scheduler_blockers(config, "ingest-daily") == []
    child = _hold_in_child(tmp_path / "locks", "daily")
    try:
        (message,) = scheduler_blockers(config, "ingest-daily")
        assert f"pid {child.pid}" in message
        assert scheduler_blockers(config, "ingest-events") == []
    finally:
        child.kill()
        child.wait(timeout=5)
    assert scheduler_blockers(config, "ingest-daily") == []
