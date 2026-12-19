"""The schedule-group locks older versions hold, read by this one while they last."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from cnequity.config import Config
from cnequity.orchestrator.scheduler_lock import lock_directory, scheduler_lock_holder


def test_lock_directory_follows_the_data_root_unless_overridden(tmp_path, monkeypatch):
    config = Config(data_root=tmp_path / "lake")
    monkeypatch.delenv("CNE_SCHEDULER_LOCK_DIR", raising=False)
    monkeypatch.delenv("CNE_LOCK_DIR", raising=False)
    assert lock_directory(config) == (tmp_path / "lake" / "locks").resolve()
    monkeypatch.setenv("CNE_SCHEDULER_LOCK_DIR", str(tmp_path / "custom"))
    assert lock_directory(config) == (tmp_path / "custom").resolve()


def _hold_in_child(root: Path, name: str) -> subprocess.Popen:
    """An older version's job holding its schedule lock."""
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time\n"
            "from pathlib import Path\n"
            "from equitylake_core.lock import LockLevel, exclusive_lock\n"
            "root = Path(sys.argv[1]); root.mkdir(parents=True, exist_ok=True)\n"
            "with exclusive_lock(root / f'{sys.argv[2]}.scheduler.lock', blocking=False,\n"
            "                    record_holder=True, level=LockLevel.JOB):\n"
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


def test_an_older_holder_is_seen_until_the_kernel_releases_it(tmp_path):
    root = tmp_path / "locks"
    child = _hold_in_child(root, "events")
    holder = scheduler_lock_holder(root, "events")
    assert holder and f"pid {child.pid}" in holder
    child.kill()  # no chance to clean up: the kernel releases the lock
    child.wait(timeout=5)
    assert scheduler_lock_holder(root, "events") is None


def test_a_left_over_directory_lock_from_another_host_blocks_nothing(tmp_path):
    """#78: a dead owner whose host identity no longer matched held it forever."""
    legacy = tmp_path / "daily.lock"
    legacy.mkdir()
    (legacy / "pid").write_text(
        json.dumps({"pid": 999999, "host": "box:0242ac110002", "start": "x", "token": "t"})
    )
    assert scheduler_lock_holder(tmp_path, "daily") is None


def test_the_panel_names_an_older_job_holding_the_lock(tmp_path, monkeypatch):
    from cnequity.ops.preflight import scheduler_blockers

    monkeypatch.setenv("CNE_SCHEDULER_LOCK_DIR", str(tmp_path / "locks"))
    config = Config(data_root=tmp_path / "lake")
    assert scheduler_blockers(config, "ingest-daily") == []
    child = _hold_in_child(tmp_path / "locks", "daily")
    try:
        (message,) = scheduler_blockers(config, "ingest-daily")
        assert f"pid {child.pid}" in message and "older version" in message
        assert scheduler_blockers(config, "ingest-events") == []
    finally:
        child.kill()
        child.wait(timeout=5)
    assert scheduler_blockers(config, "ingest-daily") == []
