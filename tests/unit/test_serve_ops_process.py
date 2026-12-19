"""Console jobs through the lake's executor: what may run together, and how jobs end."""

from __future__ import annotations

import os
import signal
import sys
import time
from pathlib import Path

import pytest

from cnequity.ops import executor as cn_executor
from cnequity.ops.records import (
    atomic_write,
    jobs_for,
    legacy_jobs_dir,
    lock_dir,
    public_record,
)
from equitylake_core.app.jobs import JobState, executor_alive
from equitylake_core.lock import read_holder

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("a", "b", "apart"),
    [
        ("read", "read", False),
        ("read", "init", False),
        ("report", "lake-write", False),
        ("ingest-daily", "ingest-events", False),
        ("ingest-daily", "ingest-daily", True),
        ("ingest-events", "ingest-events", True),
        ("ingest-daily", "lake-write", True),
        ("ingest-events", "init", True),
        ("lake-write", "lake-write", True),
        ("init", "init", True),
        ("mystery", "ingest-daily", True),
        ("mystery", "read", False),
    ],
)
def test_lock_classes_decide_what_runs_together(a, b, apart):
    assert cn_executor.conflicts_between(a, b) is apart
    assert cn_executor.conflicts_between(b, a) is apart


def test_a_write_waits_while_maintenance_holds_the_lake(config):
    from cnequity.meta_layout import lake_dir
    from equitylake_core.lock import lake_maintenance

    table = jobs_for(config)
    market = cn_executor.CNMarket(config, jobs_path=table.path)
    write = table.submit("command", {"op": "daily.full"}, exclusion="ingest-daily")
    read = table.submit("command", {"op": "check.status"}, exclusion="read")
    assert not market.blocked(write)
    with lake_maintenance(lake_dir(config.meta_root)):
        assert market.blocked(write)
        assert not market.blocked(read)
    assert not market.blocked(write)


def test_the_worker_runs_with_the_jobs_language_and_launch_id(config):
    table = jobs_for(config)
    market = cn_executor.CNMarket(config, jobs_path=table.path)
    job = table.submit(
        "command",
        {"op": "check.status", "language": "zh_CN", "cwd": str(config.data_root)},
        exclusion="read",
    )
    launch = market.worker(job)
    assert launch.argv[1:3] == ["-m", "cnequity.ops.job"]
    assert launch.argv[-1] == job.job_id
    assert launch.env is not None
    assert launch.env["CNE_LAUNCH_ID"] == job.job_id
    assert launch.env["CNE_LANG"] == "zh_CN"
    assert launch.cwd == str(config.data_root)


def _stub_env(monkeypatch, tmp_path, mode: str) -> Path:
    monkeypatch.setenv("CNE_OPS_HANDLER", "ops_handler:main")
    mode_file = tmp_path / "stub-mode"
    mode_file.write_text(mode, encoding="utf-8")
    monkeypatch.setenv("CNE_OPS_STUB_MODE_FILE", str(mode_file))
    current = os.environ.get("PYTHONPATH", "")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(ROOT), current]))
    return mode_file


def _submit(config, op: str, lock_class: str, argv: list[str] | None = None):
    table = jobs_for(config)
    logs = config.data_root / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    job = table.submit(
        "command",
        {
            "op": op,
            "argv": argv or ["status"],
            "config_path": str(config.config_path),
            "lock_class": lock_class,
            "result_kind": "plain",
        },
        exclusion=lock_class,
        launcher=cn_executor.launcher(str(config.config_path), None),
        logs=(str(logs / "out.log"), str(logs / "err.log")),
    )
    cn_executor.start(config, str(config.config_path))
    return table, job


def _until(table, job_id: str, predicate, timeout: float = 30):
    deadline = time.monotonic() + timeout
    job = table.get(job_id)
    while not predicate(job) and time.monotonic() < deadline:
        time.sleep(0.05)
        job = table.get(job_id)
    return job


def test_an_executor_killed_outright_leaves_its_job_lost_then_closed(config, monkeypatch, tmp_path):
    if sys.platform == "win32":
        pytest.skip("SIGKILL is POSIX; the core suite covers the Windows ending")
    _stub_env(monkeypatch, tmp_path, "sleep")
    table, job = _submit(config, "check.status", "read")
    running = _until(table, job.job_id, lambda j: j.worker_pid is not None)
    assert running.state is JobState.RUNNING
    holder = read_holder(lock_dir(config) / "executor.lock")
    assert holder is not None
    os.kill(int(holder["pid"]), signal.SIGKILL)
    # The worker sees its executor's pipe close, stops itself, and the job
    # reads as lost while no executor is there to close it.
    gone = _until(
        table,
        job.job_id,
        lambda j: public_record(config, j)["state"] == "lost",
    )
    assert public_record(config, gone)["state"] == "lost"
    assert not executor_alive(lock_dir(config))
    # The next executor closes it for good.
    cn_executor.start(config, str(config.config_path))
    closed = _until(table, job.job_id, lambda j: j.state is not JobState.RUNNING)
    # It stopped itself in time to say why.
    assert closed.state is JobState.DONE
    shown = public_record(config, closed)
    assert shown["state"] == "interrupted"
    assert "executor went away" in shown["outcome"]["message"]


def test_a_killed_workers_runs_close_with_its_job(config, monkeypatch, tmp_path):
    if sys.platform == "win32":
        pytest.skip("SIGKILL is POSIX")
    from cnequity.orchestrator.manifest import Manifest

    _stub_env(monkeypatch, tmp_path, "run-then-sleep")
    argv = ["status", "--config", str(config.config_path)]
    table, job = _submit(config, "check.status", "read", argv)
    manifest = Manifest(config.manifest_path)

    def launched() -> list[dict]:
        return [
            dict(run)
            for run in manifest.list_runs("backfill")
            if job.job_id in str(run["metadata_json"])
        ]

    deadline = time.monotonic() + 30
    while not launched() and time.monotonic() < deadline:
        time.sleep(0.05)
    [run] = launched()
    assert run["status"] == "running"
    pid = int(table.get(job.job_id).worker_pid)
    os.killpg(pid, signal.SIGKILL)
    closed = _until(table, job.job_id, lambda j: j.state is not JobState.RUNNING)
    assert public_record(config, closed)["state"] == "lost"
    # Closed with the job, not a minute later by the next command's reconcile.
    [run] = launched()
    assert (run["status"], run["execution_status"]) == ("failed", "interrupted")


def test_a_write_waits_for_a_terminal_commands_lock(config, monkeypatch, tmp_path):
    from cnequity.orchestrator.scheduler_lock import lock_directory, scheduler_lock

    _stub_env(monkeypatch, tmp_path, "ok")
    table = jobs_for(config)
    with scheduler_lock(lock_directory(config), "daily"):
        # The executor holds it back while a terminal command has the lock.
        _, job = _submit(config, "daily.full", "ingest-daily", ["run", "daily"])
        time.sleep(1.0)
        assert table.get(job.job_id).state is JobState.QUEUED
        shown = public_record(config, table.get(job.job_id))
        assert shown["state"] == "queued"
    done = _until(table, job.job_id, lambda j: j.state not in {JobState.QUEUED, JobState.RUNNING})
    assert done.state is JobState.DONE, done
    assert public_record(config, done)["state"] == "complete"


def test_old_json_records_move_in_once(config):
    directory = legacy_jobs_dir(config)
    finished = "a" * 32
    left_running = "b" * 32
    cancelled = "c" * 32
    atomic_write(
        directory / f"{finished}.json",
        {
            "job_id": finished,
            "op": "daily.full",
            "title": "日更",
            "state": "partial",
            "created_at": "2026-12-01T09:00:00+00:00",
            "finished_at": "2026-12-01T09:30:00+00:00",
            "outcome": {"kind": "partial", "message": "Partly delivered."},
            "result": {"status": "partial", "run_ids": ["run-1"]},
            "lock_class": "ingest-daily",
            "logs": {"out": "/tmp/out.log", "err": "/tmp/err.log"},
        },
    )
    atomic_write(
        directory / f"{left_running}.json",
        {"job_id": left_running, "op": "check.status", "state": "running", "pid": 1},
    )
    atomic_write(
        directory / f"{cancelled}.json",
        {"job_id": cancelled, "op": "check.status", "state": "running", "pid": 1},
    )
    atomic_write(directory / f"{cancelled}.cancel", {"at": "x", "by": "test"})

    table = jobs_for(config)
    shown = {job.job_id: public_record(config, job) for job in table.list(limit=None)}
    assert shown[finished]["state"] == "partial"
    assert shown[finished]["outcome"]["message"] == "Partly delivered."
    assert shown[finished]["result"]["run_ids"] == ["run-1"]
    assert shown[finished]["logs"]["out"] == "/tmp/out.log"
    assert table.runs_of(finished) == ["run-1"]
    assert shown[left_running]["state"] == "lost"
    assert shown[cancelled]["state"] == "interrupted"
    assert (directory / f"{finished}.json").exists()
    # Once: a record written later by an old process is not picked up again.
    atomic_write(directory / f"{'d' * 32}.json", {"job_id": "d" * 32, "state": "complete"})
    from cnequity.ops import records

    records._imported.clear()
    assert table.get("d" * 32) is None
    jobs_for(config)
    assert table.get("d" * 32) is None
