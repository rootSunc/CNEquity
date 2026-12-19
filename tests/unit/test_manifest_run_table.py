"""Runs live in the core journal's ``runs`` plus CNEquity's ``run_results``."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

from cnequity.orchestrator.manifest import SCHEMA_VERSION, Manifest

OLD = """
CREATE TABLE ingestion_runs (
    run_id TEXT PRIMARY KEY, job_name TEXT NOT NULL, status TEXT NOT NULL,
    started_at TEXT NOT NULL, finished_at TEXT, rows_read INTEGER DEFAULT 0,
    rows_written INTEGER DEFAULT 0, error_message TEXT, metadata_json TEXT DEFAULT '{}',
    execution_status TEXT, coverage_status TEXT NOT NULL DEFAULT 'unknown',
    publication_status TEXT NOT NULL DEFAULT 'none',
    result_schema_version INTEGER NOT NULL DEFAULT 1, reason_code TEXT
);
PRAGMA user_version = 1;
"""


def test_an_older_manifest_moves_its_runs_once_and_drops_the_old_table(tmp_path):
    path = tmp_path / "manifest.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript(OLD)
        conn.execute(
            "INSERT INTO ingestion_runs VALUES ('a', 'daily:core', 'degraded',"
            " '2026-12-01T00:00:00+00:00', '2026-12-01T01:00:00+00:00', 5, 4, 'late',"
            " ?, 'completed', 'partial', 'published', 2, 'source_failure')",
            (json.dumps({"trade_date": "2026-12-01"}),),
        )
        conn.commit()

    manifest = Manifest(path)
    run = dict(manifest.get_run("a"))
    assert run["job_name"] == "daily:core" and run["status"] == "degraded"
    assert (run["rows_read"], run["rows_written"]) == (5, 4)
    assert (run["error_message"], run["reason_code"]) == ("late", "source_failure")
    assert (run["coverage_status"], run["publication_status"]) == ("partial", "published")
    assert manifest.get_run_metadata("a") == {"trade_date": "2026-12-01"}
    with closing(sqlite3.connect(path)) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master")}
        assert "ingestion_runs" not in tables and {"runs", "run_results"} <= tables
        assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION


def test_a_run_records_the_code_that_did_it(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run_id = manifest.start_run("daily:core", {})
    manifest.finish_run(run_id, "success", rows_written=3)
    code = json.loads(dict(manifest.get_run(run_id))["code_json"])
    assert set(code) == {"cnequity", "equitylake-core"}
    assert dict(manifest.get_run(run_id))["rows_written"] == 3


def test_an_orphaned_run_reads_interrupted_on_every_axis(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run_id = manifest.start_run("daily:core", {})
    closed = manifest.reconcile_orphaned_runs(stale_after_seconds=0, locks_root=tmp_path)
    assert closed["runs_closed"] == 1
    run = dict(manifest.get_run(run_id))
    # The run row and its execution status agree (they used to leave "running" behind).
    assert (run["status"], run["execution_status"]) == ("failed", "interrupted")


def test_a_dead_jobs_runs_close_at_once_unless_their_lock_is_held(tmp_path, monkeypatch):
    from equitylake_core.runs import run_lock

    manifest = Manifest(tmp_path / "manifest.db")
    locks = tmp_path / "locks"
    monkeypatch.setenv("CNE_LAUNCH_ID", "job-1")
    dead, held, done = (manifest.start_run("backfill", {}) for _ in range(3))
    manifest.finish_run(done, "success")
    monkeypatch.setenv("CNE_LAUNCH_ID", "job-2")
    other = manifest.start_run("backfill", {})
    monkeypatch.delenv("CNE_LAUNCH_ID")
    with run_lock(locks, held):
        # Just started: the usual reconcile would wait out its grace.
        assert manifest.reconcile_orphaned_runs(locks_root=locks)["runs_closed"] == 0
        closed = manifest.close_launch_runs("job-1", locks_root=locks)
    assert (closed["runs_closed"], closed["skipped_locked"]) == (1, 1)
    status = {
        run_id: dict(manifest.get_run(run_id))["status"] for run_id in (dead, held, done, other)
    }
    assert status == {dead: "failed", held: "running", done: "success", other: "running"}
    assert dict(manifest.get_run(dead))["execution_status"] == "interrupted"
