"""The run table: every run and each of its steps, written before the work starts.

A SQLite file at a path the market picks (one per lake, its own or a database
the market already keeps, whose ``user_version`` stays the market's), with two tables:
``runs`` (one row per run) and ``run_steps`` (one per step of a run). A run's
row is inserted as ``running`` before anything else happens, so a run that
dies still shows; while it works it holds the core run lock, and readers
tell a live run from a dead one by that lock (:func:`equitylake_core.runs.run_state`),
never by the row alone.

>>> journal = Journal(lake_root / "logs" / "runs.sqlite", lock_root=lake_root)
>>> with journal.run("update", code={"market": "1.0@abc"}) as run:
...     outcomes = execute(steps, run)
...     run.finish(overall(outcomes.values()))
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import uuid
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from equitylake_core.app.steps import Outcome, Status
from equitylake_core.runs import lock_path, run_lock, run_state

__all__ = [
    "Journal",
    "Run",
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    job TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    code_json TEXT NOT NULL DEFAULT '{}',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    error TEXT
);
CREATE INDEX IF NOT EXISTS runs_by_job ON runs(job, started_at);
CREATE TABLE IF NOT EXISTS run_steps (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    step TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    started_at TEXT,
    finished_at TEXT,
    seconds REAL,
    rows INTEGER NOT NULL DEFAULT 0,
    snapshots_json TEXT NOT NULL DEFAULT '[]',
    detail TEXT,
    PRIMARY KEY (run_id, step)
);
CREATE INDEX IF NOT EXISTS steps_by_name ON run_steps(step, status, finished_at);
"""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class Journal:
    def __init__(self, path: Path, *, lock_root: Path):
        self.path = Path(path)
        #: Where run locks live (``<lock_root>/locks/<run>.lock``).
        self.lock_root = Path(lock_root)

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            # By its tables, not PRAGMA user_version: the file may be a market's
            # own database, whose user_version is the market's.
            found = connection.execute(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table'"
                " AND name IN ('runs', 'run_steps')"
            ).fetchone()[0]
            if found < 2:
                connection.executescript(SCHEMA)
            with connection:
                yield connection
        finally:
            connection.close()

    # -- writing --------------------------------------------------------------------

    @contextlib.contextmanager
    def run(
        self,
        job: str,
        *,
        code: Mapping[str, str] | None = None,
        metadata: Mapping[str, Any] | None = None,
        run_id: str | None = None,
    ) -> Iterator[Run]:
        """Open a run, hold its lock while the block runs, and close it on every exit.

        A block that ends without :meth:`Run.finish` closes the run as
        ``failed``; an exception (or Ctrl-C) closes it as ``interrupted`` with
        the exception named, and propagates.
        """
        run = Run(self, run_id or uuid.uuid4().hex[:12], job)
        self.record(run.run_id, job, started_at=_now(), code=code, metadata=metadata)
        try:
            with run_lock(self.lock_root, run.run_id):
                try:
                    yield run
                except BaseException as exc:
                    run.finish(
                        Status.INTERRUPTED,
                        "interrupted",
                        error=f"{type(exc).__name__}: {exc}",
                    )
                    raise
                if not run.finished:
                    run.finish(Status.FAILED, "not_finished")
        finally:
            lock_path(self.lock_root, run.run_id).unlink(missing_ok=True)

    def record(
        self,
        run_id: str,
        job: str,
        *,
        started_at: str,
        status: Status | str = Status.RUNNING,
        reason: str | None = None,
        finished_at: str | None = None,
        code: Mapping[str, str] | None = None,
        metadata: Mapping[str, Any] | None = None,
        error: str | None = None,
    ) -> None:
        """Insert one run row as given (a run start, or one imported from an older log)."""
        with self._connect() as db:
            db.execute(
                "INSERT INTO runs (run_id, job, status, reason, started_at, finished_at,"
                " code_json, metadata_json, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    run_id,
                    job,
                    str(Status(status)),
                    reason,
                    started_at,
                    finished_at,
                    json.dumps(dict(code or {})),
                    json.dumps(dict(metadata or {}), default=str),
                    error,
                ),
            )

    def record_step(
        self,
        run_id: str,
        step: str,
        outcome: Outcome,
        *,
        started_at: str | None = None,
        finished_at: str | None = None,
        seconds: float | None = None,
    ) -> None:
        with self._connect() as db:
            db.execute(
                "INSERT INTO run_steps (run_id, step, status, reason, started_at, finished_at,"
                " seconds, rows, snapshots_json, detail) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT (run_id, step) DO UPDATE SET status = excluded.status,"
                " reason = excluded.reason, finished_at = excluded.finished_at,"
                " seconds = excluded.seconds, rows = excluded.rows,"
                " snapshots_json = excluded.snapshots_json, detail = excluded.detail",
                (
                    run_id,
                    step,
                    str(outcome.status),
                    outcome.reason,
                    started_at,
                    finished_at,
                    seconds,
                    outcome.rows,
                    json.dumps(list(outcome.snapshots)),
                    outcome.detail,
                ),
            )

    def _close(
        self, run_id: str, status: Status, reason: str | None, error: str | None, extra: dict
    ) -> None:
        with self._connect() as db:
            row = db.execute(
                "SELECT metadata_json FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            metadata = {**json.loads(row["metadata_json"] if row else "{}"), **extra}
            db.execute(
                "UPDATE runs SET status = ?, reason = ?, finished_at = ?, error = ?,"
                " metadata_json = ? WHERE run_id = ?",
                (str(status), reason, _now(), error, json.dumps(metadata, default=str), run_id),
            )

    # -- reading --------------------------------------------------------------------

    def _decoded(self, row: sqlite3.Row) -> dict[str, Any]:
        entry = dict(row)
        entry["code"] = json.loads(entry.pop("code_json"))
        entry["metadata"] = json.loads(entry.pop("metadata_json"))
        if entry["status"] == Status.RUNNING:
            state = run_state(
                self.lock_root,
                entry["run_id"],
                last_activity=datetime.fromisoformat(entry["started_at"]),
            )
            if state == "interrupted":
                entry["status"] = str(Status.INTERRUPTED)
                entry["reason"] = entry["reason"] or "no_end_recorded"
        return entry

    def runs(self, last: int = 5, job: str | None = None) -> list[dict[str, Any]]:
        """The latest *last* runs, oldest first; a dead ``running`` row reads ``interrupted``."""
        if not self.path.exists():
            return []
        query = "SELECT * FROM runs"
        arguments: tuple = ()
        if job is not None:
            query += " WHERE job = ?"
            arguments = (job,)
        query += " ORDER BY started_at DESC, rowid DESC LIMIT ?"
        with self._connect() as db:
            rows = db.execute(query, (*arguments, last)).fetchall()
        return [self._decoded(row) for row in reversed(rows)]

    def steps(self, run_id: str) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM run_steps WHERE run_id = ? ORDER BY rowid", (run_id,)
            ).fetchall()
        found = []
        for row in rows:
            entry = dict(row)
            entry["snapshots"] = json.loads(entry.pop("snapshots_json"))
            found.append(entry)
        return found

    def last_success(self, step: str) -> str | None:
        """When *step* last ended success or degraded (ISO time), or None."""
        if not self.path.exists():
            return None
        with self._connect() as db:
            row = db.execute(
                "SELECT MAX(finished_at) FROM run_steps WHERE step = ? AND status IN (?, ?)",
                (step, str(Status.SUCCESS), str(Status.DEGRADED)),
            ).fetchone()
        return row[0] if row else None


class Run:
    """One open run: records its steps (a :class:`~equitylake_core.app.steps.Recorder`)."""

    def __init__(self, journal: Journal, run_id: str, job: str):
        self.journal = journal
        self.run_id = run_id
        self.job = job
        self.finished = False
        self._started: dict[str, str] = {}

    def step_started(self, step: str) -> None:
        self._started[step] = _now()
        self.journal.record_step(
            self.run_id, step, Outcome(Status.RUNNING), started_at=self._started[step]
        )

    def step_finished(self, step: str, outcome: Outcome, seconds: float) -> None:
        self.journal.record_step(
            self.run_id,
            step,
            outcome,
            started_at=self._started.get(step),
            finished_at=_now(),
            seconds=round(seconds, 3),
        )

    def finish(
        self,
        status: Status | str,
        reason: str | None = None,
        *,
        error: str | None = None,
        **metadata: Any,
    ) -> None:
        """Close the run; *metadata* is merged into what it started with."""
        self.journal._close(self.run_id, Status(status), reason, error, metadata)
        self.finished = True
