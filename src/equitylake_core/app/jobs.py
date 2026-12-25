"""The job queue: what was asked of a lake, by whom, and how it ended.

Every piece of work a terminal, a timer or a console asks of a lake is a row
in ``jobs``, inserted ``queued`` by whoever asks (:meth:`Jobs.submit`). The
lake's one executor (:mod:`equitylake_core.app.executor`) is the only writer
of a job's lifecycle after that: it claims a queued job (``running``), starts
a worker for it, and closes it when the worker is gone. The worker reports
what it did (:meth:`Jobs.report`) but does not decide how the job ended.

The tables live in a SQLite file the market picks, usually the database that
already holds its runs; they are found by name, never by ``user_version``,
which stays the market's. The market's database should be in WAL mode, so a
reader never waits for the executor's writes.

A job's ``kind`` and ``payload`` are the market's: the core stores them and
hands them back. ``exclusion`` is the market's word for what the job may not
run beside (see :class:`~equitylake_core.app.executor.Market`).

Whether a ``running`` job is really running is never read off the row alone:
its worker holds the job's lock for as long as it works (:func:`job_alive`).
Between the executor recording the worker's pid and that lock being taken, the
worker is still starting; :func:`worker_present` covers that gap.
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from equitylake_core.files import replace_with_retry
from equitylake_core.lock import is_locked

__all__ = [
    "ACTIVE",
    "executor_alive",
    "EXECUTOR_LOCK",
    "Job",
    "job_alive",
    "job_lock_path",
    "Jobs",
    "JobState",
    "SELF_RUNNER",
    "shown_state",
    "take_job_env",
    "TERMINAL",
    "write_job_env",
]


class JobState(StrEnum):
    #: Waiting for the executor.
    QUEUED = "queued"
    #: Claimed by the executor; its worker is starting or working.
    RUNNING = "running"
    #: The worker reported an outcome and exited.
    DONE = "done"
    #: The worker ended without reporting (killed, crashed, cancelled while
    #: working, or its executor went away).
    INTERRUPTED = "interrupted"
    #: Cancelled before it started.
    CANCELLED = "cancelled"
    #: The executor could not start a worker for it.
    REJECTED = "rejected"


ACTIVE = frozenset({JobState.QUEUED, JobState.RUNNING})
TERMINAL = frozenset(JobState) - ACTIVE

#: The executor's lock, in the lake's lock directory.
EXECUTOR_LOCK = "executor.lock"

#: ``Job.runner`` of a job its submitter runs in its own process.
SELF_RUNNER = "self"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    exclusion TEXT NOT NULL DEFAULT '',
    priority INTEGER NOT NULL DEFAULT 0,
    requested_by TEXT NOT NULL DEFAULT '',
    code_version TEXT NOT NULL DEFAULT '',
    launcher_json TEXT NOT NULL DEFAULT '[]',
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    cancel_requested_at TEXT,
    cancel_requested_by TEXT,
    worker_pid INTEGER,
    exit_code INTEGER,
    outcome_json TEXT,
    log_out TEXT,
    log_err TEXT,
    runner TEXT NOT NULL DEFAULT 'executor'
);
CREATE INDEX IF NOT EXISTS jobs_by_state ON jobs(state, priority, created_at);
CREATE TABLE IF NOT EXISTS job_runs (
    job_id TEXT NOT NULL REFERENCES jobs(job_id),
    run_id TEXT NOT NULL,
    PRIMARY KEY (job_id, run_id)
);
"""


def _now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass(frozen=True)
class Job:
    job_id: str
    kind: str
    payload: Mapping[str, Any]
    exclusion: str
    priority: int
    requested_by: str
    code_version: str
    #: The command that starts an executor of the submitter's code.
    launcher: tuple[str, ...]
    state: JobState
    created_at: str
    started_at: str | None
    finished_at: str | None
    cancel_requested_at: str | None
    cancel_requested_by: str | None
    worker_pid: int | None
    exit_code: int | None
    outcome: Mapping[str, Any] | None
    log_out: str | None
    log_err: str | None
    #: ``executor`` (its worker is the executor's) or ``self`` (the process
    #: that submitted it runs it; see :func:`~equitylake_core.app.executor.run_here`).
    runner: str = "executor"

    @property
    def cancel_requested(self) -> bool:
        return self.cancel_requested_at is not None

    @property
    def runs_itself(self) -> bool:
        """Run by the process that submitted it, never claimed by the executor."""
        return self.runner == SELF_RUNNER


def _job(row: sqlite3.Row) -> Job:
    outcome = row["outcome_json"]
    return Job(
        job_id=row["job_id"],
        kind=row["kind"],
        payload=json.loads(row["payload_json"] or "{}"),
        exclusion=row["exclusion"],
        priority=int(row["priority"]),
        requested_by=row["requested_by"],
        code_version=row["code_version"],
        launcher=tuple(json.loads(row["launcher_json"] or "[]")),
        state=JobState(row["state"]),
        created_at=row["created_at"],
        started_at=row["started_at"],
        finished_at=row["finished_at"],
        cancel_requested_at=row["cancel_requested_at"],
        cancel_requested_by=row["cancel_requested_by"],
        worker_pid=row["worker_pid"],
        exit_code=row["exit_code"],
        outcome=None if outcome is None else json.loads(outcome),
        log_out=row["log_out"],
        log_err=row["log_err"],
        runner=row["runner"],
    )


def _cancel_abandoned(db: sqlite3.Connection, job_id: str) -> None:
    db.execute(
        "UPDATE jobs SET state = ?, finished_at = ?, outcome_json = ?"
        " WHERE job_id = ? AND state = ? AND runner = ?",
        (
            JobState.CANCELLED.value,
            _now(),
            json.dumps({"reason": "submitter_gone"}),
            job_id,
            JobState.QUEUED.value,
            SELF_RUNNER,
        ),
    )


def ensure(db: sqlite3.Connection) -> None:
    """Create the job tables in *db* if they are not there."""
    found = db.execute(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('jobs', 'job_runs')"
    ).fetchone()[0]
    if found < 2:
        db.executescript(SCHEMA)
        return
    columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
    if "runner" not in columns:
        # Tables made before jobs could run themselves.
        with contextlib.suppress(sqlite3.OperationalError):  # another process added it
            db.execute("ALTER TABLE jobs ADD COLUMN runner TEXT NOT NULL DEFAULT 'executor'")
            db.commit()


class Jobs:
    """The job tables in the SQLite file at *path*."""

    def __init__(self, path: Path | str):
        self.path = Path(path)
        self._ensured_id: tuple[int, int] | None = None

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            try:
                st = self.path.stat()
                file_id: tuple[int, int] | None = (st.st_dev, st.st_ino)
            except OSError:
                file_id = None
            if file_id is None or file_id != self._ensured_id:
                ensure(connection)
                try:
                    st = self.path.stat()
                    self._ensured_id = (st.st_dev, st.st_ino)
                except OSError:
                    self._ensured_id = None
            with connection:
                yield connection
        finally:
            connection.close()

    # -- asking --------------------------------------------------------------------

    def submit(
        self,
        kind: str,
        payload: Mapping[str, Any] | None = None,
        *,
        exclusion: str = "",
        priority: int = 0,
        requested_by: str = "",
        code_version: str = "",
        launcher: Sequence[str] = (),
        logs: tuple[str | None, str | None] = (None, None),
        job_id: str | None = None,
        runner: str = "executor",
    ) -> Job:
        """Queue a job and return it. Starting an executor is the caller's next step.

        ``runner="self"`` queues a job the caller will run itself
        (:func:`~equitylake_core.app.executor.run_here`); the executor only
        keeps it in mind when deciding what may start.
        """
        job_id = job_id or secrets.token_hex(16)
        with self._connect() as db:
            db.execute(
                "INSERT INTO jobs (job_id, kind, payload_json, exclusion, priority, requested_by,"
                " code_version, launcher_json, state, created_at, log_out, log_err, runner)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    kind,
                    json.dumps(dict(payload or {}), default=str),
                    exclusion,
                    int(priority),
                    requested_by,
                    code_version,
                    json.dumps([str(part) for part in launcher]),
                    JobState.QUEUED.value,
                    _now(),
                    logs[0],
                    logs[1],
                    runner,
                ),
            )
        found = self.get(job_id)
        assert found is not None
        return found

    def request_cancel(self, job_id: str, *, by: str = "") -> Job | None:
        """Cancel a queued job now; ask a running one to stop. ``None`` for no such job."""
        now = _now()
        with self._connect() as db:
            db.execute(
                "UPDATE jobs SET state = ?, finished_at = ?, cancel_requested_at = ?,"
                " cancel_requested_by = ? WHERE job_id = ? AND state = ?",
                (JobState.CANCELLED.value, now, now, by, job_id, JobState.QUEUED.value),
            )
            db.execute(
                "UPDATE jobs SET cancel_requested_at = ?, cancel_requested_by = ?"
                " WHERE job_id = ? AND state = ? AND cancel_requested_at IS NULL",
                (now, by, job_id, JobState.RUNNING.value),
            )
        return self.get(job_id)

    # -- reading -------------------------------------------------------------------

    def get(self, job_id: str) -> Job | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        return None if row is None else _job(row)

    def list(
        self,
        *,
        limit: int | None = 50,
        states: Iterable[JobState | str] | None = None,
        since: str | None = None,
    ) -> list[Job]:
        """Newest first. *since* is an ISO time: jobs created at or after it."""
        clauses, args = [], []
        if states is not None:
            wanted = [JobState(state).value for state in states]
            clauses.append(f"state IN ({', '.join('?' * len(wanted))})")
            args += wanted
        if since is not None:
            clauses.append("created_at >= ?")
            args.append(since)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        tail = "" if limit is None else f" LIMIT {int(limit)}"
        with self._connect() as db:
            rows = db.execute(
                f"SELECT * FROM jobs{where} ORDER BY created_at DESC, rowid DESC{tail}", args
            ).fetchall()
        return [_job(row) for row in rows]

    def queue(self) -> list[Job]:
        """Queued jobs in the order the executor considers them."""
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM jobs WHERE state = ? ORDER BY priority DESC, created_at, rowid",
                (JobState.QUEUED.value,),
            ).fetchall()
        return [_job(row) for row in rows]

    def runs_of(self, job_id: str) -> list[str]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT run_id FROM job_runs WHERE job_id = ? ORDER BY rowid", (job_id,)
            ).fetchall()
        return [row["run_id"] for row in rows]

    # -- the worker ----------------------------------------------------------------

    def report(self, job_id: str, outcome: Mapping[str, Any]) -> None:
        """The worker's account of what it did. The executor closes the job."""
        with self._connect() as db:
            db.execute(
                "UPDATE jobs SET outcome_json = ? WHERE job_id = ? AND state = ?",
                (json.dumps(dict(outcome), default=str), job_id, JobState.RUNNING.value),
            )

    def link_run(self, job_id: str, run_id: str) -> None:
        with self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO job_runs (job_id, run_id) VALUES (?, ?)", (job_id, run_id)
            )

    # -- the executor --------------------------------------------------------------

    def claim(
        self,
        job_id: str,
        *,
        conflicts: Callable[[Job, Job], bool] | None = None,
        lock_dir: Path | str | None = None,
    ) -> bool:
        """Move a queued job to running; False when someone got there first.

        With *conflicts*, also False while the job conflicts with a running
        job or with one queued ahead of it, checked in the same transaction
        as the claim: the executor and a job that runs itself both claim this
        way, so neither can start beside the other's conflicting job. With
        *lock_dir*, a job ahead that runs itself and whose submitter is gone
        (its lock is free) is cancelled rather than waited for.
        """
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM jobs WHERE job_id = ? AND state = ?",
                (job_id, JobState.QUEUED.value),
            ).fetchone()
            if row is None:
                return False
            if conflicts is not None and self._blockers(db, _job(row), conflicts, lock_dir):
                return False
            db.execute(
                "UPDATE jobs SET state = ?, started_at = ? WHERE job_id = ?",
                (JobState.RUNNING.value, _now(), job_id),
            )
        return True

    def blockers(
        self,
        job_id: str,
        conflicts: Callable[[Job, Job], bool],
        lock_dir: Path | str | None = None,
    ) -> list[Job]:
        """The running and earlier queued jobs *job_id* waits for (see :meth:`claim`)."""
        with self._connect() as db:
            row = db.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if row is None:
                return []
            return self._blockers(db, _job(row), conflicts, lock_dir)

    @staticmethod
    def _blockers(
        db: sqlite3.Connection,
        job: Job,
        conflicts: Callable[[Job, Job], bool],
        lock_dir: Path | str | None,
    ) -> list[Job]:
        rows = db.execute(
            "SELECT * FROM jobs WHERE job_id != ? AND (state = ? OR (state = ? AND"
            " (priority > ? OR (priority = ? AND (created_at < ? OR (created_at = ? AND"
            " rowid < (SELECT rowid FROM jobs WHERE job_id = ?)))))))",
            (
                job.job_id,
                JobState.RUNNING.value,
                JobState.QUEUED.value,
                job.priority,
                job.priority,
                job.created_at,
                job.created_at,
                job.job_id,
            ),
        ).fetchall()
        found: list[Job] = []
        for other in map(_job, rows):
            if not conflicts(job, other):
                continue
            if lock_dir is not None and not worker_present(other, lock_dir):
                if other.runs_itself and other.state is JobState.QUEUED:
                    _cancel_abandoned(db, other.job_id)
                    continue
                if other.state is JobState.RUNNING and (
                    # Held from before its row existed: a free lock is a dead submitter.
                    other.runs_itself
                    # Nobody will start or close it (see shown_state); a live
                    # executor may have claimed it a moment before its worker started.
                    or not executor_alive(lock_dir)
                ):
                    continue
            found.append(other)
        return found

    def cancel_abandoned(self, job_id: str) -> None:
        """Cancel a queued job that runs itself, once its submitter is known gone."""
        with self._connect() as db:
            _cancel_abandoned(db, job_id)

    def started(self, job_id: str, worker_pid: int) -> None:
        with self._connect() as db:
            db.execute("UPDATE jobs SET worker_pid = ? WHERE job_id = ?", (worker_pid, job_id))

    def close(
        self,
        job_id: str,
        state: JobState,
        *,
        exit_code: int | None = None,
        outcome: Mapping[str, Any] | None = None,
    ) -> None:
        """End an active job. A reported outcome is kept unless *outcome* replaces it."""
        if state not in TERMINAL:
            raise ValueError(f"{state} is not an ending")
        with self._connect() as db:
            if outcome is None:
                db.execute(
                    "UPDATE jobs SET state = ?, finished_at = ?, exit_code = ?"
                    " WHERE job_id = ? AND state IN (?, ?)",
                    (state.value, _now(), exit_code, job_id, *sorted(s.value for s in ACTIVE)),
                )
            else:
                db.execute(
                    "UPDATE jobs SET state = ?, finished_at = ?, exit_code = ?, outcome_json = ?"
                    " WHERE job_id = ? AND state IN (?, ?)",
                    (
                        state.value,
                        _now(),
                        exit_code,
                        json.dumps(dict(outcome), default=str),
                        job_id,
                        *sorted(s.value for s in ACTIVE),
                    ),
                )

    # -- moving older records in -----------------------------------------------------

    def import_job(self, job: Job, run_ids: Sequence[str] = ()) -> bool:
        """Insert a finished job kept elsewhere before; False when its id is taken."""
        if job.state in ACTIVE:
            raise ValueError("only finished jobs are imported")
        with self._connect() as db:
            cursor = db.execute(
                "INSERT OR IGNORE INTO jobs (job_id, kind, payload_json, exclusion, priority,"
                " requested_by, code_version, launcher_json, state, created_at, started_at,"
                " finished_at, cancel_requested_at, cancel_requested_by, worker_pid, exit_code,"
                " outcome_json, log_out, log_err, runner)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job.job_id,
                    job.kind,
                    json.dumps(dict(job.payload), default=str),
                    job.exclusion,
                    job.priority,
                    job.requested_by,
                    job.code_version,
                    json.dumps(list(job.launcher)),
                    job.state.value,
                    job.created_at,
                    job.started_at,
                    job.finished_at,
                    job.cancel_requested_at,
                    job.cancel_requested_by,
                    job.worker_pid,
                    job.exit_code,
                    None if job.outcome is None else json.dumps(dict(job.outcome), default=str),
                    job.log_out,
                    job.log_err,
                    job.runner,
                ),
            )
            if cursor.rowcount != 1:
                return False
            db.executemany(
                "INSERT OR IGNORE INTO job_runs (job_id, run_id) VALUES (?, ?)",
                [(job.job_id, run_id) for run_id in run_ids],
            )
        return True


# -- liveness, read by anyone --------------------------------------------------------


def job_lock_path(lock_dir: Path | str, job_id: str) -> Path:
    if not job_id or not all(c.isalnum() or c in "-_" for c in job_id):
        raise ValueError(f"invalid job id {job_id!r}")
    return Path(lock_dir) / "jobs" / f"{job_id}.lock"


def job_started_path(lock_dir: Path | str, job_id: str) -> Path:
    """Written once the worker has taken *job_id*'s lock; kept after the lock is released."""
    return job_lock_path(lock_dir, job_id).with_suffix(".started")


# -- the submitter's environment ------------------------------------------------------

#: An environment file nobody took within this many seconds belongs to a job
#: that will never start (cancelled while queued, or its submit failed).
ENV_FILE_TTL_SECONDS = 600.0


def job_env_path(lock_dir: Path | str, job_id: str) -> Path:
    return job_lock_path(lock_dir, job_id).with_suffix(".env")


def write_job_env(lock_dir: Path | str, job_id: str, env: Mapping[str, str]) -> Path:
    """Leave *env* for *job_id*'s worker, readable by this user only.

    A job's environment carries the submitter's credentials, so it stays out
    of the job table (and so out of the database's backups): the executor
    takes it, once, as it starts the worker (:func:`take_job_env`).
    """
    path = job_env_path(lock_dir, job_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(4)}")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump({str(key): str(value) for key, value in env.items()}, handle)
        replace_with_retry(temporary, path, sync_dir=False)
    except BaseException:
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise
    return path


def take_job_env(lock_dir: Path | str, job_id: str) -> dict[str, str] | None:
    """The environment left for *job_id*, removed as it is read; ``None`` when none was."""
    path = job_env_path(lock_dir, job_id)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return None
    finally:
        with contextlib.suppress(OSError):
            path.unlink()
    try:
        env = json.loads(text)
    except ValueError:
        return None
    return {str(key): str(value) for key, value in env.items()} if isinstance(env, dict) else None


def sweep_job_envs(lock_dir: Path | str, jobs: Jobs) -> int:
    """Remove environment files no queued job will take; how many were removed."""
    folder = Path(lock_dir) / "jobs"
    removed = 0
    now = time.time()
    for path in folder.glob("*.env"):
        try:
            if now - path.stat().st_mtime < ENV_FILE_TTL_SECONDS:
                continue
            job = jobs.get(path.stem)
            if job is not None and job.state is JobState.QUEUED:
                continue
            path.unlink()
            removed += 1
        except (OSError, ValueError):
            continue
    return removed


def executor_alive(lock_dir: Path | str) -> bool:
    """Whether the lake's executor is running: its lock is held."""
    return is_locked(Path(lock_dir) / EXECUTOR_LOCK)


def job_alive(lock_dir: Path | str, job_id: str) -> bool:
    """Whether a worker is working on *job_id*: it holds the job's lock."""
    return is_locked(job_lock_path(lock_dir, job_id))


def worker_present(job: Job, lock_dir: Path | str) -> bool:
    """Whether *job*'s worker is working, or has started and is still alive.

    The executor records the worker pid as soon as the process exists. The
    worker takes the job lock only after its interpreter has started, so a
    ``running`` row can have a live worker and a free lock. Once the worker
    has taken that lock, a free lock means the worker has left, even if the
    process has not been reaped yet. The pid is used only for the startup gap.
    """
    if job_alive(lock_dir, job.job_id):
        return True
    if job.runs_itself or job.worker_pid is None:
        return False
    # The lock file is removed when the session ends, so a free lock alone
    # cannot tell a worker that has not started from one that has already left.
    if job_started_path(lock_dir, job.job_id).exists():
        return False
    return _pid_alive(job.worker_pid)


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        from equitylake_core.windows_process import pid_alive

        return pid_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


def shown_state(job: Job, lock_dir: Path | str) -> JobState:
    """The state to show for *job*.

    A ``running`` row whose worker is gone and whose executor is gone too will
    be closed as interrupted by the next executor; show it that way now. While
    an executor runs, it closes such rows itself within a poll. A worker that
    has been started and has not yet taken its lock still counts as present.
    """
    if job.state is JobState.RUNNING and not worker_present(job, lock_dir):
        if not executor_alive(lock_dir):
            return JobState.INTERRUPTED
    if job.state is JobState.QUEUED and job.runs_itself and not job_alive(lock_dir, job.job_id):
        # Its submitter, the only process that would have run it, is gone.
        return JobState.CANCELLED
    return job.state
