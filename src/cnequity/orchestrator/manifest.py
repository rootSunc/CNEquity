from __future__ import annotations

import json
import os
import sqlite3
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from cnequity.orchestrator.outcomes import (
    LEGACY_STATUSES,
    RESULT_SCHEMA_VERSION,
    STEP_STATUSES,
    ExecutionStatus,
    RunStatus,
    run_status,
    status_word,
    step_outcome,
    summarize_coverage,
    summarize_publication,
)
from cnequity.orchestrator.run_table import RUN_RESULTS, RUN_ROW
from cnequity.orchestrator.verdict import CORE_FAILED, RunState, Verdict, catches_up, run_verdict
from equitylake_core.app import journal
from equitylake_core.runs import UNLOCKED_RUN_GRACE_SECONDS


def code_versions() -> dict[str, str]:
    """The code a run is done by: each package's version and commit."""
    from equitylake_core.app.install import installed

    return {name: installed(name) for name in ("cnequity", "equitylake-core")}


def _move_ingestion_runs(conn: sqlite3.Connection) -> None:
    """Move rows of the pre-0.29 ``ingestion_runs`` table into ``runs`` + ``run_results``.

    Runs a newer release already recorded keep their row. The old table goes
    in the same transaction, so a reader sees either it or the moved rows; a
    second process opening the manifest meanwhile waits, then finds nothing to move.
    """
    if conn.in_transaction:
        conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'ingestion_runs'"
    ).fetchone():
        conn.commit()
        return
    columns = {row[1] for row in conn.execute("PRAGMA table_info(ingestion_runs)")}

    def column(name: str, default: str) -> str:
        return name if name in columns else default

    conn.execute(
        "INSERT OR IGNORE INTO runs (run_id, job, status, reason, started_at, finished_at,"
        " code_json, metadata_json, error) SELECT run_id, job_name, status, "
        f"{column('reason_code', 'NULL')}, started_at, finished_at, '{{}}', "
        "COALESCE(metadata_json, '{}'), error_message FROM ingestion_runs"
    )
    conn.execute(
        "INSERT OR IGNORE INTO run_results (run_id, rows_read, rows_written, execution_status,"
        " coverage_status, publication_status, result_schema_version) SELECT run_id,"
        " COALESCE(rows_read, 0), COALESCE(rows_written, 0), "
        f"{column('execution_status', 'NULL')}, "
        f"COALESCE({column('coverage_status', 'NULL')}, 'unknown'), "
        f"COALESCE({column('publication_status', 'NULL')}, 'none'), "
        f"COALESCE({column('result_schema_version', 'NULL')}, 1) FROM ingestion_runs"
    )
    conn.execute("DROP TABLE ingestion_runs")
    conn.commit()


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _encode_run_metadata(metadata: dict[str, Any]) -> str:
    """Encode metadata without changing the caller's runtime values.

    Dates are ISO 8601 strings on disk; datetime offsets are preserved.
    Other values must already be JSON-compatible, including nested values.
    """

    def encode_date(value: object) -> str:
        if isinstance(value, date):  # datetime is also a date subclass.
            return value.isoformat()
        raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")

    return json.dumps(metadata, default=encode_date)


# ``ingestion_batches`` is the retry ledger.  ``dataset_results`` is the
# smaller, user-facing receipt ledger: one row per logical dataset and stage.
# Keep these values here (rather than sprinkling string literals through the
# engine) so an older manifest can be migrated and callers can validate input
# consistently.
DATASET_RESULT_STAGES = frozenset(
    {"fetch", "stage", "compact", "derive", "audit", "publish_revision"}
)
DATASET_RESULT_STATUSES = frozenset(status.value for status in STEP_STATUSES)
DATASET_RESULT_CRITICALITIES = frozenset({"core", "research", "advisory"})

# A batch that a step has planned but no worker has picked up yet.
#
# Without it, the ledger could only describe work that had already started, so
# a sweep interrupted after two of fifty-two batches left fifty rows that never
# existed — and every gate reads "no unfinished batches" from that absence.
# `compact` published the two, `step_succeeded` called the step done, and the
# partial dataset was declared fresh. Registering the plan before the first
# worker runs is what makes those gates count coverage rather than attendance.
#
# It is deliberately *not* ``running``: a queued batch has no worker, so a
# heartbeat timeout would be measuring a wait rather than a hang.
QUEUED_BATCH_STATUS = "queued"

# Every status a batch can hold while it still owes work. Reconcile and the
# operator-interrupt path close all of them; none may pass a compaction gate.
ACTIVE_BATCH_STATUSES = ("running", "stale", QUEUED_BATCH_STATUS)

# Statuses a retry may pick a batch up from. ``queued`` belongs here because
# such a row carries its full symbol list and window: it is work this run
# planned and can still perform, not a failure needing diagnosis.
RETRYABLE_BATCH_STATUSES = ("failed", "degraded", QUEUED_BATCH_STATUS)


#: Bump whenever ``Manifest._ensure_schema`` changes, so existing databases
#: run it once more; a current database skips it on open. 2: runs moved to the
#: core journal's ``runs`` plus ``run_results``.
SCHEMA_VERSION = 2


def _rewrite_legacy_statuses(conn: sqlite3.Connection) -> None:
    """Rewrite statuses stored before :class:`RunStatus` into it, once per word.

    ``warning`` and ``partial`` become ``degraded``; ``skipped_<why>`` becomes
    ``skipped`` with ``<why>`` as the reason. Idempotent: nothing matches the
    second time.
    """
    for word, (status, reason) in LEGACY_STATUSES.items():
        conn.execute(
            "UPDATE runs SET status = ?, reason = COALESCE(reason, ?) WHERE status = ?",
            (status.value, reason, word),
        )
        conn.execute(
            "UPDATE ingestion_batches SET status = ?, reason_code = COALESCE(reason_code, ?) "
            "WHERE status = ?",
            (status.value, reason, word),
        )
        conn.execute(
            "UPDATE dataset_results SET status = ?, reason_code = COALESCE(reason_code, ?) "
            "WHERE status = ?",
            (status.value, reason, word),
        )


def _sql_tuple(values: tuple[str, ...]) -> str:
    """Render a module-constant status tuple for a SQL ``IN`` clause.

    Only ever called with the frozen tuples above — never with caller input.
    """
    return "(" + ", ".join(f"'{value}'" for value in values) + ")"


@dataclass
class RunRecord:
    run_id: str
    job_name: str
    status: str
    started_at: str
    finished_at: str | None = None
    rows_read: int = 0
    rows_written: int = 0
    error_message: str | None = None
    metadata_json: str = "{}"


@dataclass
class BatchRecord:
    run_id: str
    batch_id: str
    task_id: str
    dataset: str
    status: str
    symbols_json: str = "[]"
    window_start: str | None = None
    window_end: str | None = None
    rows_read: int = 0
    rows_written: int = 0
    retry_count: int = 0
    # ``retry_count`` is orchestrator-owned: a durable retry budget for worker
    # batches and a one-attempt lineage marker for non-worker retry batches.
    # Request retries are adapter-local observations and must not be mixed into
    # it, or a transient HTTP retry could consume a worker retry slot.
    request_retry_count: int = 0
    started_at: str | None = None
    finished_at: str | None = None
    error_message: str | None = None
    blocks_compaction: bool = True


@dataclass
class DatasetResult:
    """One logical dataset/stage receipt in the run manifest.

    This intentionally mirrors the public ``dataset_results`` table rather
    than the more detailed batch ledger.  A row is upserted by
    ``(run_id, dataset, stage)`` as a stage moves from an attempt to its final
    outcome, which keeps status queries deterministic after retries.
    """

    run_id: str
    dataset: str
    stage: str
    status: str
    criticality: str = "core"
    revision_id: str | None = None
    rows_written: int = 0
    error_code: str | None = None
    error_message: str | None = None
    execution_status: str | None = None
    coverage_status: str = "unknown"
    publication_status: str = "none"
    reason_code: str | None = None
    result_schema_version: int = 2
    usable_result: bool = False


class _ClosingConnection(sqlite3.Connection):
    """SQLite context manager that also closes the connection on exit.

    ``sqlite3.Connection.__exit__`` commits or rolls back, but deliberately does
    not close the connection. Manifest methods open short-lived connections, so
    leaving them for garbage collection leaks file descriptors and produces
    ``ResourceWarning`` on Python 3.13 during a full pipeline run.
    """

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


class Manifest:
    def __init__(self, db_path: Path | str, *, config=None):
        self._config = config
        # Worker-pool children pass a str path across process boundaries.
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30, factory=_ClosingConnection)
        conn.row_factory = sqlite3.Row
        # Concurrent writers (worker processes + engine) need WAL and a
        # bounded wait instead of immediate "database is locked" errors.
        # busy_timeout has to be set before journal_mode: switching to WAL
        # takes a lock, and Windows is slower to release one.
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _ensure_schema(self) -> None:
        with self._connect() as conn:
            # Every reader opens a Manifest; the DDL and the legacy status
            # rewrite below are full-table writes that would take the write
            # lock on each open. Once a database is current, skip them.
            if conn.execute("PRAGMA user_version").fetchone()[0] >= SCHEMA_VERSION:
                return
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ingestion_batches (
                    run_id TEXT NOT NULL,
                    batch_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    status TEXT NOT NULL,
                    symbols_json TEXT DEFAULT '[]',
                    window_start TEXT,
                    window_end TEXT,
                    rows_read INTEGER DEFAULT 0,
                    rows_written INTEGER DEFAULT 0,
                    retry_count INTEGER DEFAULT 0,
                    request_retry_count INTEGER DEFAULT 0,
                    started_at TEXT,
                    finished_at TEXT,
                    error_message TEXT,
                    heartbeat_at TEXT,
                    blocks_compaction INTEGER DEFAULT 1,
                    source_routes_json TEXT,
                    PRIMARY KEY (run_id, batch_id)
                );
                CREATE INDEX IF NOT EXISTS idx_batches_run_status
                    ON ingestion_batches(run_id, status);
                CREATE INDEX IF NOT EXISTS idx_batches_dataset
                    ON ingestion_batches(dataset, status);
                CREATE TABLE IF NOT EXISTS dataset_results (
                    run_id TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    status TEXT NOT NULL,
                    criticality TEXT NOT NULL DEFAULT 'core',
                    revision_id TEXT,
                    rows_written INTEGER DEFAULT 0,
                    error_code TEXT,
                    error_message TEXT,
                    PRIMARY KEY (run_id, dataset, stage)
                );
                """
            )
            cols = {row[1] for row in conn.execute("PRAGMA table_info(ingestion_batches)")}
            if "heartbeat_at" not in cols:
                conn.execute("ALTER TABLE ingestion_batches ADD COLUMN heartbeat_at TEXT")
            if "blocks_compaction" not in cols:
                conn.execute(
                    "ALTER TABLE ingestion_batches ADD COLUMN blocks_compaction INTEGER DEFAULT 1"
                )
            if "request_retry_count" not in cols:
                # Additive migration for manifests created before request
                # retry telemetry was separated from the orchestrator retry
                # budget.  Existing rows remain explicitly unknown/zero; no
                # historical request retries are inferred from logs.
                conn.execute(
                    "ALTER TABLE ingestion_batches ADD COLUMN request_retry_count INTEGER DEFAULT 0"
                )
            if "execution_status" not in cols:
                conn.execute("ALTER TABLE ingestion_batches ADD COLUMN execution_status TEXT")
            if "reason_code" not in cols:
                conn.execute("ALTER TABLE ingestion_batches ADD COLUMN reason_code TEXT")
            if "source_routes_json" not in cols:
                conn.execute("ALTER TABLE ingestion_batches ADD COLUMN source_routes_json TEXT")
            journal.ensure(conn)
            conn.execute(RUN_RESULTS)

            # ``dataset_results`` was added after the original two-table
            # manifest.  Keep the migration deliberately additive: operators
            # may have copied a manifest between releases, and SQLite does
            # not support ``ADD COLUMN IF NOT EXISTS`` on all versions we
            # support.  The defaults make old rows readable without inventing
            # a result for a stage that never ran.
            result_cols = {row[1] for row in conn.execute("PRAGMA table_info(dataset_results)")}
            for name, definition in (
                ("run_id", "TEXT"),
                ("dataset", "TEXT"),
                ("stage", "TEXT"),
                ("status", "TEXT"),
                ("criticality", "TEXT NOT NULL DEFAULT 'core'"),
                ("revision_id", "TEXT"),
                ("rows_written", "INTEGER DEFAULT 0"),
                ("error_code", "TEXT"),
                ("error_message", "TEXT"),
                ("execution_status", "TEXT"),
                ("coverage_status", "TEXT NOT NULL DEFAULT 'unknown'"),
                ("publication_status", "TEXT NOT NULL DEFAULT 'none'"),
                ("reason_code", "TEXT"),
                ("result_schema_version", "INTEGER NOT NULL DEFAULT 1"),
                ("usable_result", "INTEGER NOT NULL DEFAULT 0"),
            ):
                if name not in result_cols:
                    conn.execute(f"ALTER TABLE dataset_results ADD COLUMN {name} {definition}")

            # A hand-created pre-release table may not have carried the
            # composite primary key.  The write path below remains safe for
            # that shape, while this index gives normal manifests the same
            # uniqueness guarantee as the declared primary key.
            try:
                conn.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS ux_dataset_results_key "
                    "ON dataset_results(run_id, dataset, stage)"
                )
            except sqlite3.IntegrityError:
                # A hand-created pre-release table may contain duplicate
                # receipts.  Do not make opening an otherwise readable old
                # manifest fail; the UPDATE-first write path remains
                # idempotent and future writes converge all duplicates.
                pass
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_dataset_results_run "
                "ON dataset_results(run_id, status, criticality)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_dataset_results_dataset "
                "ON dataset_results(dataset, stage, status)"
            )
            _move_ingestion_runs(conn)
            _rewrite_legacy_statuses(conn)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    @staticmethod
    def _batch_activity_at(row: sqlite3.Row) -> datetime | None:
        for field in ("heartbeat_at", "started_at"):
            raw = row[field]
            if raw:
                return datetime.fromisoformat(raw)
        return None

    @staticmethod
    def _latest_timestamp(row: sqlite3.Row, fields: tuple[str, ...]) -> datetime | None:
        """The newest of *fields* on one row, ignoring the ones not set."""
        stamps = [datetime.fromisoformat(row[field]) for field in fields if row[field]]
        return max(stamps) if stamps else None

    def start_run(
        self,
        job_name: str,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> str:
        """Open a run. *run_id* lets a caller keep an id it has already minted.

        `cne ths-official backfill` prints its run id for the operator to paste
        into `cne run compact --run-id`, and a readable `ths-backfill-` prefix
        is worth more there than a bare uuid.
        """
        run_id = run_id or str(uuid.uuid4())
        metadata = dict(metadata or {})
        if self._config is not None:
            from cnequity.config.provenance import run_configuration

            metadata["effective_config"] = run_configuration(self._config)
        # A dashboard job sets this in its own process, and in every child that
        # process starts (retry --failed-groups inherits the environment). A
        # run tagged this way is not "the day's scheduled pipeline".
        launch_id = os.environ.get("CNE_LAUNCH_ID")
        if launch_id and "launch" not in metadata:
            source = os.environ.get("CNE_LAUNCH_SOURCE") or "serve"
            metadata["launch"] = {"id": launch_id, "source": source}
        code = code_versions()
        with self._connect() as conn:
            journal.insert_run(
                conn,
                run_id,
                job_name,
                started_at=_utcnow(),
                code=code,
                metadata=_encode_run_metadata(metadata),
            )
            conn.execute(
                "INSERT INTO run_results (run_id, execution_status, result_schema_version)"
                " VALUES (?, 'running', 2)",
                (run_id,),
            )
        return run_id

    def resume_run(self, run_id: str) -> None:
        """Reopen a locked run while keeping its identity and published totals."""
        with self._connect() as conn:
            journal.reopen_run(conn, run_id)
            conn.execute(
                "UPDATE run_results SET execution_status = 'running' WHERE run_id = ?", (run_id,)
            )

    def finish_run(
        self,
        run_id: str,
        status: str,
        rows_read: int = 0,
        rows_written: int = 0,
        error_message: str | None = None,
        *,
        reason_code: str | None = None,
    ) -> None:
        # A caller may finalize a run without first asking for its aggregate.
        # Once logical receipts exist, make the persisted run status obey the
        # same execution/coverage policy as ``aggregate_run_status``. Runs from
        # before this table was introduced retain their original status.
        status, reason_code = run_status(status, reason_code)
        status = status.value
        aggregate = self.aggregate_run_status(run_id)
        if status in {"success", "degraded", "failed"}:
            if aggregate["results"]:
                if aggregate["status"] == "failed" or status == "failed":
                    status = "failed"
                elif aggregate["status"] == "degraded" or (
                    status == "degraded" and not aggregate["caught_up"]
                ):
                    status = "degraded"
                else:
                    status = "success"
        if status in {"degraded", "failed"}:
            # A run that is not plainly done always says why.
            verdict = self.run_verdict(
                run_id, status=status, reason=reason_code, error=error_message
            )
            if verdict.causes:
                first = verdict.causes[0]
                reason_code = reason_code or (
                    "offline" if verdict.state is RunState.OFFLINE else first.reason
                )
                if not error_message or (error_message == CORE_FAILED != first.message):
                    error_message = verdict.summary()
        with self._connect() as conn:
            journal.close_run(
                conn,
                run_id,
                status,
                reason=reason_code,
                error=error_message,
                finished_at=_utcnow(),
            )
            conn.execute(
                """
                UPDATE run_results
                SET rows_read = ?, rows_written = ?, execution_status = ?,
                    coverage_status = ?, publication_status = ?
                WHERE run_id = ?
                """,
                (
                    rows_read,
                    rows_written,
                    "failed" if status == "failed" else aggregate["execution_status"],
                    aggregate["coverage_status"],
                    aggregate["publication_status"],
                    run_id,
                ),
            )

    def queue_batches(
        self,
        run_id: str,
        task_id: str,
        dataset: str,
        batches: list[tuple[str, list[str], str | None, str | None]],
        blocks_compaction: bool = True,
    ) -> int:
        """Register planned batches before any worker starts one.

        The row is the plan, written while the parent still knows it. A batch
        that is interrupted, cancelled or never reached therefore leaves
        evidence behind, which is what lets the compaction gate and the init
        phase gate judge a step on the work it owed rather than on the work
        that happened to start.

        Existing rows are left untouched: a resumed run must not demote a
        batch that already succeeded, nor lose the error a failed one carries.
        """
        if not batches:
            return 0
        now = _utcnow()
        rows = [
            (
                run_id,
                batch_id,
                task_id,
                dataset,
                QUEUED_BATCH_STATUS,
                json.dumps(symbols or []),
                window_start,
                window_end,
                now,
                int(blocks_compaction),
            )
            for batch_id, symbols, window_start, window_end in batches
        ]
        with self._connect() as conn:
            cur = conn.executemany(
                """
                INSERT INTO ingestion_batches (
                    run_id, batch_id, task_id, dataset, status, symbols_json,
                    window_start, window_end, started_at, blocks_compaction,
                    retry_count, request_retry_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0)
                ON CONFLICT(run_id, batch_id) DO NOTHING
                """,
                rows,
            )
            return int(cur.rowcount)

    def start_batch(
        self,
        run_id: str,
        batch_id: str,
        task_id: str,
        dataset: str,
        symbols: list[str] | None = None,
        window_start: str | None = None,
        window_end: str | None = None,
        blocks_compaction: bool = True,
    ) -> None:
        now = _utcnow()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_batches (
                    run_id, batch_id, task_id, dataset, status, symbols_json,
                    window_start, window_end, started_at, heartbeat_at, retry_count,
                    request_retry_count, blocks_compaction, execution_status
                ) VALUES (?, ?, ?, ?, 'running', ?, ?, ?, ?, ?, 0, 0, ?, 'running')
                ON CONFLICT(run_id, batch_id) DO UPDATE SET
                    task_id = excluded.task_id,
                    dataset = excluded.dataset,
                    status = 'running',
                    execution_status = 'running',
                    symbols_json = excluded.symbols_json,
                    window_start = excluded.window_start,
                    window_end = excluded.window_end,
                    rows_read = 0,
                    rows_written = 0,
                    started_at = excluded.started_at,
                    finished_at = NULL,
                    error_message = NULL,
                    reason_code = NULL,
                    heartbeat_at = excluded.heartbeat_at,
                    blocks_compaction = excluded.blocks_compaction
                WHERE ingestion_batches.status <> 'success'
                """,
                (
                    run_id,
                    batch_id,
                    task_id,
                    dataset,
                    json.dumps(symbols or []),
                    window_start,
                    window_end,
                    now,
                    now,
                    int(blocks_compaction),
                ),
            )

    def touch_batch_heartbeat(self, run_id: str, batch_id: str) -> None:
        """Refresh liveness timestamp for a running batch."""
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE ingestion_batches
                SET heartbeat_at = ?
                WHERE run_id = ? AND batch_id = ? AND status = 'running'
                """,
                (_utcnow(), run_id, batch_id),
            )

    def set_batch_dataset(self, run_id: str, batch_id: str, dataset: str) -> None:
        """Set the physical dataset a step's staging batch will compact into."""
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE ingestion_batches
                SET dataset = ?
                WHERE run_id = ? AND batch_id = ?
                """,
                (dataset, run_id, batch_id),
            )

    def set_batch_symbols(self, run_id: str, batch_id: str, symbols: list[str]) -> None:
        """Persist the retry scope discovered by a non-worker step."""
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE ingestion_batches
                SET symbols_json = ?
                WHERE run_id = ? AND batch_id = ?
                """,
                (json.dumps(symbols), run_id, batch_id),
            )

    def finish_batch(
        self,
        run_id: str,
        batch_id: str,
        status: str,
        rows_read: int = 0,
        rows_written: int = 0,
        error_message: str | None = None,
        retry_count: int | None = None,
        request_retry_count: int | None = None,
        execution_status: str | None = None,
        reason_code: str | None = None,
        source_routes: dict[str, list[str]] | None = None,
    ) -> None:
        if request_retry_count is not None:
            try:
                request_retry_count = int(request_retry_count)
            except (TypeError, ValueError) as exc:
                raise ValueError("request_retry_count must be an integer") from exc
            if request_retry_count < 0:
                raise ValueError("request_retry_count must be non-negative")
        status = status_word(status)
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE ingestion_batches
                SET status = ?, finished_at = ?, rows_read = ?, rows_written = ?,
                    error_message = ?, retry_count = COALESCE(?, retry_count),
                    request_retry_count = CASE
                        WHEN ? IS NULL THEN request_retry_count
                        ELSE MAX(COALESCE(request_retry_count, 0), ?)
                    END,
                    execution_status = ?,
                    reason_code = ?,
                    source_routes_json = ?,
                    blocks_compaction = CASE
                        WHEN ? IN ('degraded', 'failed', 'stale') THEN 1
                        ELSE blocks_compaction
                    END
                WHERE run_id = ? AND batch_id = ? AND status = 'running'
                """,
                (
                    status,
                    _utcnow(),
                    rows_read,
                    rows_written,
                    error_message,
                    retry_count,
                    request_retry_count,
                    request_retry_count,
                    execution_status or step_outcome(status).execution_status,
                    reason_code,
                    json.dumps(source_routes, sort_keys=True) if source_routes else None,
                    status,
                    run_id,
                    batch_id,
                ),
            )

    def interrupt_run(self, run_id: str, *, error_message: str) -> int:
        """Close an interrupted run and make every active batch retryable now.

        This is deliberately independent of heartbeat age.  A caught operator
        interrupt is direct evidence that the owner stopped; leaving those
        rows ``running`` would make the next invocation wait for the normal
        stale timeout even though no worker can finish them.

        Queued batches are closed for the same reason: the process that would
        have run them is the one exiting.
        """
        now = _utcnow()
        with self._connect() as conn:
            batches = conn.execute(
                f"""
                UPDATE ingestion_batches
                SET status = 'failed', execution_status = 'interrupted', finished_at = ?, error_message = ?,
                    blocks_compaction = 1
                WHERE run_id = ? AND status IN {_sql_tuple(ACTIVE_BATCH_STATUSES)}
                """,
                (now, error_message, run_id),
            )
            if journal.close_run(
                conn, run_id, "failed", error=error_message, only_running=True, finished_at=now
            ):
                conn.execute(
                    "UPDATE run_results SET execution_status = 'interrupted' WHERE run_id = ?",
                    (run_id,),
                )
            return int(batches.rowcount)

    def record_batch_telemetry(
        self,
        run_id: str,
        batch_id: str,
        metrics: Mapping[str, Any] | None = None,
        *,
        request_retry_count: int | None = None,
    ) -> bool:
        """Persist adapter-observed retry telemetry for one batch.

        ``retry_count`` remains the orchestrator-owned requeue counter/budget.
        Adapters report request-level retries through
        ``request_retry_count`` (or the legacy ``retries`` metric when the
        explicit key is absent).  The value is monotonic so a late telemetry
        callback cannot erase an observation made by the worker that finished
        the batch.  This method intentionally does not derive a value from
        logs, response counts, or elapsed time.

        Returns ``True`` when the batch exists and was updated.
        """
        if request_retry_count is None and metrics is not None:
            if "request_retries" in metrics:
                request_retry_count = metrics.get("request_retries")
            elif "orchestrator_retries" not in metrics:
                # Existing adapters use ``retries`` for their own request
                # attempts. Keep that contract while callers migrate to the
                # unambiguous ``request_retries`` spelling.
                request_retry_count = metrics.get("retries")
        if request_retry_count is None:
            return False
        try:
            request_retry_count = int(request_retry_count)
        except (TypeError, ValueError) as exc:
            raise ValueError("request_retry_count must be an integer") from exc
        if request_retry_count < 0:
            raise ValueError("request_retry_count must be non-negative")
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE ingestion_batches
                SET request_retry_count = MAX(COALESCE(request_retry_count, 0), ?)
                WHERE run_id = ? AND batch_id = ?
                """,
                (request_retry_count, run_id, batch_id),
            )
            return bool(cur.rowcount)

    # Clear aliases for callers that describe this as an adapter report.
    record_adapter_telemetry = record_batch_telemetry

    def get_retry_telemetry(self, run_id: str) -> dict[str, int]:
        """Aggregate observed and orchestrator retries for one run.

        The two components are kept separate so operators can distinguish a
        batch being requeued from an adapter retrying a request.  ``retries``
        is their explicit sum, never an estimate.
        """
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(SUM(retry_count), 0) AS orchestrator_retries,
                       COALESCE(SUM(request_retry_count), 0) AS request_retries
                FROM ingestion_batches WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
        orchestrator = int(row["orchestrator_retries"] if row is not None else 0)
        request = int(row["request_retries"] if row is not None else 0)
        return {
            "orchestrator_retries": orchestrator,
            "request_retries": request,
            "retries": orchestrator + request,
        }

    # ``retry_telemetry`` is a concise compatibility spelling used by status
    # consumers; both names return the same explicit aggregation.
    retry_telemetry = get_retry_telemetry

    def resolve_failed_batch(
        self,
        run_id: str,
        batch_id: str,
        *,
        error_message: str,
    ) -> None:
        """Close a failed attempt after a step-level recovery succeeds.

        Worker batches are recorded as failed before the step-level secondary
        source gets a chance to repair their symbols. Keeping that terminal
        status would block compaction even when the step verified recovery.
        The failed attempt remains in the audit ledger, but its current
        completion state becomes success.
        """
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'success', finished_at = ?, error_message = ?
                WHERE run_id = ? AND batch_id = ? AND status = 'failed'
                """,
                (_utcnow(), error_message, run_id, batch_id),
            )

    def supersede_batches(
        self,
        run_id: str,
        batch_ids: list[str],
        *,
        superseded_by: str,
        replacement_pending: bool = False,
    ) -> int:
        """Resolve prior retryable attempts after one verified successful retry.

        Rows remain in the ledger for audit. Only their current-completion
        status changes, so repeated failures do not need to be deleted or
        replayed one by one.
        """
        ids = sorted(set(batch_ids))
        if not ids:
            return 0
        placeholders = ",".join("?" for _ in ids)
        message = (
            f"superseded by pending retry scope {superseded_by}"
            if replacement_pending
            else f"superseded by successful retry batch {superseded_by}"
        )
        with self._connect() as conn:
            cur = conn.execute(
                f"""
                UPDATE ingestion_batches
                SET status = 'superseded', error_message = ?
                WHERE run_id = ? AND batch_id IN ({placeholders})
                  AND status IN ('failed', 'degraded', 'stale')
                """,
                (message, run_id, *ids),
            )
            return cur.rowcount

    def increment_batch_retry_counts(self, run_id: str, batch_ids: list[str]) -> int:
        """Persist one orchestrator retry attempt for each selected batch."""
        ids = sorted(set(batch_ids))
        if not ids:
            return 0
        placeholders = ",".join("?" for _ in ids)
        with self._connect() as conn:
            cur = conn.execute(
                f"""
                UPDATE ingestion_batches
                SET retry_count = retry_count + 1
                WHERE run_id = ? AND batch_id IN ({placeholders})
                  AND status IN ('failed', 'degraded')
                """,
                (run_id, *ids),
            )
            return cur.rowcount

    def get_retryable_batches(
        self, run_id: str, *, max_retries: int | None = None
    ) -> list[sqlite3.Row]:
        with self._connect() as conn:
            retry_clause = "" if max_retries is None else " AND retry_count < ?"
            params: tuple[object, ...] = (run_id,)
            if max_retries is not None:
                params += (max_retries,)
            cur = conn.execute(
                f"""
                SELECT * FROM ingestion_batches
                WHERE run_id = ? AND status IN {_sql_tuple(RETRYABLE_BATCH_STATUSES)}
                {retry_clause}
                ORDER BY started_at, batch_id
                """,
                params,
            )
            return cur.fetchall()

    def get_failed_batches(self, run_id: str) -> list[sqlite3.Row]:
        """Backward-compatible alias for every immediately retryable batch."""
        return self.get_retryable_batches(run_id)

    def incomplete_batch_counts_by_dataset(self, run_id: str) -> dict[str, int]:
        """Count batches not resolved by success or a successful retry."""
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT dataset, COUNT(*) AS cnt
                FROM ingestion_batches
                WHERE run_id = ? AND status NOT IN ('success', 'superseded')
                  AND blocks_compaction = 1
                GROUP BY dataset
                """,
                (run_id,),
            )
            return {row["dataset"]: row["cnt"] for row in cur.fetchall()}

    def successful_batches_for_task(self, task_id: str) -> list[sqlite3.Row]:
        """Successful batches of *task_id* across every run, oldest first."""
        with self._connect() as conn:
            return conn.execute(
                "SELECT run_id, batch_id, symbols_json FROM ingestion_batches "
                "WHERE task_id = ? AND status = 'success' ORDER BY started_at",
                (task_id,),
            ).fetchall()

    def incomplete_batch_count(self, run_id: str) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM ingestion_batches
                WHERE run_id = ? AND status NOT IN ('success', 'superseded')
                """,
                (run_id,),
            )
            return int(cur.fetchone()["cnt"])

    def incomplete_batch_counts_by_status(self, run_id: str) -> dict[str, int]:
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT status, COUNT(*) AS cnt
                FROM ingestion_batches
                WHERE run_id = ? AND status NOT IN ('success', 'superseded')
                GROUP BY status
                """,
                (run_id,),
            )
            return {row["status"]: row["cnt"] for row in cur.fetchall()}

    def promote_running_to_stale(self, run_id: str, *, stale_after_seconds: float) -> int:
        """Mark running batches with expired heartbeats as stale."""
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_after_seconds)
        stale_ids: list[str] = []
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT batch_id, started_at, heartbeat_at
                FROM ingestion_batches
                WHERE run_id = ? AND status = 'running'
                """,
                (run_id,),
            )
            for row in cur:
                activity = self._batch_activity_at(row)
                if activity is None or activity <= cutoff:
                    stale_ids.append(row["batch_id"])
            for batch_id in stale_ids:
                conn.execute(
                    """
                    UPDATE ingestion_batches
                    SET status = 'stale', error_message = ?
                    WHERE run_id = ? AND batch_id = ?
                    """,
                    (
                        "batch heartbeat timed out (worker likely stuck or crashed)",
                        run_id,
                        batch_id,
                    ),
                )
        return len(stale_ids)

    def promote_stale_to_failed(self, run_id: str) -> int:
        """Promote stale batches to failed so retry can pick them up."""
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT batch_id FROM ingestion_batches
                WHERE run_id = ? AND status = 'stale'
                """,
                (run_id,),
            )
            stale_ids = [row["batch_id"] for row in cur]
            for batch_id in stale_ids:
                conn.execute(
                    """
                    UPDATE ingestion_batches
                    SET status = 'failed', finished_at = ?, error_message = ?
                    WHERE run_id = ? AND batch_id = ?
                    """,
                    (
                        _utcnow(),
                        "batch promoted from stale after heartbeat timeout",
                        run_id,
                        batch_id,
                    ),
                )
        return len(stale_ids)

    def advance_batch_timeouts(self, run_id: str, *, stale_after_seconds: float) -> dict[str, int]:
        """Apply running→stale→failed lifecycle for timed-out batches."""
        running_to_stale = self.promote_running_to_stale(
            run_id, stale_after_seconds=stale_after_seconds
        )
        stale_to_failed = self.promote_stale_to_failed(run_id)
        return {
            "running_to_stale": running_to_stale,
            "stale_to_failed": stale_to_failed,
        }

    @classmethod
    def _run_activity_at(cls, conn: sqlite3.Connection, run_id: str, started_at: str) -> datetime:
        """Latest evidence the run's owner was alive: any batch timestamp.

        Every batch counts, not just the unfinished ones. A phase that ends
        cleanly leaves nothing ``running``, so a query restricted to those
        reported the run's own start time as its last sign of life — and a
        phase that took longer than the grace window then looked like a corpse
        the moment it succeeded. `cne init` reconciled itself between phases
        for exactly that reason: 201 seconds of `instruments`, then a 60-second
        deadline measured from a timestamp 201 seconds old.

        Finishing a batch is as much proof of a live owner as starting one.
        """
        activity = datetime.fromisoformat(started_at)
        cur = conn.execute(
            """
            SELECT heartbeat_at, started_at, finished_at FROM ingestion_batches
            WHERE run_id = ?
            """,
            (run_id,),
        )
        for row in cur:
            batch_activity = cls._latest_timestamp(
                row, ("heartbeat_at", "started_at", "finished_at")
            )
            if batch_activity is not None and batch_activity > activity:
                activity = batch_activity
        return activity

    @classmethod
    def orphaned_running_runs(
        cls,
        conn: sqlite3.Connection,
        *,
        stale_after_seconds: float,
        locks_root: Path,
        unlocked_grace_seconds: float = UNLOCKED_RUN_GRACE_SECONDS,
    ) -> tuple[list[str], int]:
        """``(orphaned run ids, runs skipped because their lock is held)``.

        The one rule every reader applies to a ``running`` row: reconcile
        closes these, `cne status` counts them, and `cne serve` shows them as
        interrupted. Takes a connection so a read-only caller can pass its own.
        """
        from equitylake_core.runs import run_state

        # Unlocked, a run gets the shorter of the two windows: a caller that
        # configured a shorter stale window meant it.
        grace = min(stale_after_seconds, max(0.0, unlocked_grace_seconds))
        orphans: list[str] = []
        skipped_locked = 0
        rows = list(conn.execute("SELECT run_id, started_at FROM runs WHERE status = 'running'"))
        for row in rows:
            run_id = row["run_id"]
            activity = cls._run_activity_at(conn, run_id, row["started_at"])
            state = run_state(locks_root, run_id, last_activity=activity, grace=grace)
            if state == "running":
                skipped_locked += 1
            elif state == "interrupted":
                orphans.append(run_id)
        return orphans, skipped_locked

    def reconcile_orphaned_runs(
        self,
        *,
        locks_root: Path,
        stale_after_seconds: float = 300,
        error_message: str = "reconciled: worker exited without finish_run",
        unlocked_grace_seconds: float = UNLOCKED_RUN_GRACE_SECONDS,
    ) -> dict[str, int]:
        """Close runs/batches whose owner is gone.

        A live run holds ``meta/locks/{run_id}.lock`` (under *locks_root*),
        which the kernel releases the moment its process dies. An unlocked run
        only has to outlive a short grace window — enough to cover the gap
        between `start_run` and the lock; ``stale_after_seconds`` caps it.

        Activity is ``max(run.started_at, max batch heartbeat/started)`` so a
        long-lived job that still heartbeats is not mistaken for a crash.
        Updates are idempotent (``WHERE status=…``).
        """
        with self._connect() as conn:
            orphan_run_ids, skipped_locked = self.orphaned_running_runs(
                conn,
                stale_after_seconds=stale_after_seconds,
                locks_root=locks_root,
                unlocked_grace_seconds=unlocked_grace_seconds,
            )
            runs_closed, batches_closed = self._close_orphans(conn, orphan_run_ids, error_message)
        return {
            "runs_closed": runs_closed,
            "batches_closed": batches_closed,
            "skipped_locked": skipped_locked,
        }

    def launch_started_a_run(self, launch_id: str) -> bool:
        """Whether the job *launch_id* got as far as recording a run."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM runs WHERE json_extract(metadata_json, '$.launch.id') = ? LIMIT 1",
                (launch_id,),
            ).fetchone()
        return row is not None

    def close_launch_runs(
        self,
        launch_id: str,
        *,
        locks_root: Path,
        error_message: str = "interrupted: its job worker exited",
    ) -> dict[str, int]:
        """Close the ``running`` runs a job launched, once its worker is known dead.

        The executor calls this as it closes the job, so no grace applies: the
        worker's job lock is already free. A run whose own lock is still held
        (a child the worker left behind) is skipped and left to the usual
        reconcile.
        """
        from equitylake_core.runs import is_run_locked

        with self._connect() as conn:
            rows = conn.execute(
                "SELECT run_id FROM runs WHERE status = 'running' "
                "AND json_extract(metadata_json, '$.launch.id') = ?",
                (launch_id,),
            ).fetchall()
            ids = [row["run_id"] for row in rows]
            dead = [run_id for run_id in ids if not is_run_locked(locks_root, run_id)]
            runs_closed, batches_closed = self._close_orphans(conn, dead, error_message)
        return {
            "runs_closed": runs_closed,
            "batches_closed": batches_closed,
            "skipped_locked": len(ids) - len(dead),
        }

    @staticmethod
    def _close_orphans(
        conn: sqlite3.Connection, run_ids: list[str], error_message: str
    ) -> tuple[int, int]:
        """Fail *run_ids* and their active batches; ``(runs closed, batches closed)``."""
        runs_closed = 0
        batches_closed = 0
        now = _utcnow()
        for run_id in run_ids:
            if not journal.close_run(
                conn, run_id, "failed", error=error_message, only_running=True, finished_at=now
            ):
                continue
            conn.execute(
                "UPDATE run_results SET execution_status = 'interrupted' WHERE run_id = ?",
                (run_id,),
            )
            runs_closed += 1
            batch_cur = conn.execute(
                f"""
                SELECT batch_id FROM ingestion_batches
                WHERE run_id = ? AND status IN {_sql_tuple(ACTIVE_BATCH_STATUSES)}
                """,
                (run_id,),
            )
            for batch_row in batch_cur:
                bcur = conn.execute(
                    f"""
                    UPDATE ingestion_batches
                    SET status = 'failed', finished_at = ?, error_message = ?
                    WHERE run_id = ? AND batch_id = ?
                      AND status IN {_sql_tuple(ACTIVE_BATCH_STATUSES)}
                    """,
                    (now, error_message, run_id, batch_row["batch_id"]),
                )
                batches_closed += bcur.rowcount
        return runs_closed, batches_closed

    def count_stale_running_runs(
        self,
        *,
        stale_after_seconds: float,
        locks_root: Path,
        unlocked_grace_seconds: float = UNLOCKED_RUN_GRACE_SECONDS,
    ) -> int:
        """How many ``running`` runs look orphaned (same rules as reconcile).

        Same rules literally: `cne status` reporting a different orphan count
        from the one the next run will act on is how an operator ends up
        arguing with the tool about whether a crash happened.
        """
        with self._connect() as conn:
            orphans, _locked = self.orphaned_running_runs(
                conn,
                stale_after_seconds=stale_after_seconds,
                locks_root=locks_root,
                unlocked_grace_seconds=unlocked_grace_seconds,
            )
        return len(orphans)

    def get_batches_for_run(self, run_id: str) -> list[sqlite3.Row]:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT * FROM ingestion_batches WHERE run_id = ? ORDER BY batch_id",
                (run_id,),
            )
            return cur.fetchall()

    def get_successful_batches(
        self,
        dataset: str,
        window_start: str,
        window_end: str,
        *,
        exclude_run_id: str | None = None,
    ) -> list[sqlite3.Row]:
        """Find successful batches for an identical date window.

        Daily catchup is resumable across runs: a prior run may have compact
        verified batches before a later batch failed. Those batches are safe to
        reuse, while failed/running attempts are intentionally excluded.
        """
        query = """
            SELECT * FROM ingestion_batches
            WHERE dataset = ? AND status = 'success'
              AND window_start = ? AND window_end = ?
        """
        params: list[object] = [dataset, window_start, window_end]
        if exclude_run_id is not None:
            query += " AND run_id != ?"
            params.append(exclude_run_id)
        query += " ORDER BY finished_at, run_id, batch_id"
        with self._connect() as conn:
            return conn.execute(query, params).fetchall()

    def latest_successful_batch(self, dataset: str) -> sqlite3.Row | None:
        """Return the newest durable row-count receipt for one dataset."""
        with self._connect() as conn:
            return conn.execute(
                """
                SELECT * FROM ingestion_batches
                WHERE dataset = ? AND status = 'success'
                ORDER BY finished_at DESC, started_at DESC, run_id DESC, batch_id DESC
                LIMIT 1
                """,
                (dataset,),
            ).fetchone()

    def get_batch(self, run_id: str, batch_id: str) -> sqlite3.Row | None:
        with self._connect() as conn:
            return conn.execute(
                """
                SELECT * FROM ingestion_batches
                WHERE run_id = ? AND batch_id = ?
                """,
                (run_id, batch_id),
            ).fetchone()

    def record_dataset_result(
        self,
        run_id: str,
        dataset: str,
        stage: str,
        status: str,
        *,
        criticality: str = "core",
        revision_id: str | None = None,
        rows_written: int = 0,
        error_code: str | None = None,
        error_message: str | None = None,
        execution_status: str | None = None,
        coverage_status: str | None = None,
        publication_status: str | None = None,
        reason_code: str | None = None,
        usable_result: bool | None = None,
    ) -> None:
        """Upsert a versioned result, preserving detailed retry attempts."""
        if stage not in DATASET_RESULT_STAGES:
            raise ValueError(f"invalid dataset result stage: {stage!r}")
        status = status_word(status)
        if status not in DATASET_RESULT_STATUSES:
            raise ValueError(f"invalid dataset result status: {status!r}")
        if criticality not in DATASET_RESULT_CRITICALITIES:
            raise ValueError(f"invalid dataset result criticality: {criticality!r}")
        rows = int(rows_written)
        if rows < 0:
            raise ValueError("rows_written must be non-negative")
        supplied = {
            k: v
            for k, v in {
                "execution_status": execution_status,
                "coverage_status": coverage_status,
                "publication_status": publication_status,
                "reason_code": reason_code,
                "revision_id": revision_id,
            }.items()
            if v is not None
        }
        outcome = step_outcome(status, supplied, stage=stage)
        columns = (
            "status",
            "criticality",
            "revision_id",
            "rows_written",
            "error_code",
            "error_message",
            "execution_status",
            "coverage_status",
            "publication_status",
            "reason_code",
            "result_schema_version",
            "usable_result",
        )
        values = (
            status,
            criticality,
            revision_id,
            rows,
            error_code,
            error_message,
            outcome.execution_status,
            outcome.coverage_status,
            outcome.publication_status,
            outcome.reason_code,
            outcome.result_schema_version,
            int(rows > 0 if usable_result is None else usable_result),
        )
        key = (run_id, dataset, stage)
        assignments = ", ".join(f"{name} = ?" for name in columns)
        with self._connect() as conn:
            changed = conn.execute(
                f"UPDATE dataset_results SET {assignments} "
                "WHERE run_id = ? AND dataset = ? AND stage = ?",
                (*values, *key),
            )
            if not changed.rowcount:
                names = ", ".join((*columns, "run_id", "dataset", "stage"))
                placeholders = ", ".join("?" for _ in (*values, *key))
                conn.execute(
                    f"INSERT INTO dataset_results ({names}) VALUES ({placeholders})",
                    (*values, *key),
                )

    # Synonyms make the small API convenient for callers that describe this as
    # a receipt or an upsert, and keep compatibility with early stage-4
    # consumers that used those names while the schema was being finalized.
    upsert_dataset_result = record_dataset_result
    record_result = record_dataset_result

    def get_dataset_results(
        self,
        run_id: str,
        dataset: str | None = None,
        stage: str | None = None,
    ) -> list[sqlite3.Row]:
        """Read dataset/stage receipts for *run_id* in stable order."""
        clauses = ["run_id = ?"]
        params: list[object] = [run_id]
        if dataset is not None:
            clauses.append("dataset = ?")
            params.append(dataset)
        if stage is not None:
            clauses.append("stage = ?")
            params.append(stage)
        where = " AND ".join(clauses)
        with self._connect() as conn:
            return conn.execute(
                f"""
                SELECT * FROM dataset_results
                WHERE {where}
                ORDER BY dataset, stage
                """,
                params,
            ).fetchall()

    list_dataset_results = get_dataset_results
    dataset_results_for_run = get_dataset_results

    def get_dataset_result(self, run_id: str, dataset: str, stage: str) -> sqlite3.Row | None:
        rows = self.get_dataset_results(run_id, dataset=dataset, stage=stage)
        return rows[0] if rows else None

    def aggregate_run_status(self, run_id: str) -> dict[str, Any]:
        """Aggregate logical dataset receipts into success/degraded/failed.

        Execution/integrity failures apply to every group. Source-limited
        attempts finish degraded even when no new facts could be obtained.
        Usability and coverage remain separate, truthful result fields.
        """
        rows = self.get_dataset_results(run_id)
        core_failures: list[dict[str, Any]] = []
        degraded_results: list[dict[str, Any]] = []
        source_failures: list[dict[str, Any]] = []
        counts: dict[str, int] = {}
        for row in rows:
            status = str(row["status"])
            counts[status] = counts.get(status, 0) + 1
            if status == "skipped" and row["reason_code"] != "input_unavailable":
                continue
            item = dict(row)
            criticality = str(row["criticality"] or "core")
            if (
                row["result_schema_version"] >= 2
                and row["execution_status"] == "completed"
                and status == "failed"
            ):
                source_failures.append(item)
                degraded_results.append(item)
            elif (
                row["result_schema_version"] >= 2
                and row["execution_status"] in {"failed", "interrupted"}
            ) or (criticality == "core" and status in {"failed", "blocked"}):
                core_failures.append(item)
            elif (
                status in {"degraded", "failed", "blocked"}
                or row["reason_code"] == "input_unavailable"
            ):
                degraded_results.append(item)
        usable = any(
            row["status"] in {"success", "degraded"}
            and row["stage"] not in {"audit", "compact"}
            and (row["usable_result"] or row["rows_written"] > 0)
            for row in rows
        )
        run = self.get_run(run_id)
        job_name = None if run is None else run["job_name"]
        # A scheduled run is asked for a day. Older gaps are on the lake's
        # ledger, not a mark against the run that delivered its own rows.
        caught_up = (
            catches_up(job_name)
            and run_verdict(map(dict, rows), run_id=run_id, job_name=job_name).ok
        )
        if core_failures:
            status = "failed"
        elif degraded_results and not caught_up:
            status = "degraded"
        else:
            status = "success"
        execution = (
            ExecutionStatus.FAILED if status == RunStatus.FAILED else ExecutionStatus.COMPLETED
        )
        return {
            "status": status,
            "result_schema_version": RESULT_SCHEMA_VERSION,
            "execution_status": execution.value,
            "coverage_status": summarize_coverage(row["coverage_status"] for row in rows).value,
            "publication_status": summarize_publication(
                row["publication_status"] for row in rows if row["stage"] == "publish_revision"
            ).value,
            "usable_result": usable,
            "caught_up": caught_up,
            "counts": counts,
            "core_failures": core_failures,
            "degraded_results": degraded_results,
            "source_failures": source_failures,
            "results": [dict(row) for row in rows],
        }

    def run_verdict(self, run_id: str, **ending: Any) -> Verdict:
        """Whether the run got what was due, and why not (``orchestrator.verdict``).

        *ending* (``status``, ``reason``, ``error``) stands in for the run row
        while the run is being closed.
        """
        run = self.get_run(run_id)
        stored = {} if run is None else dict(run)
        given = {
            "status": stored.get("status"),
            "reason": stored.get("reason_code"),
            "error": stored.get("error_message"),
            **ending,
        }
        return run_verdict(
            map(dict, self.get_dataset_results(run_id)),
            run_id=run_id,
            job_name=stored.get("job_name"),
            **given,
        )

    # ``dataset_status`` reads naturally at call sites that need only the
    # aggregate and is kept as an alias for compatibility with status UIs.
    dataset_status = aggregate_run_status

    def get_run(self, run_id: str) -> sqlite3.Row | None:
        with self._connect() as conn:
            return conn.execute(f"{RUN_ROW} WHERE r.run_id = ?", (run_id,)).fetchone()

    def list_runs(self, job_name: str | None = None) -> list[sqlite3.Row]:
        with self._connect() as conn:
            if job_name:
                cur = conn.execute(
                    f"{RUN_ROW} WHERE r.job = ? ORDER BY r.started_at DESC", (job_name,)
                )
            else:
                cur = conn.execute(f"{RUN_ROW} ORDER BY r.started_at DESC")
            return cur.fetchall()

    def latest_incomplete_init_run(
        self, *, discharged_by_later_runs: bool = False
    ) -> sqlite3.Row | None:
        """The newest init run with a phase step that never succeeded.

        ``discharged_by_later_runs`` is the coverage question ``cne status``
        asks: a step the init left undone but a later run has since completed
        owes the lake nothing. Without it, an init from 2026-07-06 that never
        recorded ``derive_industry_index`` failed the health gate every day
        from 2026-09-19 on, while the daily schedule derived that dataset each
        session. Resuming (``cne init``) keeps the strict reading.
        """
        from cnequity.orchestrator.init_phases import (
            expected_steps,
            init_run_complete,
            step_succeeded,
        )

        for run in self.list_runs("init"):
            meta = json.loads(run["metadata_json"] or "{}")
            phases = meta.get("phases") or []
            if not phases:
                continue
            batches = self.get_batches_for_run(run["run_id"])
            outcomes = meta.get("step_outcomes", {})
            batches = list(batches) + [
                {"dataset": name, "logical_step": True, **outcome}
                for name, outcome in outcomes.items()
            ]
            if init_run_complete(phases, batches):
                continue
            if discharged_by_later_runs:
                missing = [s for s in expected_steps(phases) if not step_succeeded(batches, s)]
                if all(self._succeeded_after(step, run["started_at"]) for step in missing):
                    continue
            return run
        return None

    def _succeeded_after(self, dataset: str, started_at: str) -> bool:
        """Whether a run started after *started_at* completed *dataset*."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM ingestion_batches b
                JOIN runs r ON r.run_id = b.run_id
                WHERE b.dataset = ? AND b.status = 'success' AND r.started_at > ?
                LIMIT 1
                """,
                (dataset, started_at),
            ).fetchone()
        return row is not None

    def latest_run(self, job_name: str | None = None) -> sqlite3.Row | None:
        with self._connect() as conn:
            if job_name:
                cur = conn.execute(
                    f"{RUN_ROW} WHERE r.job = ? ORDER BY r.started_at DESC LIMIT 1", (job_name,)
                )
            else:
                cur = conn.execute(f"{RUN_ROW} ORDER BY r.started_at DESC LIMIT 1")
            return cur.fetchone()

    def run_summary(self, run_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            run = conn.execute(f"{RUN_ROW} WHERE r.run_id = ?", (run_id,)).fetchone()
            batches = conn.execute(
                "SELECT status, COUNT(*) as cnt FROM ingestion_batches WHERE run_id = ? GROUP BY status",
                (run_id,),
            ).fetchall()
        dataset_status = self.aggregate_run_status(run_id)
        run_payload = dict(run) if run else None
        try:
            metrics = json.loads((run_payload or {}).get("metadata_json") or "{}").get("metrics")
        except (TypeError, ValueError, AttributeError):
            metrics = None
        peak_memory = int((metrics or {}).get("peak_memory_bytes", 0) or 0)
        public_dataset_status = (
            dataset_status["status"]
            if dataset_status["results"]
            else (run_payload.get("status") if run_payload else None)
        )
        return {
            "run": run_payload,
            "result_schema_version": run_payload.get("result_schema_version", 1)
            if run_payload
            else 1,
            "execution_status": run_payload.get("execution_status") if run_payload else None,
            "coverage_status": run_payload.get("coverage_status", "unknown")
            if run_payload
            else "unknown",
            "publication_status": run_payload.get("publication_status", "none")
            if run_payload
            else "none",
            "run_id": run_payload.get("run_id") if run_payload else run_id,
            "job_name": run_payload.get("job_name") if run_payload else None,
            "status": run_payload.get("status") if run_payload else None,
            "batch_counts": {row["status"]: row["cnt"] for row in batches},
            **self.run_verdict(run_id).to_dict(),
            "dataset_results": dataset_status["results"],
            "dataset_status": public_dataset_status,
            "dataset_result_counts": dataset_status["counts"],
            "retry_telemetry": self.get_retry_telemetry(run_id),
            # The run's peak resident memory; 0 when the platform cannot say.
            "peak_memory_bytes": peak_memory,
        }

    def _mutate_run_metadata(
        self,
        run_id: str,
        mutation: Callable[[sqlite3.Connection, dict[str, Any]], dict[str, Any] | None],
    ) -> dict[str, Any]:
        """Atomically read, mutate, and write one run's metadata document.

        ``metadata_json`` is one JSON document, so every read/modify/write
        must happen while the same SQLite connection owns an ``IMMEDIATE``
        transaction.  This serializes mutations across Manifest instances and
        worker processes, while giving the callback the latest document so it
        cannot overwrite keys added by a concurrent writer.

        The callback must only perform the short in-transaction mutation.  In
        particular, it must not call another Manifest method that opens a
        second connection for the same database, or it could wait on this
        transaction's write lock.
        """
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            found = journal.read_metadata(conn, run_id)
            metadata = found if found is not None else {}
            mutated = mutation(conn, metadata)
            if mutated is not None:
                if not isinstance(mutated, dict):
                    raise TypeError("run metadata mutation must return a dict or None")
                metadata = mutated
            if found is not None:
                # Encoded here: dates become ISO text the way every run's metadata is stored.
                journal.write_metadata(conn, run_id, json.loads(_encode_run_metadata(metadata)))
            return metadata

    def mutate_run_metadata(
        self,
        run_id: str,
        mutation: Callable[[dict[str, Any]], dict[str, Any] | None],
    ) -> dict[str, Any]:
        """Apply a metadata-only mutation under the manifest write lock.

        The callback receives the latest metadata mapping and may mutate it in
        place or return a replacement mapping.  Use this for callers that
        would otherwise call ``get_run_metadata`` followed by
        ``update_run_metadata``.

        Returns the in-memory mutation result. Newly added date objects are
        retained there; reading persisted metadata returns ISO strings.
        """
        return self._mutate_run_metadata(
            run_id,
            lambda _conn, metadata: mutation(metadata),
        )

    def record_performance_metrics(
        self,
        run_id: str,
        dataset: str,
        metrics: dict[str, Any],
    ) -> None:
        """Persist source/request performance metrics under run metadata.

        Metrics are deliberately metadata rather than a gate or a second
        mutable table: old manifests remain readable, and benchmark output is
        carried with the same immutable run identity as rows/read receipts.
        The update is best-effort at call sites because losing telemetry must
        never discard a successfully fetched partition.
        """

        def _record(_conn: sqlite3.Connection, metadata: dict[str, Any]) -> None:
            performance = metadata.get("performance")
            if not isinstance(performance, dict):
                performance = {}
                metadata["performance"] = performance
            performance[dataset] = dict(metrics)

        self._mutate_run_metadata(run_id, _record)

    def get_run_metadata(self, run_id: str) -> dict[str, Any]:
        """Read JSON metadata; persisted dates remain ISO strings."""
        with self._connect() as conn:
            return journal.read_metadata(conn, run_id) or {}

    def record_run_progress(self, run_id: str, rows_read: int, rows_written: int) -> None:
        """Publish a running run's row counts so far.

        ``finish_run`` used to be the only writer, which made the two numbers
        an epitaph: a run still working reported 0 rows while its own batch
        metadata already held thousands, and a run that failed reported 0
        forever — the case where "how far did it get" is the actual question.

        Written per wave rather than per batch: the counts are for a human
        reading `cne status`, and a write per batch would put a manifest
        transaction in the path of every worker for no extra fidelity.
        """
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE run_results
                SET rows_read = ?, rows_written = ?
                WHERE run_id = ?
                  AND run_id IN (SELECT run_id FROM runs WHERE status = 'running')
                """,
                (int(rows_read), int(rows_written), run_id),
            )

    def record_stage_metrics(
        self,
        run_id: str,
        stage: str,
        elapsed_seconds: float,
        metrics: dict[str, Any] | None = None,
    ) -> None:
        """Persist descriptive stage metrics in the run metadata.

        This is intentionally additive and lives in ``metadata_json`` so old
        manifests remain readable without a schema migration.  It is called
        after each completed step; a process interrupted later therefore
        still leaves the metrics for the work that was actually observed.
        """
        from cnequity.diagnostics.metrics import (
            _rss_bytes,
            add_metrics,
            new_metrics,
            stage_metrics,
        )

        stage_payload = stage_metrics(stage, elapsed_seconds=elapsed_seconds, metrics=metrics)
        stage_record = stage_payload["stages"][stage]
        stage_record["peak_memory_bytes"] = max(
            int((metrics or {}).get("peak_memory_bytes", 0) or 0), _rss_bytes()
        )

        def _record(conn: sqlite3.Connection, payload: dict[str, Any]) -> None:
            aggregate = payload.get("metrics")
            if not isinstance(aggregate, dict):
                aggregate = new_metrics()
            # Keep one deterministic latest stage record while accumulating the
            # run-level counters.  Re-recording a stage after retry replaces its
            # stage row; retry counts are read from the batch ledger below.
            stages = aggregate.setdefault("stages", {})
            if not isinstance(stages, dict):
                stages = {}
                aggregate["stages"] = stages
            stages[stage] = stage_record
            # Totals are recalculated from the latest stage records rather than
            # incremented on retries, so a repeated retry cannot double-count a
            # successful stage.
            totals = new_metrics()
            totals["stages"] = {}
            for item in stages.values():
                if isinstance(item, dict):
                    add_metrics(totals, {**item, "stages": {}})
            aggregate.update(
                {
                    key: totals.get(key, 0)
                    for key in totals
                    if key
                    in {
                        "requests",
                        "pages",
                        "cache_hits",
                        "fallback_requests",
                        "retries",
                        "request_retries",
                        "failed_requests",
                        "rows_read",
                        "rows_written",
                        "bytes_read",
                        "bytes_written",
                        "changed_partitions",
                    }
                }
            )
            # Batch retries are tracked independently from stage payloads.  This
            # keeps retry telemetry available even when a non-worker step fails
            # before it can return its own metrics object. Request retries are
            # an adapter observation; orchestrator retries are the retry budget
            # used by the run-level recovery loop.
            retry_row = conn.execute(
                "SELECT COALESCE(SUM(retry_count), 0) AS orchestrator_retries, "
                "COALESCE(SUM(request_retry_count), 0) AS request_retries "
                "FROM ingestion_batches WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            orchestrator_retries = int(
                retry_row["orchestrator_retries"] if retry_row is not None else 0
            )
            request_retries = max(
                int(totals.get("request_retries", 0) or 0),
                int(retry_row["request_retries"] if retry_row is not None else 0),
            )
            aggregate["orchestrator_retries"] = orchestrator_retries
            aggregate["request_retries"] = request_retries
            aggregate["retries"] = max(
                int(totals.get("retries", 0) or 0),
                orchestrator_retries + request_retries,
            )
            aggregate["failed_requests"] = int(totals.get("failed_requests", 0) or 0)
            aggregate["request_seconds"] = float(totals.get("request_seconds", 0.0) or 0.0)
            aggregate["concurrency_wait_seconds"] = float(
                totals.get("concurrency_wait_seconds", 0.0) or 0.0
            )
            aggregate["concurrency_peak"] = int(totals.get("concurrency_peak", 0) or 0)
            aggregate["source_metrics"] = totals.get("source_metrics", {})
            aggregate["peak_memory_bytes"] = max(
                int(aggregate.get("peak_memory_bytes", 0) or 0),
                int(totals.get("peak_memory_bytes", 0) or 0),
                int((metrics or {}).get("peak_memory_bytes", 0) or 0),
                _rss_bytes(),
            )
            aggregate["elapsed_seconds"] = round(
                sum(float(item.get("elapsed_seconds", 0.0) or 0.0) for item in stages.values()),
                6,
            )
            aggregate["throughput_requests_per_second"] = round(
                int(aggregate.get("requests", 0) or 0)
                / max(float(aggregate["elapsed_seconds"] or 0.0), 1e-9),
                3,
            )
            aggregate["updated_at"] = _utcnow()
            payload["metrics"] = aggregate

        self._mutate_run_metadata(run_id, _record)
