"""Console jobs, as rows of the lake's job table.

A job is queued by whoever asks for it (``cne serve``, the OS timer) and run
by the lake's one executor (:mod:`cnequity.ops.executor`). The table lives in
the manifest database; a config-less first-time setup keeps its own beside
its other temporary files. Whether a running job is still alive is read off
kernel locks (:func:`equitylake_core.app.jobs.shown_state`), never a pid.

The JSON files under ``meta/serve_jobs`` that held jobs before are imported
once, on first use, and left where they are.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import sqlite3
import tempfile
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from cnequity.config.trial import is_trial_lake
from cnequity.i18n import N_, _
from cnequity.orchestrator.run_lock import command_args
from cnequity.serve.display import en, local, zh
from equitylake_core.app.jobs import Job, Jobs, JobState, shown_state
from equitylake_core.files import write_json_atomic

logger = logging.getLogger(__name__)

# Windows can deny an open that lands on the instant a writer replaces the
# file. Retry briefly instead of failing a poll.
_READ_ATTEMPTS = 5
_READ_BACKOFF_SEC = 0.05

#: The one kind of console job: run a whitelisted ``cne`` command.
COMMAND_KIND = "command"

_JOB_ID = re.compile(r"[0-9a-f]{32}")
ACTIVE = frozenset({"queued", "running"})
TERMINAL = frozenset(
    {
        "rejected",
        "succeeded",
        "partial",
        "failed",
        "skipped",
        "findings",
        "error",
        "interrupted",
        "complete",
        "lost",
        "refused",
    }
)
LABELS = {
    "queued": N_("Queued"),
    "running": N_("Running"),
    "rejected": N_("Rejected"),
    "succeeded": N_("Succeeded"),
    "partial": N_("Partly delivered"),
    "failed": N_("Failed"),
    "skipped": N_("Skipped"),
    "findings": N_("Did not pass"),
    "error": N_("Errored"),
    "interrupted": N_("Interrupted"),
    "complete": N_("Complete"),
    "lost": N_("Terminated"),
    # A command typed at a terminal that turned its own arguments down.
    "refused": N_("Not started"),
}
WRITE_CLASSES = frozenset({"ingest-daily", "ingest-events", "lake-write", "init"})


#: Event steps that fetch one short feed and fit the small budget. Walking the
#: announcements does not, so a run with any other step stays a large job.
_LIGHT_STEPS = frozenset({"news_headlines", "flash_news_wire", "compact"})
_LIGHT_LIMIT_MIB = 3072


def _is_light(argv: Sequence[str] | None, config) -> bool:
    """Whether ``cne`` *argv* runs one event group made of light steps only."""
    words = command_args(argv)
    if words[:2] != ["run", "events"]:
        return False
    name = None
    for at, word in enumerate(words):
        if word == "--group" and at + 1 < len(words):
            name = words[at + 1]
        elif word.startswith("--group="):
            name = word.partition("=")[2]
    group = (getattr(config, "events_groups", None) or {}).get(name)
    return group is not None and bool(group.steps) and _LIGHT_STEPS.issuperset(group.steps)


def job_slot(
    exclusion: str, config=None, argv: Sequence[str] | None = None
) -> contextlib.AbstractContextManager[None]:
    """The machine's batch slot for a job that writes a market, running ``cne`` *argv*.

    Checks and reports run beside it, and so does a job on a demo or sample lake: a few
    symbols need no memory budget, and the slot can wait for a busy machine. A news run
    states a small budget, so it does not queue behind a daily update.
    """
    from equitylake_core.app.batch import batch_slot

    if exclusion not in WRITE_CLASSES or is_trial_lake(config):
        return contextlib.nullcontext()
    if _is_light(argv, config):
        return batch_slot(limit_mib=_LIGHT_LIMIT_MIB)
    return batch_slot()


#: Job priorities; the executor claims a higher one first among waiting jobs.
#: P0: today's run, whose snapshots are lost if missed. P1: its follow-ups.
#: P2: a window someone asked to sync or derive. P3: backfills, repairs, the rest.
P0, P1, P2, P3 = 3, 2, 1, 0
_PRIORITIES = {
    "run daily": P0,
    "run events": P0,
    "run maintain": P1,
    "run retry": P1,
    "run compact": P1,
    "sync": P2,
    "derive": P2,
}


def job_priority(argv: list[str] | None) -> int:
    """The priority of the ``cne`` command *argv* (without the program)."""
    words: list[str] = []
    for token in command_args(argv):
        if token.startswith("-"):
            break
        words.append(token)
    for size in (2, 1):
        found = _PRIORITIES.get(" ".join(words[:size]))
        if found is not None:
            return found
    return P3


def default_setup_root() -> Path:
    root = Path(tempfile.gettempdir()) / "cnequity-serve" / str(os.getpid())
    root.mkdir(parents=True, exist_ok=True)
    return root


def legacy_jobs_dir(config) -> Path:
    """Where job records were kept as JSON files before the job table."""
    return Path(config.meta_root) / "serve_jobs"


def logs_dir(config) -> Path:
    if config is None:
        path = default_setup_root() / "logs"
    else:
        path = Path(config.data_root) / "logs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def lock_dir(config, setup_root: Path | None = None) -> Path:
    """The executor's lock and the job locks. ``cne locks`` lists them."""
    if config is None:
        return setup_root or default_setup_root()
    return Path(config.meta_root) / "locks"


def jobs_db(config, setup_root: Path | None = None) -> Path:
    if config is None:
        return (setup_root or default_setup_root()) / "jobs.sqlite"
    return Path(config.manifest_path)


_imported: set[Path] = set()
_import_guard = threading.Lock()


def jobs_for(config, setup_root: Path | None = None) -> Jobs:
    """The job table of *config*'s lake, with the old JSON records moved in."""
    table = Jobs(jobs_db(config, setup_root))
    if config is not None:
        with _import_guard:
            if table.path not in _imported:
                from cnequity.orchestrator.manifest import Manifest

                try:
                    # Creates the manifest in WAL mode, so polling readers
                    # never wait on the executor's writes.
                    Manifest(table.path)
                    if import_legacy(config, table):
                        _imported.add(table.path)
                except (OSError, sqlite3.Error):
                    # A lake mounted read-only: nothing can be queued there.
                    logger.warning("cannot prepare the job table in %s", table.path, exc_info=True)
    return table


def check_id(job_id: str) -> str:
    if not isinstance(job_id, str) or _JOB_ID.fullmatch(job_id) is None:
        raise KeyError(job_id)
    return job_id


def atomic_write(path: Path, payload: dict) -> None:
    # Readers poll these files while they are rewritten; Windows denies a
    # replace over a file another handle has open, so retry.
    write_json_atomic(path, payload, ensure_ascii=False, indent=2)


def read_record(path: Path) -> dict:
    for attempt in range(_READ_ATTEMPTS - 1):
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except PermissionError:
            time.sleep(_READ_BACKOFF_SEC * (2**attempt))
    return json.loads(path.read_text(encoding="utf-8"))


# -- how a job is shown ---------------------------------------------------------------

_PAYLOAD_FIELDS = (
    "op",
    "title",
    "title_en",
    "params",
    "argv",
    "command",
    "config_path",
    "lock_class",
    "result_kind",
    "target_run_id",
    "scheduled",
    "snapshot_digest",
)


def _ending(job: Job, state: JobState) -> tuple[str, str | None]:
    """``(panel state, message)`` for a job the executor has closed, or that is gone."""
    outcome = dict(job.outcome or {})
    if state is JobState.DONE:
        shown = str(outcome.get("state") or "error")
        return (shown if shown in TERMINAL else "error"), outcome.get("message")
    if state is JobState.CANCELLED:
        return "interrupted", _("Cancelled before it started.")
    if state is JobState.REJECTED:
        message = outcome.get("message") or _("Could not start the task process ({exc}).").format(
            exc=outcome.get("error") or outcome.get("reason") or "?"
        )
        return "rejected", message
    # Interrupted: the worker ended without reporting.
    if job.cancel_requested or outcome.get("reason") == "cancelled":
        return "interrupted", outcome.get("message") or _(
            "Cancelled. The process did not wind down on its own."
        )
    return "lost", outcome.get("message") or _(
        "The process is gone. If it was force-stopped, go by the state of the linked run."
    )


def public_record(config, job: Job, setup_root: Path | None = None) -> dict:
    """The dictionary the console shows for *job*."""
    payload = dict(job.payload)
    shown: dict[str, Any] = {field: payload.get(field) for field in _PAYLOAD_FIELDS}
    state = shown_state(job, lock_dir(config, setup_root))
    outcome = dict(job.outcome or {})
    if state is JobState.QUEUED:
        panel, message = "queued", None
    elif state is JobState.RUNNING:
        panel, message = "running", None
    else:
        panel, message = _ending(job, state)
    shown.update(
        job_id=job.job_id,
        state=panel,
        label=zh(LABELS.get(panel, panel)),
        label_en=LABELS.get(panel, panel),
        created_at=job.created_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        requested_by=job.requested_by,
        cancel_requested=job.cancel_requested,
        pid=job.worker_pid,
        exit_code=outcome.get("exit_code", job.exit_code),
        outcome=None if message is None else {"kind": panel, "message": message},
        result=outcome.get("result"),
        effective_config=outcome.get("effective_config"),
        logs={"out": job.log_out, "err": job.log_err},
    )
    # Records from before title_en store only the Chinese catalog title,
    # which `en` maps back to its English source.
    shown["title_en"] = shown.get("title_en") or en(shown.get("title"))
    return shown


def active_jobs(config, setup_root: Path | None = None) -> list[dict]:
    """Running jobs first (newest first), then queued ones in the order they will start."""
    table = jobs_for(config, setup_root)
    try:
        running = table.list(states=[JobState.RUNNING], limit=None)
        queued = table.queue()
    except (OSError, sqlite3.Error):
        logger.warning("cannot read the job table in %s", table.path, exc_info=True)
        return []
    shown = [public_record(config, job, setup_root) for job in running + queued]
    return [job for job in shown if job["state"] in ACTIVE]


def purge_blocked_reason(config) -> str | None:
    """Why a storage purge must wait, or None when no console job is writing."""
    for job in active_jobs(config):
        if job["state"] == "running" and job.get("lock_class") in WRITE_CLASSES:
            title = local(job.get("title")) or job.get("op") or _("write")
            return _(
                'The dashboard is running "{title}"; wait for it to finish before confirming the deletion.'
            ).format(title=title)
    return None


# -- the JSON records kept before the job table ---------------------------------------

_IMPORTED_MARK = ".imported"


def _legacy_job(record: dict, cancelled: bool) -> Job | None:
    job_id = record.get("job_id")
    if not isinstance(job_id, str) or _JOB_ID.fullmatch(job_id) is None:
        return None
    state = record.get("state")
    outcome = record.get("outcome") or {}
    created = record.get("created_at") or ""
    finished = record.get("finished_at") or record.get("started_at") or created
    reported: dict[str, Any] = {
        "state": state,
        "message": outcome.get("message"),
        "result": record.get("result"),
        "effective_config": record.get("effective_config"),
        "exit_code": record.get("exit_code"),
    }
    if state == "rejected":
        core = JobState.REJECTED
    elif state in TERMINAL:
        core = JobState.DONE
    else:
        # Left starting or running by a process that is gone.
        core = JobState.INTERRUPTED
        reported = {"reason": "cancelled" if cancelled else "worker_exited"}
    payload = {
        field: record.get(field)
        for field in _PAYLOAD_FIELDS
        if field != "title_en" or record.get(field)
    }
    logs = record.get("logs") or {}
    return Job(
        job_id=job_id,
        kind=COMMAND_KIND,
        payload=payload,
        exclusion=str(record.get("lock_class") or ""),
        priority=0,
        requested_by=str(record.get("requested_by") or ""),
        code_version="",
        launcher=(),
        state=core,
        created_at=created,
        started_at=record.get("started_at"),
        finished_at=finished,
        cancel_requested_at=finished if cancelled else None,
        cancel_requested_by="" if cancelled else None,
        worker_pid=record.get("pid"),
        exit_code=record.get("exit_code"),
        outcome=reported,
        log_out=logs.get("out"),
        log_err=logs.get("err"),
    )


def import_legacy(config, table: Jobs) -> bool:
    """Move the JSON job records into *table* once; True when that is done."""
    directory = legacy_jobs_dir(config)
    if not directory.is_dir() or (directory / _IMPORTED_MARK).exists():
        return True
    count = 0
    for path in sorted(directory.glob("*.json")):
        try:
            record = read_record(path)
        except (OSError, ValueError):
            continue
        if not isinstance(record, dict):
            continue
        cancelled = path.with_suffix(".cancel").exists()
        job = _legacy_job(record, cancelled)
        if job is None:
            continue
        result = record.get("result")
        listed = result.get("run_ids") if isinstance(result, dict) else None
        run_ids = [run_id for run_id in listed or [] if isinstance(run_id, str) and run_id]
        try:
            if table.import_job(job, run_ids):
                count += 1
        except ValueError:
            continue
    atomic_write(directory / _IMPORTED_MARK, {"imported": count, "into": str(table.path)})
    if count:
        logger.info("moved %d console job records into %s", count, table.path)
    return True
