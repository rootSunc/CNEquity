"""What is already going on, and whether this operation may be queued.

A job that collides with other work waits in the lake's queue rather than
being refused; the executor starts it when it can. The answers here are
advisory: the worker takes the scheduler lock where the operation writes,
the engine takes its own locks again, and a refusal there is the one that
counts.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from cnequity.config.keyed_sources import KEYED_SOURCES
from cnequity.domain.market_time import shanghai_now, shanghai_today
from cnequity.i18n import N_, _
from cnequity.ops.catalog import OpSpec
from cnequity.ops.records import active_jobs, public_record
from cnequity.orchestrator.run_lock import (
    DAILY_INGESTION_LOCK,
    EVENTS_INGESTION_LOCK,
    INIT_JOB_LOCK,
)
from cnequity.orchestrator.run_window import (
    due_session,
    is_done,
    mark_done,
    parse_run_at,
    pending_session,
)
from cnequity.orchestrator.scheduler_lock import lock_directory, scheduler_lock_holder
from cnequity.serve.display import local
from cnequity.sqlite_readonly import connect_readonly
from cnequity.storage.key_checks import key_usable, last_check
from equitylake_core.runs import is_run_locked

logger = logging.getLogger(__name__)

# Only an older cne still running beside this one holds these, except the
# event sweep's (see cnequity.orchestrator.run_lock); jobs wait for a holder.
ENGINE_TEXT = {
    DAILY_INGESTION_LOCK: N_("An older version of cne is running a daily update."),
    EVENTS_INGESTION_LOCK: N_("An event sweep is running."),
    INIT_JOB_LOCK: N_("An older version of cne is running an init."),
}
SCHEDULER_TEXT = {
    "daily": N_("An older version of cne is running a scheduled daily update or closing catch-up."),
    "events": N_("An older version of cne is running a scheduled event stream."),
}


_TOML_AT = re.compile(r"\s*\(at line (\d+), column (\d+)\)\s*$")


def config_drift(config) -> dict | None:
    """Whether the config file has moved away from the lake *config* holds.

    A running server keeps the lake it started on; changing ``data.root``
    takes a restart. A job it launches, though, reads the file afresh, so the
    file is re-read on each call. ``None`` when the two agree.
    """
    from cnequity.config.loader import configured_data_root

    path = getattr(config, "config_path", None) if config is not None else None
    if path is None:
        return None
    try:
        configured = configured_data_root(path)
    except FileNotFoundError:
        return {"kind": "missing"}
    except OSError as exc:
        return {"kind": "unreadable", "detail": exc.strerror or type(exc).__name__}
    except (ValueError, TypeError) as exc:
        # tomllib.TOMLDecodeError is a ValueError; a non-string root is a TypeError.
        text = str(exc)
        at = _TOML_AT.search(text)
        return {
            "kind": "invalid",
            "line": int(at.group(1)) if at else None,
            "column": int(at.group(2)) if at else None,
            "detail": _TOML_AT.sub("", text),
        }
    if configured == Path(config.data_root):
        return None
    return {"kind": "data_root", "configured_data_root": str(configured)}


def drift_blocker(drift: dict) -> str:
    if drift["kind"] == "data_root":
        return _(
            "The config file now points to another data directory {configured_data_root}, while the console still uses the lake it started with. Restart cne serve before starting tasks."
        ).format(configured_data_root=drift["configured_data_root"])
    return _(
        "The config file cannot be read right now, so a task would fail after starting. Fix the config file, then start it."
    )


def engine_names(lock_class: str) -> tuple[str, ...]:
    if lock_class == "ingest-daily":
        return (DAILY_INGESTION_LOCK, INIT_JOB_LOCK)
    if lock_class == "ingest-events":
        return (EVENTS_INGESTION_LOCK, INIT_JOB_LOCK)
    if lock_class in {"lake-write", "init"}:
        return (DAILY_INGESTION_LOCK, EVENTS_INGESTION_LOCK, INIT_JOB_LOCK)
    return ()


def scheduler_names(lock_class: str) -> tuple[str, ...]:
    if lock_class == "ingest-daily":
        return ("daily",)
    if lock_class == "ingest-events":
        return ("events",)
    if lock_class in {"lake-write", "init"}:
        return ("daily", "events")
    return ()


def engine_blockers(config, lock_class: str) -> list[str]:
    if config is None:
        return []
    return [
        _(ENGINE_TEXT[name])
        for name in engine_names(lock_class)
        if is_run_locked(config.meta_root, name)
    ]


def scheduler_blockers(config, lock_class: str) -> list[str]:
    if config is None:
        return []
    root = lock_directory(config)
    found = []
    for name in scheduler_names(lock_class):
        holder = scheduler_lock_holder(root, name)
        if holder:
            text = _(SCHEDULER_TEXT[name])
            found.append(text if holder == "held" else f"{text} ({holder})")
    return found


def blockers(config, spec: OpSpec, *, storage_busy: bool, lock_class: str) -> list[str]:
    found: list[str] = []
    # The job reads the config file itself; started now it would work on a
    # lake other than the one every check below and the page are looking at.
    drift = config_drift(config)
    if drift:
        found.append(drift_blocker(drift))
    if storage_busy and lock_class != "read":
        found.append(_("Storage maintenance is running; wait for it to finish before starting."))
    return found


def waits(config, lock_class: str, ahead=None) -> list[str]:
    """What a job would wait for in the queue: console jobs and terminal commands.

    *ahead*, the core's own list of the jobs it waits for, replaces the guess
    from every active job (which would include the job itself once queued).
    The legacy schedule and run locks are named only when no job is ahead:
    a queued job's own worker holds them, and naming both says it twice.
    """
    from cnequity.ops.executor import conflicts_between

    if ahead is None:
        shown = [
            job
            for job in active_jobs(config)
            if conflicts_between(lock_class, str(job.get("lock_class") or ""))
        ]
    else:
        shown = [public_record(config, job) for job in ahead]
    found = [
        _('It waits for "{title}" to finish.').format(title=_job_title(job))
        if job["state"] == "running"
        else _('It waits behind the queued "{title}".').format(title=_job_title(job))
        for job in shown
    ]
    if ahead is None or not found:
        found.extend(scheduler_blockers(config, lock_class))
        found.extend(engine_blockers(config, lock_class))
    return found


def _job_title(job: dict) -> str:
    return local(job.get("title")) or job.get("command") or job.get("op") or job["job_id"]


def _key_hint(key: str | None) -> str | None:
    """The last four characters, enough to tell two keys apart and no more."""
    if not key:
        return None
    key = str(key).strip()
    return "…" + key[-4:] if len(key) >= 12 else "…"


def source_status(config) -> dict:
    """Today's breakers, request counts, keys and failures per source.

    ``readable`` is false when the breaker ledger cannot be read; the page
    still opens. ``requests`` holds the EastMoney host profiles the ledger
    counts. ``keys`` says whether each paid source has a credential, never the
    credential, and ``key_checks`` holds the last check of that credential
    (see ``cnequity.storage.key_checks``). ``failures`` counts today's failed batches by the
    route for which evidence was recorded.
    """
    if config is None:
        return {"breakers": [], "readable": True}
    shown = {
        "breakers": [],
        "readable": True,
        "requests": {},
        "keys": {
            keyed.id: bool(getattr(config, keyed.attr, None)) for keyed in KEYED_SOURCES.values()
        },
        "key_checks": {source: last_check(config, source) for source in KEYED_SOURCES},
        # env / file / inline / none — never the credential itself.
        "key_origins": dict(getattr(config, "credential_origins", {}) or {}),
        "key_hints": {
            keyed.id: _key_hint(getattr(config, keyed.attr, None))
            for keyed in KEYED_SOURCES.values()
        },
        "key_files": {keyed.id: str(keyed.default_key_file()) for keyed in KEYED_SOURCES.values()},
        # Tushare's daily switch, and whether it is in effect right now.
        "tushare_daily": {
            "requested": bool(getattr(config, "tushare_daily", False)),
            "active": bool(getattr(config, "tushare_daily", False))
            and key_usable(config, "tushare"),
        },
        "failures": _failures_today(config),
    }
    try:
        from cnequity.sources.eastmoney_host_guard import status

        ledger = status(config)
    except (OSError, ValueError):
        shown["readable"] = False
        return shown
    for name, section in ledger.items():
        if not isinstance(section, dict):
            continue
        if section.get("breaker"):
            shown["breakers"].append(name)
        if "requests" in section:
            shown["requests"][name] = {
                "requests": int(section.get("requests") or 0),
                "budget": int(section.get("budget") or 0) or None,
            }
    return shown


def _failures_today(config) -> dict[str, dict]:
    """Failed batches since Beijing midnight, grouped by recorded route evidence."""
    path = Path(config.manifest_path)
    if not path.exists():
        return {}
    import json
    import sqlite3
    from contextlib import closing
    from datetime import time

    from cnequity.domain.market_time import SHANGHAI_TZ

    since = (
        datetime.combine(shanghai_today(), time(0), tzinfo=SHANGHAI_TZ)
        .astimezone(timezone.utc)
        .isoformat()
    )
    try:
        with closing(connect_readonly(path)) as conn:
            columns = {column[1] for column in conn.execute("PRAGMA table_info(ingestion_batches)")}
            routes = "source_routes_json" if "source_routes_json" in columns else "NULL"
            rows = conn.execute(
                f"SELECT dataset, {routes}, COUNT(*) FROM ingestion_batches WHERE status = 'failed' "
                f"AND COALESCE(finished_at, started_at) >= ? GROUP BY dataset, {routes}",
                (since,),
            ).fetchall()
    except sqlite3.Error:
        return {}
    grouped: dict[str, dict] = {}
    for dataset, encoded, count in rows:
        try:
            evidence = json.loads(encoded) if encoded else {}
        except (ValueError, TypeError):
            evidence = {}
        failed = (
            [
                name
                for name, events in evidence.items()
                if isinstance(events, list) and "failed" in events
            ]
            if isinstance(evidence, dict)
            else []
        )
        source = failed[0] if len(failed) == 1 else "multiple" if failed else "unknown"
        entry = grouped.setdefault(source, {"batches": 0, "datasets": set()})
        entry["batches"] += int(count)
        entry["datasets"].add(dataset)
    for entry in grouped.values():
        entry["datasets"] = sorted(entry["datasets"])
    return grouped


def hints(config, spec: OpSpec, params: dict) -> list[str]:
    if config is None:
        return []
    notes: list[str] = []
    if spec.id in {"daily.full", "daily.group", "daily.stale"}:
        target = params.get("trade_date")
        today = shanghai_today().isoformat()
        if target in (None, today) and shanghai_now().time() < parse_run_at(config.daily_run_at):
            if spec.id == "daily.full":
                notes.append(
                    _(
                        "Today's daily update time {daily_run_at} (Beijing time) has not come yet, and today's data may not be published. This run will not count as the scheduled one, and the scheduled daily update still runs on time."
                    ).format(daily_run_at=config.daily_run_at)
                )
            else:
                notes.append(
                    _(
                        "Today's daily update time {daily_run_at} (Beijing time) has not come yet, and today's data may not be published."
                    ).format(daily_run_at=config.daily_run_at)
                )
    sources = source_status(config)
    if not sources["readable"]:
        notes.append(_("Could not read the source circuit-breaker state."))
    else:
        for name in sources["breakers"]:
            notes.append(
                _(
                    "The {name} circuit breaker already tripped today; related requests will fail until tomorrow."
                ).format(name=name)
            )
    if spec.id not in {"init.start", "init.resume", "diag.doctor"}:
        pending = incomplete_init(config)
        if pending and not pending["running"]:
            notes.append(
                _(
                    "An init did not finish ({run_id}). Continuing init from the dashboard resumes it; this operation can still go ahead."
                ).format(run_id=pending["run_id"])
            )
    if lock_class_waits_for_compact(spec) and _lake_locked(config.meta_root):
        notes.append(_("The publish lock is held; the publish phase will queue and wait."))
    return notes


def _lake_locked(meta_root) -> bool:
    from cnequity.meta_layout import lake_dir
    from equitylake_core.lock import is_locked, lake_lock_path

    return is_locked(lake_lock_path(lake_dir(meta_root)))


def lock_class_waits_for_compact(spec: OpSpec) -> bool:
    return spec.lock_class in {"ingest-daily", "ingest-events", "lake-write", "init", "run"}


def incomplete_init(config) -> dict | None:
    if config is None or not Path(config.manifest_path).exists():
        return None
    from cnequity.orchestrator.manifest import Manifest

    # Same coverage question as ``cne status``. A step this init never recorded,
    # but a later run has since completed, is not a reason to offer resume.
    # ``cne init`` itself keeps the strict ledger and can still be resumed.
    row = Manifest(config.manifest_path).latest_incomplete_init_run(discharged_by_later_runs=True)
    if row is None:
        return None
    return {
        "run_id": row["run_id"],
        "status": row["status"],
        "running": is_run_locked(config.meta_root, str(row["run_id"])),
    }


def lake_empty(config) -> bool:
    if config is None:
        return True
    from cnequity.storage import revision_records
    from cnequity.storage.revisions import is_lake_meta

    if is_lake_meta(config.meta_root):
        records = revision_records.records_for(config.meta_root)
        return records is None or not any(records.current.values())
    # A folder of Parquet that is not a lake is read as it is.
    curated = Path(config.curated_root)
    if not curated.exists():
        return True
    return next(curated.rglob("*.parquet"), None) is None


def schedule_view(config) -> dict:
    if config is None:
        return {}
    from cnequity.query.calendar import is_trading_day

    now = datetime.now(timezone.utc)
    local = shanghai_now(now)
    today = shanghai_today(now)
    run_at = parse_run_at(config.daily_run_at)
    due = due_session(now, run_at, config=config)
    pending = pending_session(config, "daily", now)
    return {
        "daily_run_at": config.daily_run_at,
        "stale_run_at": config.stale_run_at,
        "daily_due": due.isoformat() if due else None,
        "daily_pending": pending.isoformat() if pending else None,
        "daily_done": bool(due) and is_done(config.meta_root, "daily", due, config),
        "today": today.isoformat(),
        "today_is_session": is_trading_day(config, today),
        "before_daily_run_at": local.time() < run_at,
    }


_settled_lock = threading.Lock()
_settled: dict[str, tuple[tuple, tuple]] = {}


def _settled_state(config, engines: tuple[str, ...]) -> tuple:
    """``lake_empty``, ``incomplete_init`` and ``schedule_view``, kept per lake version.

    Each reads the catalog, the manifest or the trading calendar, about a
    second together, and every dashboard page asks for them. They change only
    when the lake moves, an engine starts or stops, or the clock ticks over a
    minute (the daily window), so that is the key.
    """
    key: tuple | None = None
    if config is not None:
        from cnequity.storage.lake_version import lake_version

        version = lake_version(config)
        # A lake without a catalog yet changes without moving any of it.
        if version[0] is not None:
            key = (
                str(config.data_root),
                config.daily_run_at,
                config.stale_run_at,
                version,
                engines,
                int(time.time() // 60),
            )
            with _settled_lock:
                hit = _settled.get(key[0])
            if hit is not None and hit[0] == key:
                return hit[1]
    try:
        empty = lake_empty(config)
    except (OSError, RuntimeError, duckdb.Error):
        logger.exception("could not read published lake revisions")
        empty = None
    value = (empty, incomplete_init(config), schedule_view(config))
    if key is not None:
        with _settled_lock:
            if len(_settled) > 8:
                _settled.clear()
            _settled[key[0]] = (key, value)
    return value


def occupancy(config, *, storage_busy: bool) -> dict:
    jobs = [
        {
            "job_id": job.get("job_id"),
            "op": job.get("op"),
            "title": job.get("title"),
            "title_en": job.get("title_en"),
            "state": job.get("state"),
            "command": job.get("command"),
            "lock_class": job.get("lock_class"),
        }
        for job in active_jobs(config)
    ]
    engines = []
    schedulers = []
    if config is not None:
        engines = [
            name
            for name in (DAILY_INGESTION_LOCK, EVENTS_INGESTION_LOCK, INIT_JOB_LOCK)
            if is_run_locked(config.meta_root, name)
        ]
        root = lock_directory(config)
        schedulers = [name for name in ("daily", "events") if scheduler_lock_holder(root, name)]
    empty, init, schedule = _settled_state(config, tuple(engines))
    notes: list[str] = []
    return {
        # The job the page points to first: the newest running one, else the
        # next to start. ``jobs`` lists every running and queued job.
        "slot": jobs[0] if jobs else None,
        "jobs": jobs,
        "engine_locks": engines,
        "scheduler_locks": schedulers,
        "lake_write_locked": config is not None and _lake_locked(config.meta_root),
        "storage_busy": storage_busy,
        "incomplete_init": init,
        "lake_empty": empty,
        "schedule": schedule,
        "sources": source_status(config),
        "hints": notes,
    }


def mark_due_daily_session(
    config, op_id: str, params: dict, *, now: datetime | None = None
) -> bool:
    """Write the scheduler's done marker when a full daily run *is* today's session.

    A single group, a backfill replay and a stale-only pass do not. Neither
    does a full run started before ``run_at``: the timed job should still run
    once the session is actually due. ``pending_session`` is None in that case,
    so this writes nothing.
    """
    if op_id != "daily.full" or params.get("backfill"):
        return False
    moment = now or datetime.now(timezone.utc)
    pending = pending_session(config, "daily", moment)
    if pending is None:
        return False
    target = params.get("trade_date")
    if target is None:
        if shanghai_today(moment) != pending:
            return False
    elif target != pending.isoformat():
        return False
    mark_done(config.meta_root, "daily", pending)
    return True
