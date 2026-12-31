"""Packaged OS timer entry; no running web server or checkout is required."""

from __future__ import annotations

import argparse
import logging
import secrets
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cnequity.config import load_config
from cnequity.config.logging import logging_settings
from cnequity.domain.market_time import shanghai_today
from cnequity.i18n import _, use_language
from cnequity.meta_layout import SCHEDULER_EVENTS_LAST
from cnequity.notify import available as notify_available
from cnequity.ops.catalog import OpsError
from cnequity.ops.records import active_jobs, atomic_write, read_record
from cnequity.ops.runner import OpsService
from cnequity.ops.scheduler import settings, state_dir
from cnequity.orchestrator.manifest import code_versions
from cnequity.orchestrator.run_window import (
    CST,
    FULL_AUDIT_JOB,
    full_audit_retry_due,
    is_done,
    job_attempts,
    mark_done,
    parse_run_at,
    pending_full_audit,
    pending_session,
    record_attempt,
    stale_retry_due,
)
from cnequity.terminal_log import diagnostic_formatter
from equitylake_core.files import raise_open_file_limit
from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock


def _daily_params(saved: dict, session) -> dict:
    params = {"trade_date": session.isoformat()}
    packs = saved.get("daily_packs") or []
    if packs:
        params["pack"] = list(packs)
    return params


def _stale_params(saved: dict) -> dict | None:
    """Snapshot retry for the saved packs. ``None`` means this tick has nothing to retry."""
    params: dict = {"snapshots_only": True}
    packs = saved.get("daily_packs") or []
    if not packs:
        return params
    from cnequity.research.packs import groups_for

    groups = groups_for(packs)
    if not groups:
        return None
    params["groups"] = groups
    return params


def _catch_up_params(config, saved: dict, session, now, report: dict) -> dict | None:
    """What the snapshot catch-up asks for on this check; ``None`` when nothing.

    The first start of a session takes the whole plan, missed weekly groups
    included. Later ones ask only for the snapshots still missing, and the
    session is marked done once there are none.
    """
    params = _stale_params(saved)
    if params is None or not stale_retry_due(config, session, now):
        return None
    if not job_attempts(config.meta_root, "stale", session) or _offline(report):
        return params
    from cnequity.services.same_day import missing

    left = missing(config, session, params.get("groups"))
    if not left:
        mark_done(config.meta_root, "stale", session)
        return None
    return {"snapshots_only": True, "datasets": left}


def backup_session(config, saved: dict, now: datetime | None = None):
    local = (now or datetime.now(timezone.utc)).astimezone(CST)
    if local.time().replace(tzinfo=None) < parse_run_at(saved.get("backup_run_at", "23:00")):
        return None
    return None if is_done(config.meta_root, "backup", local.date()) else local.date()


def events_due(config, saved: dict, now: datetime | None = None) -> bool:
    path = config.meta_root / SCHEDULER_EVENTS_LAST
    if not path.exists():
        return True
    last = read_record(path)
    if not isinstance(last, dict) or not isinstance(last.get("at"), str):
        raise OpsError(
            _("The event-stream check record is invalid, so the run interval cannot be judged.")
        )
    if last.get("group") != saved.get("events_group"):
        return True
    stamp = datetime.fromisoformat(last["at"])
    if stamp.tzinfo is None:
        raise OpsError(
            _("The event-stream check time has no time zone, so the run interval cannot be judged.")
        )
    return (now or datetime.now(timezone.utc)) >= stamp + timedelta(
        minutes=saved.get("events_interval_minutes", 60)
    )


#: Jobs that start by asking a source. Started offline they would use up the
#: day's one attempt, or fail an event sweep each time a closed laptop wakes
#: for a few seconds; left alone, they stay due until the machine is online.
_NEEDS_NETWORK = frozenset({"daily", "maintain", "stale", "events"})

#: A job switched on by another job's setting: maintenance follows the daily update.
_SETTING = {"maintain": "daily", FULL_AUDIT_JOB: "daily"}


def claim_session(config, scheduled: dict) -> None:
    """Recheck under both the child's scheduler lock and the control lock."""
    job = scheduled.get("job")
    if job not in {"daily", "maintain", "stale", "backup", "events", FULL_AUDIT_JOB}:
        raise OpsError(_("Invalid scheduled task type."))
    with exclusive_lock(state_dir(config) / "control.lock", blocking=False, level=LockLevel.JOB):
        saved = settings(config)
        if not saved.get(_SETTING.get(job, job)):
            raise OpsError(_("The scheduled task is paused, so no fetch started."))
        if job == FULL_AUDIT_JOB:
            due = pending_full_audit(config)
            if due is None or due.isoformat() != scheduled.get("session"):
                raise OpsError(_("This full audit is no longer due."))
            # The audit records completion after evaluating the lake; the
            # attempt is recorded now, so a crash is not retried every check.
            record_attempt(config.meta_root, FULL_AUDIT_JOB, due)
            return
        if job == "events" and scheduled.get("schedule"):
            from cnequity.ops import event_schedules

            spec = event_schedules.find(config, scheduled["schedule"])
            if spec is None or not event_schedules.is_due(spec, state_dir(config)):
                raise OpsError(
                    _(
                        "The event-stream settings or run interval changed, so nothing was fetched twice."
                    )
                )
            event_schedules.record_attempt(spec, state_dir(config))
            return
        if job == "events":
            if (
                saved.get("events_group") != scheduled.get("group")
                or saved.get("events_interval_minutes", 60) != scheduled.get("interval_minutes")
                or not events_due(config, saved)
            ):
                raise OpsError(
                    _(
                        "The event-stream settings or run interval changed, so nothing was fetched twice."
                    )
                )
            atomic_write(
                config.meta_root / SCHEDULER_EVENTS_LAST,
                {
                    "at": datetime.now(timezone.utc).isoformat(),
                    "group": saved["events_group"],
                },
            )
            return
        if job == "backup":
            if saved.get("backup_datasets", []) != scheduled.get("datasets") or saved.get(
                "backup_root"
            ) != scheduled.get("root"):
                raise OpsError(
                    _("The backup scope changed before starting; wait for the next check.")
                )
            session = backup_session(config, saved)
        else:
            session = pending_session(config, job)
            if job == "stale" and session is not None and not stale_retry_due(config, session):
                session = None
        if session is None or session.isoformat() != scheduled.get("session"):
            raise OpsError(
                _(
                    "This trading day already ran or is outside the current run window, so nothing was fetched twice."
                )
            )
        if job == "stale":
            # Done only once nothing is missing; see `_catch_up_params`.
            record_attempt(config.meta_root, job, session)
            return
        mark_done(config.meta_root, job, session)


def _scheduled_active(config) -> set[tuple[str, str | None]]:
    """``(job, schedule)`` of every timer job still queued or running."""
    found = set()
    for job in active_jobs(config):
        scheduled = job.get("scheduled") or {}
        if scheduled.get("job"):
            found.add((str(scheduled["job"]), scheduled.get("schedule")))
    return found


def _submit(service, operation: str, params: dict, scheduled: dict, report: dict) -> bool:
    """Queue one timer job; False when its preview is refused (the report says why).

    A job that needs the network is left for a later check while offline.
    """
    if scheduled["job"] in _NEEDS_NETWORK and _offline(report):
        return True
    preview = service.preview(operation, params)
    if not preview["launch_token"]:
        report.update(status="waiting", message=" ".join(preview["blockers"]))
        return False
    record = service.start(
        preview["preview_id"],
        preview["launch_token"],
        [item["id"] for item in preview["acknowledgements"]],
        requested_by="system-scheduler",
        scheduled=scheduled,
        wait=0,
    )
    report["jobs"].append(
        {"job": scheduled["job"], "session": scheduled["session"], "job_id": record["job_id"]}
    )
    report["status"] = "started"
    return True


def _offline(report: dict) -> bool:
    """Whether the machine is offline, looked up once per check and only when a job is due."""
    from cnequity.sources.network import offline

    if "offline" not in report:
        report["offline"] = offline()
        if report["offline"] and report["status"] == "idle":
            report["status"] = "offline"
    return report["offline"]


def _start_event_schedules(config, service, now, report, active) -> bool:
    """Queue every due ``[[job.events.schedules]]`` entry; False when one was refused."""
    from cnequity.ops import event_schedules

    for spec in config.event_schedules:
        if ("events", spec.id) in active:
            continue
        if not event_schedules.is_due(spec, state_dir(config), now):
            continue
        params = {"group": spec.group} if spec.group else {}
        scheduled = {
            "job": "events",
            "schedule": spec.id,
            "session": (now or datetime.now(timezone.utc)).isoformat(),
        }
        if not _submit(service, "events.run", params, scheduled, report):
            return False
    return True


def _start_recorder(config, now, report: dict) -> None:
    """Start the quote recorder during the session, outside the job queue.

    It runs for hours and must not hold the queue the daily jobs wait in; its
    own lock keeps it single.
    """
    from cnequity.realtime import record as recorder

    try:
        if recorder.should_start(config, now):
            report["recorder_pid"] = recorder.start_detached(config)
    except OSError as exc:
        report["recorder_error"] = str(exc)


def tick(config, *, now: datetime | None = None) -> dict:
    # The installed command can change before the new timer actually runs.
    # Record both packages in the heartbeat even when no work is due.
    report = {
        "at": datetime.now(timezone.utc).isoformat(),
        "status": "idle",
        "jobs": [],
        "code": code_versions(),
    }
    directory = state_dir(config)
    try:
        with exclusive_lock(directory / "tick.lock", blocking=False, level=LockLevel.JOB):
            try:
                saved = settings(config)
                service = OpsService(config, storage_busy=lambda: False)
                # A job still waiting in the queue, or running, is not asked
                # for again; jobs that collide wait for each other there.
                active = _scheduled_active(config)
                for job, operation in (
                    ("daily", "daily.full"),
                    # Due once the day's run has started; queues behind it.
                    ("maintain", "daily.maintain"),
                    ("stale", "daily.stale"),
                    ("backup", "snapshot.create"),
                    (FULL_AUDIT_JOB, "daily.maintain"),
                    ("events", "events.run"),
                ):
                    if not saved.get(_SETTING.get(job, job)):
                        continue
                    if job == "events" and config.event_schedules:
                        # Config schedules replace the single dashboard one.
                        if not _start_event_schedules(config, service, now, report, active):
                            break
                        continue
                    if (job, None) in active:
                        continue
                    if job == "events":
                        if not events_due(config, saved, now):
                            continue
                        group = saved.get("events_group")
                        if group not in config.events_groups:
                            raise OpsError(
                                _(
                                    "The configured scheduled event groups no longer exist; set them up again."
                                )
                            )
                        params = {"group": group}
                        scheduled = {
                            "job": job,
                            "session": (now or datetime.now(timezone.utc)).isoformat(),
                            "group": group,
                            "interval_minutes": saved.get("events_interval_minutes", 60),
                        }
                    elif job == FULL_AUDIT_JOB:
                        due = pending_full_audit(config, shanghai_today(now))
                        if due is None or not full_audit_retry_due(config, due, now):
                            continue
                        params = {"full_audit_only": True}
                        if notify_available():
                            params["notify"] = True
                        scheduled = {"job": job, "session": due.isoformat()}
                    else:
                        session = (
                            backup_session(config, saved, now)
                            if job == "backup"
                            else pending_session(config, job, now)
                        )
                        if session is None:
                            continue
                        scheduled = {"job": job, "session": session.isoformat()}
                        if job == "backup":
                            params = {
                                "name": f"web-auto-{session.isoformat()}-{secrets.token_hex(4)}",
                                "datasets": saved.get("backup_datasets", []),
                                "snapshot_root": saved.get("backup_root"),
                            }
                            scheduled.update(
                                datasets=params["datasets"], root=params["snapshot_root"]
                            )
                        elif job == "maintain":
                            params = {"notify": True} if notify_available() else {}
                        else:
                            params = (
                                _daily_params(saved, session)
                                if job == "daily"
                                else _catch_up_params(config, saved, session, now, report)
                            )
                            if params is None:
                                continue
                    if not _submit(service, operation, params, scheduled, report):
                        # A refused preview (the config moved, say) refuses the rest too.
                        break
            except (OpsError, OSError, ValueError) as exc:
                report.update(status="error", message=str(exc))
            _start_recorder(config, now, report)
            atomic_write(directory / "last_tick.json", report)
    except LockUnavailable:
        return {**report, "status": "busy"}
    return report


def check(config_path: Path) -> int:
    """Whether this install can run the lake's schedule: 0 when it reads config and lake."""
    from cnequity.query.lake import CNLake
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE

    try:
        root = lake_root(load_config(config_path))
        if (root / CATALOG_FILE).is_file():  # a new lake has none yet
            CNLake(root).summary()
    except Exception as exc:  # noqa: BLE001 - the caller shows this one line
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument(
        "--check", action="store_true", help="only read the config and the lake, then exit"
    )
    args = parser.parse_args()
    if args.check:
        return check(args.config)
    # launchd starts this at a 256-descriptor soft limit; the jobs it spawns
    # inherit whatever this process holds.
    raise_open_file_limit()
    try:
        config = load_config(args.config)
    except (OSError, ValueError) as exc:
        print(f"scheduler: cannot load config ({type(exc).__name__})")
        return 1
    # Run in the language the schedule was set up in; a bad settings file is
    # reported by `tick` itself.
    try:
        language = settings(config).get("language")
    except (OpsError, OSError, ValueError):
        language = None
    with use_language(language):
        report = tick(config)
    status = report["status"]
    level = logging.ERROR if status == "error" else logging.INFO
    if (
        status in {"started", "waiting", "error"}
        and level >= logging_settings(config).console_threshold()
    ):
        handler = logging.StreamHandler()
        handler.setFormatter(diagnostic_formatter(config))
        handler.handle(
            logging.LogRecord(
                __name__,
                level,
                __file__,
                0,
                "scheduler %s: %s",
                (status, report.get("message") or report.get("jobs", [])),
                None,
            )
        )
    return int(report["status"] == "error")


if __name__ == "__main__":
    raise SystemExit(main())
