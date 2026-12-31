"""The first screen of ``cne status``: is the core current, did the latest
update get what was due, and is there anything to do."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from typing import Any

from cnequity.orchestrator.run_lock import command_args
from cnequity.orchestrator.run_table import RUNS
from cnequity.orchestrator.verdict import Shortfall, catches_up, stored_verdict
from cnequity.sqlite_readonly import connect_readonly

_FIELDS = (
    "run_id",
    "job_name",
    "status",
    "reason_code",
    "error_message",
    "started_at",
)


def open_shortfalls(cfg, session: date, *, now: datetime | None = None) -> list[dict]:
    """What the update for *session*, and the last day of event runs, still lack.

    Runs are read oldest first, and a dataset a later run delivered is done:
    the noon catch-up settles what the evening update missed.
    """
    if not cfg.manifest_path.exists():
        return []
    since = (now or datetime.now(timezone.utc)) - timedelta(days=1)
    missing: dict[str, tuple[Shortfall, str]] = {}
    with closing(connect_readonly(cfg.manifest_path)) as conn:
        rows = conn.execute(
            f"SELECT {', '.join(_FIELDS)} FROM {RUNS} "
            "WHERE status IN ('success', 'degraded', 'failed', 'interrupted') AND ("
            "(job_name LIKE 'daily:%' AND json_extract(metadata_json, '$.trade_date') >= ?) "
            "OR (job_name LIKE 'events%' AND started_at >= ?)) ORDER BY started_at",
            (session.isoformat(), since.strftime("%Y-%m-%dT%H:%M:%S")),
        ).fetchall()
        for values in rows:
            run: dict[str, Any] = dict(zip(_FIELDS, tuple(values), strict=True))
            if not catches_up(run["job_name"]):
                continue
            verdict = stored_verdict(conn, run)
            touched = conn.execute(
                "SELECT DISTINCT dataset FROM dataset_results WHERE run_id = ?", (run["run_id"],)
            )
            for (dataset,) in touched.fetchall():
                missing.pop(dataset, None)
            missing.pop(run["job_name"], None)
            for cause in verdict.causes:
                missing[cause.dataset] = (cause, run["run_id"])
    return [
        {
            "dataset": name,
            "state": item.state,
            "reason": item.reason,
            "message": item.message,
            "run_id": run_id,
        }
        for name, (item, run_id) in missing.items()
    ]


#: How a job ends without having done its work; a check that found problems did finish.
_UNFINISHED = frozenset({"interrupted", "error", "rejected", "lost"})


def unfinished_maintenance(cfg) -> dict | None:
    """The maintenance runs that stopped early since the last one that finished, or None.

    Maintenance repairs, checks and backs up the lake, and nothing else reports that it
    never got there: the daily update before it can be complete on every one of those days.
    """
    if not cfg.manifest_path.exists():
        return None
    try:
        with closing(connect_readonly(cfg.manifest_path)) as conn:
            rows = conn.execute(
                "SELECT state, finished_at, outcome_json, payload_json FROM jobs "
                "WHERE finished_at IS NOT NULL AND payload_json LIKE '%\"maintain\"%' "
                "ORDER BY finished_at DESC LIMIT 60"
            ).fetchall()
    except sqlite3.OperationalError:
        return None  # a lake that has never queued a job
    stopped: list[tuple[str, str | None]] = []
    for state, finished_at, outcome_json, payload_json in rows:
        argv = command_args(json.loads(payload_json).get("argv"))
        if argv[:2] != ["run", "maintain"] or "--full-audit-only" in argv:
            continue
        if state == "cancelled":
            continue  # it never started
        outcome = json.loads(outcome_json) if outcome_json else {}
        if state == "done" and outcome.get("state") not in _UNFINISHED:
            break
        stopped.append((finished_at, outcome.get("message")))
    if not stopped:
        return None
    return {"count": len(stopped), "last": stopped[0][0], "message": stopped[0][1]}


def today(cfg) -> dict:
    """Core coverage, what the latest update lacks, the debts, and the next commands."""
    from cnequity.quality.gate import is_core
    from cnequity.services.debts import debts
    from cnequity.services.readiness import readiness

    verdict = readiness(cfg, scope=False, core_only=True, outstanding=False)
    core = verdict.datasets.filter(verdict.datasets["has_data"])
    behind_days = [
        day
        for name, day, state in core.select("dataset", "coverage_end", "freshness").iter_rows()
        if is_core(name) and state == "stale" and day is not None
    ]
    missing = open_shortfalls(cfg, verdict.anchor)
    commands = []
    if verdict.incomplete_init is not None:
        commands.append("cne init")
    # `cne sync` asks for everything still owed, whichever run missed it.
    elif verdict.stale or any(item["dataset"] != "audit" for item in missing):
        commands.append("cne sync")
    if any(item["dataset"] == "audit" for item in missing):
        commands.append("cne check")
    maintenance = unfinished_maintenance(cfg)
    if maintenance is not None:
        commands.append("cne run maintain")
    behind = min((d.date() if isinstance(d, datetime) else d for d in behind_days), default=None)
    return {
        "last_trading_day": verdict.anchor.isoformat(),
        "core_through": (behind or verdict.anchor).isoformat(),
        "core_stale": verdict.stale,
        "missing": missing,
        "maintenance": maintenance,
        "debts": [item.to_dict() for item in debts(cfg)],
        "next_commands": commands,
    }
