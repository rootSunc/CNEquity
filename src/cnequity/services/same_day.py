"""Snapshot datasets of one session: which are still missing, and which are gone.

A live page describes a session from its close until the next session opens
at 09:15 Beijing (``market_time.live_feed_ends``). Until then a missed fetch can be
repeated, and the timer does so (``ops.scheduled``). After that a dataset no
source replays (``history_mode_for`` says ``snapshot_only``) has lost the
session for good: the coverage ledger records it as ``lost`` with the reason,
so it is listed once instead of being asked for again.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from contextlib import closing
from datetime import date, datetime, timedelta

import polars as pl

from cnequity.domain.datasets import DATASETS, history_mode_for, is_dataset_enabled
from cnequity.domain.market_time import live_feed_ends, shanghai_now

logger = logging.getLogger(__name__)

_CAPTURED = ("empty", "complete")


def scheduled_snapshots(config, groups: Iterable[str] | None = None) -> list[str]:
    """The session snapshots the daily groups (or only *groups*) fetch."""
    schedule = getattr(config, "schedule_groups", {}) or {}
    names = [name for name in schedule if groups is None or name in set(groups)]
    steps = dict.fromkeys(step for name in names for step in schedule[name].steps)
    return [
        step
        for step in steps
        if (spec := DATASETS.get(step)) is not None
        and spec.fetch_semantics == "snapshot"
        and spec.session_scope == "session"
        and is_dataset_enabled(step, config)
    ]


def missing(config, session: date, groups: Iterable[str] | None = None) -> list[str]:
    """The scheduled snapshots that do not hold *session* and are not recorded lost."""
    from cnequity.quality.freshness import misses_session
    from cnequity.quality.planned_coverage import ledger
    from cnequity.query.reader import list_datasets
    from equitylake_core import coverage as cov

    names = scheduled_snapshots(config, groups)
    if not names:
        return []
    rows = {row["dataset"]: row for row in list_datasets(config=config).iter_rows(named=True)}
    with ledger(config) as catalog:
        lost = cov.attempted(catalog).filter(
            (pl.col("period") == session.isoformat()) & (pl.col("outcome") == "lost")
        )
    gone = set(lost["dataset"].to_list())
    return [
        name
        for name in names
        if name not in gone
        and (row := rows.get(name)) is not None
        and misses_session(config, row, session)
    ]


def record_lost(config, before: date, *, now: datetime | None = None) -> dict[str, list[date]]:
    """Record as lost every session before *before* a scheduled snapshot can no longer get.

    Looks back as far as the ledger keeps a run's answers (``SYNC_DAYS``) and
    never before the dataset's first captured session. A dataset with a
    historical source is left to the planner, and so is a day whose fetch
    succeeded: a run that died before publishing it left the answer in the raw
    archive, so it is unpublished, not gone.
    """
    from cnequity.quality.planned_coverage import SYNC_DAYS, ledger, record_cell_answers
    from cnequity.query.calendar import list_trading_dates
    from equitylake_core import coverage as cov

    names = [
        name
        for name in scheduled_snapshots(config)
        if history_mode_for(DATASETS[name], config) == "snapshot_only"
    ]
    if not names:
        return {}
    clock = shanghai_now(now)
    start = before - timedelta(days=SYNC_DAYS)
    sessions = [
        day
        for day in list_trading_dates(config, start, before)
        if day < before and live_feed_ends(day) <= clock
    ]
    with ledger(config) as catalog:
        attempts = cov.attempted(catalog).filter(pl.col("entity") == "")
        held = {name: _held_days(catalog, name, start) for name in names}
    receipts = _receipts(config, sessions, names)
    recorded: dict[str, list[date]] = {}
    for name in names:
        mine = attempts.filter(pl.col("dataset") == name)
        captured = held[name] | _days(mine, _CAPTURED)
        captured |= {day for day in sessions if "success" in receipts.get((name, day), {})}
        if not captured:
            continue
        settled = captured | _days(mine, ("lost",))
        by_reason: dict[str, list[date]] = {}
        for day in sessions:
            if day > min(captured) and day not in settled:
                by_reason.setdefault(_reason(receipts.get((name, day))), []).append(day)
        for reason, days in by_reason.items():
            record_cell_answers(
                config,
                name,
                [(day.isoformat(), "") for day in days],
                run="same-day:missed",
                outcome="lost",
                note=reason,
            )
            recorded.setdefault(name, []).extend(days)
    return recorded


def _days(attempts: pl.DataFrame, outcomes: tuple[str, ...]) -> set[date]:
    periods = attempts.filter(pl.col("outcome").is_in(list(outcomes)))["period"].to_list()
    return {date.fromisoformat(period) for period in periods if len(period) == 10}


def _held_days(catalog, name: str, start: date) -> set[date]:
    """The sessions *name*'s published rows carry since *start*; none for a rolling snapshot."""
    from equitylake_core.catalog import quote_identifier

    spec = DATASETS[name]
    column = spec.query_date_col
    if not spec.watermark or not column or not catalog.has_table(name):
        return set()
    rows = catalog.execute(
        f"SELECT DISTINCT CAST({quote_identifier(column)} AS DATE) FROM {quote_identifier(name)} "
        f"WHERE {quote_identifier(column)} >= ?",
        [start],
    ).fetchall()
    return {day for (day,) in rows if day is not None}


def _receipts(config, sessions: list[date], names: list[str]) -> dict:
    """``(dataset, session)`` -> each fetch status in the run ledger with its last reason."""
    from cnequity.orchestrator.run_table import RUNS
    from cnequity.sqlite_readonly import connect_readonly

    if not sessions or not config.manifest_path.exists():
        return {}
    with closing(connect_readonly(config.manifest_path)) as conn:
        rows = conn.execute(
            "SELECT d.dataset, json_extract(r.metadata_json, '$.trade_date'), d.status, "
            f"d.reason_code FROM dataset_results d JOIN {RUNS} r ON r.run_id = d.run_id "
            "WHERE d.stage = 'fetch' AND r.job_name LIKE 'daily:%' "
            "AND json_extract(r.metadata_json, '$.trade_date') >= ? "
            f"AND d.dataset IN ({','.join('?' * len(names))}) ORDER BY r.started_at",
            (min(sessions).isoformat(), *names),
        ).fetchall()
    found: dict[tuple[str, date], dict[str, str]] = {}
    for dataset, day, status, code in rows:
        if day:
            seen = found.setdefault((dataset, date.fromisoformat(day)), {})
            seen.pop(status, None)  # the last fetch stays last
            seen[status] = code or status
    return found


def _reason(receipt: dict[str, str] | None) -> str:
    last = f"last fetch: {list(receipt.values())[-1]}" if receipt else "no fetch ran"
    return f"not captured before the next session opened; no source replays it ({last})"
