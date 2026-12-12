"""Published rows must be what the archived answers say: re-parse them and compare.

A dataset whose parser can run offline (``replay(day, answers)``) is checked
day by day over a recent window. Every run that asked about a day has its
archived answers parsed again. The day passes when every published row of that
source is among what some capture says, and everything the newest capture says
is published. A dataset that keeps what it has seen (an announcement withdrawn
upstream stays) passes as well as one that replaces a day. A failure means the
lake holds rows its own evidence does not support, or lacks what the source
last said: a parser changed its output, a row was edited outside the
pipeline, or a publish lost rows.

Only answers archived with their request key (since 2026-12-10) can be
replayed; older captures are skipped, not failed.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config

logger = logging.getLogger(__name__)

#: Days back from the audited session whose captures are replayed.
REPLAY_DAYS = 7

#: Columns that record when or how a row was observed, not what it says.
_OBSERVATION_COLUMNS = frozenset(
    {"fetched_at", "observed_at", "available_at", "source_published_at", "revision_id"}
)


@dataclass(frozen=True)
class Replayable:
    source: str
    replay: Callable[[date, Mapping[str, Sequence[bytes]]], pl.DataFrame]


def _replayable() -> dict[str, Replayable]:
    from cnequity.datasets.announcement_index import source as announcement_index
    from cnequity.datasets.industry_members import eastmoney as industry_members
    from cnequity.datasets.margin_trading import source as margin_trading
    from cnequity.datasets.sector_members import source as sector_members
    from cnequity.sources import cninfo

    return {
        "announcement_index": Replayable(cninfo.SOURCE, announcement_index.replay),
        # Archived and published as "eastmoney", whatever the transport is called.
        "margin_trading": Replayable("eastmoney", margin_trading.replay),
        "sector_members": Replayable(sector_members.SOURCE, sector_members.replay),
        "industry_members": Replayable(industry_members.SOURCE, industry_members.replay),
    }


def _period(key: str) -> date | None:
    """The day a request key asks about: its first ISO-date part.

    ``margin_trading:2026-12-10:p1``, ``announcement_index:2026-12-12|plate=sz:p3``,
    ``sector_members:snapshot:2026-12-11:p4``.
    """
    for part in key.split(":")[1:]:
        try:
            return date.fromisoformat(part.split("|", 1)[0])
        except ValueError:
            continue
    return None


def _published(config: Config, dataset: str, source: str, day: date) -> pl.DataFrame:
    """The source's published rows for *day*, everything observed so far included."""
    from cnequity.domain.market_time import shanghai_today
    from cnequity.query.reader import PIT_DATASETS, load

    # A PIT read as of the audited day hides rows first seen the next morning.
    pit = {"as_of": shanghai_today() + timedelta(days=1)} if dataset in PIT_DATASETS else {}
    rows = load(dataset, config=config, start=day, end=day, **pit)
    if "source" in rows.columns:
        rows = rows.filter(pl.col("source") == source)
    return rows


def _missing(rows: pl.DataFrame, among: pl.DataFrame) -> int:
    """How many of *rows* are not among *among*, judged by what they say."""
    if rows.is_empty():
        return 0
    if among.is_empty():
        return rows.height
    columns = sorted((set(rows.columns) & set(among.columns)) - _OBSERVATION_COLUMNS)
    return (
        rows.select(columns)
        .unique()
        .join(among.select(columns).unique(), on=columns, how="anti", nulls_equal=True)
        .height
    )


def raw_replay_findings(config: Config, trade_date: date, *, days: int = REPLAY_DAYS) -> list[dict]:
    from cnequity.storage.raw_archive import RawPayloadArchive

    findings: list[dict] = []
    since = trade_date - timedelta(days=days)
    for dataset, spec in _replayable().items():
        archive = RawPayloadArchive(config.meta_root, enabled=True, datasets=[dataset])
        try:
            records = archive.captures(dataset, spec.source, since=since)
        except Exception as exc:  # noqa: BLE001 — an unreadable archive is reported, not fatal
            findings.append(
                {
                    "dataset": dataset,
                    "severity": "warning",
                    "check": "raw_replay_unavailable",
                    "message": f"archived answers unreadable: {exc}",
                }
            )
            continue
        # run -> its answers by request key, in capture order; day -> runs, newest first
        answers: dict[str, dict[str, list[bytes]]] = {}
        asked: dict[date, list[str]] = {}
        for record in records:
            day = _period(record.key or "")
            if day is None or not since <= day <= trade_date:
                continue
            run = str(record.run_id)
            answers.setdefault(run, {}).setdefault(str(record.key), []).append(archive.read(record))
            runs = asked.setdefault(day, [])
            if run in runs:
                runs.remove(run)
            runs.insert(0, run)
        reproduced = 0
        for day in sorted(asked):
            published = _published(config, dataset, spec.source, day)
            said: list[pl.DataFrame] = []
            errors: list[dict] = []
            for run in asked[day]:
                try:
                    said.append(spec.replay(day, answers[run]))
                except Exception as exc:  # noqa: BLE001 — a capture that cannot replay is a miss
                    errors.append({"run_id": run, "error": str(exc)[:200]})
            union = (
                pl.concat([frame for frame in said if not frame.is_empty()], how="diagonal_relaxed")
                if any(not frame.is_empty() for frame in said)
                else pl.DataFrame()
            )
            unsupported = _missing(published, union)
            unpublished = _missing(said[0], published) if said else 0
            if said and unsupported == unpublished == 0:
                reproduced += 1
                continue
            findings.append(
                {
                    "dataset": dataset,
                    "severity": "warning",
                    "check": "raw_replay_mismatch",
                    "trade_date": day.isoformat(),
                    "message": (
                        f"{dataset} {day}: {unsupported} published {spec.source} row(s) no "
                        f"archived answer holds, {unpublished} row(s) the newest answer holds "
                        "that are not published"
                    ),
                    "published_rows": published.height,
                    "unsupported_rows": unsupported,
                    "unpublished_rows": unpublished,
                    "captures_replayed": len(said),
                    "capture_errors": errors,
                }
            )
        if asked:
            findings.append(
                {
                    "dataset": dataset,
                    "severity": "info",
                    "check": "raw_replay",
                    "message": (
                        f"{reproduced}/{len(asked)} recent day(s) re-parse from archived "
                        "answers to the published rows"
                    ),
                    "days_checked": len(asked),
                    "days_reproduced": reproduced,
                }
            )
    return findings
