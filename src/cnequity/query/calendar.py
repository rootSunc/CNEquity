"""Shared local calendar reads; staging is an explicit ingestion-only option."""

from __future__ import annotations

import logging
from bisect import bisect_left
from datetime import date, datetime, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.domain.holidays_cn import exchange_may_open, session_expr
from cnequity.domain.market_time import is_session_final, shanghai_today
from cnequity.query.parquet_scan import dataset_files, has_dataset, scan_dataset

logger = logging.getLogger(__name__)


def _load_trading_calendar_df(
    config: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    include_staging: bool = False,
) -> pl.DataFrame | None:
    """Load trading_calendar, preferring a lazy hive scan with optional date prune."""
    if not include_staging:
        cached = _cached_trading_calendar(config)
        if cached is not None:
            frame = cached
            if start is not None:
                frame = frame.filter(pl.col("trade_date") >= start)
            if end is not None:
                frame = frame.filter(pl.col("trade_date") <= end)
            return frame
    if has_dataset(config, "trading_calendar"):
        from cnequity.domain.canonical import dedupe_by_primary_key

        try:
            frame = dedupe_by_primary_key(
                scan_dataset(
                    config, "trading_calendar", partition_col="trade_date", start=start, end=end
                ).collect(),
                "trading_calendar",
            )
            if not include_staging and start is None and end is None:
                _store_trading_calendar(config, frame)
            return frame
        except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError) as exc:
            logger.warning("trading_calendar scan failed; salvaging readable files: %s", exc)
        files = dataset_files(config, "trading_calendar")
        if files:
            try:
                lf = pl.scan_parquet([str(f) for f in files])
                if start is not None:
                    lf = lf.filter(pl.col("trade_date") >= start)
                if end is not None:
                    lf = lf.filter(pl.col("trade_date") <= end)
                return dedupe_by_primary_key(lf.collect(), "trading_calendar")
            except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError) as exc:
                logger.warning(
                    "mixed trading_calendar scan failed; reading files individually: %s", exc
                )
                frames: list[pl.DataFrame] = []
                for path in files:
                    try:
                        frames.append(pl.read_parquet(path))
                    except (
                        FileNotFoundError,
                        OSError,
                        pl.exceptions.PolarsError,
                        ValueError,
                    ) as file_exc:
                        logger.warning(
                            "skipping unreadable trading_calendar file %s: %s", path, file_exc
                        )
                if frames:
                    frame = pl.concat(frames, how="diagonal_relaxed")
                    if "trade_date" in frame.columns:
                        if start is not None:
                            frame = frame.filter(pl.col("trade_date") >= start)
                        if end is not None:
                            frame = frame.filter(pl.col("trade_date") <= end)
                    return dedupe_by_primary_key(frame, "trading_calendar")
    if not include_staging:
        return None
    staging_root = config.staging_root / "trading_calendar"
    staging = sorted(staging_root.rglob("*.parquet")) if staging_root.exists() else []
    if staging:
        from cnequity.domain.canonical import dedupe_by_primary_key

        df = pl.concat([pl.read_parquet(path) for path in staging], how="diagonal_relaxed")
        if "trade_date" in df.columns:
            df = dedupe_by_primary_key(df, "trading_calendar")
        if start is not None:
            df = df.filter(pl.col("trade_date") >= start)
        if end is not None:
            df = df.filter(pl.col("trade_date") <= end)
        return df
    return None


#: Published trading calendar kept for one lake revision.
_CALENDARS: dict[tuple, pl.DataFrame] = {}
#: Same frame, reused while the catalog files are unchanged.
_CALENDAR_STAMPS: dict[str, tuple] = {}


def _calendar_key(config: Config) -> tuple | None:
    from cnequity.storage.read_context import revision_store

    try:
        revision = revision_store(config).revision_id("trading_calendar")
    except (OSError, ValueError):
        return None
    if revision is None:
        return None
    return (str(config.data_root), revision)


def _catalog_stamp(config: Config):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE
    from equitylake_core.records import catalog_stamp as stamp_of

    root = lake_root(config)
    if not (root / CATALOG_FILE).is_file():
        return None
    return stamp_of(root)


def _cached_trading_calendar(config: Config) -> pl.DataFrame | None:
    stamp = _catalog_stamp(config)
    held = _CALENDAR_STAMPS.get(str(config.data_root))
    if stamp is not None and held is not None and held[0] == stamp:
        return held[1]
    stored = _load_calendar_disk(config, stamp=stamp)
    if stored is not None:
        if stamp is not None:
            _CALENDAR_STAMPS[str(config.data_root)] = (stamp, stored)
        return stored
    key = _calendar_key(config)
    if key is None:
        return None
    hit = _CALENDARS.get(key)
    if hit is not None:
        return hit
    stored = _load_calendar_disk(config, key)
    if stored is not None:
        _CALENDARS[key] = stored
        _store_trading_calendar(config, stored)
        return stored
    if not has_dataset(config, "trading_calendar"):
        return None
    from cnequity.domain.canonical import dedupe_by_primary_key

    try:
        frame = dedupe_by_primary_key(
            scan_dataset(config, "trading_calendar", partition_col="trade_date").collect(),
            "trading_calendar",
        )
    except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError):
        return None
    _store_trading_calendar(config, frame)
    return frame


def _load_calendar_disk(
    config: Config, key: tuple | None = None, stamp=None
) -> pl.DataFrame | None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store
    from equitylake_core.catalog import CATALOG_FILE

    root = lake_root(config)
    if not (root / CATALOG_FILE).is_file():
        return None
    stored = snapshot_store.load_any(root, "trading_calendar")
    if snapshot_store.is_miss(stored) or not isinstance(stored, dict):
        return None
    if not isinstance(stored.get("frame"), pl.DataFrame):
        return None
    if stamp is not None and stored.get("version") == 2 and stored.get("stamp") == stamp:
        return stored["frame"]
    if stored.get("version") not in {1, 2} or key is None or stored.get("key") != key:
        return None
    return stored["frame"]


def _store_trading_calendar(config: Config, frame: pl.DataFrame) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store
    from equitylake_core.catalog import CATALOG_FILE

    key = _calendar_key(config)
    if key is None:
        return
    if len(_CALENDARS) > 8:
        _CALENDARS.clear()
    _CALENDARS[key] = frame
    stamp = _catalog_stamp(config)
    if stamp is not None:
        _CALENDAR_STAMPS[str(config.data_root)] = (stamp, frame)
    root = lake_root(config)
    if (root / CATALOG_FILE).is_file():
        snapshot_store.save_any(
            root,
            "trading_calendar",
            {"version": 2, "key": key, "stamp": stamp, "frame": frame},
        )


def list_trading_dates(
    config: Config,
    start: date,
    end: date,
    *,
    include_staging: bool = False,
    warn_partial: bool = True,
) -> list[date]:
    """Trading days in [start, end] from curated data or the bundled calendar.

    *warn_partial* off: a caller that accepts the filled dates says so, and a
    published calendar shorter than the window is not logged as a warning.

    Never fall back to plain weekdays for the CN market: that would classify
    Spring Festival and National Day as sessions when the lake has not yet
    materialized ``trading_calendar``.
    """
    if start > end:
        return []
    cal = _load_trading_calendar_df(config, start=start, end=end, include_staging=include_staging)
    if cal is not None and {"trade_date", "is_trading"} <= set(cal.columns):
        covered = cal["trade_date"].drop_nulls().n_unique()
        expected_days = (end - start).days + 1
        if covered == expected_days:
            return cal.filter(session_expr())["trade_date"].sort().to_list()
        (logger.warning if warn_partial else logger.debug)(
            "trading_calendar only covers %d/%d calendar day(s) in %s..%s; "
            "filling missing dates from the seed and bar evidence",
            covered,
            expected_days,
            start.isoformat(),
            end.isoformat(),
        )
    else:
        cal = None
    from cnequity.datasets.trading_calendar.exchange_calendar import build_trading_calendar

    seed_path = config.meta_root / "seeds" / "trading_calendar.csv"
    calendar = build_trading_calendar(
        start,
        end,
        seed_path=seed_path if seed_path.exists() else None,
        lake=config,
        known=cal,
    )
    return calendar.filter(session_expr())["trade_date"].sort().to_list()


def is_trading_day(config: Config, trade_date: date, *, include_staging: bool = False) -> bool:
    """Return whether *trade_date* is a trading day per curated calendar or seed."""
    return exchange_may_open(trade_date) and bool(
        list_trading_dates(config, trade_date, trade_date, include_staging=include_staging)
    )


class ExchangeCalendar:
    """The exchange calendar as the job engine asks it (``equitylake_core.market.Calendar``).

    A day staged but not yet published counts, as ``is_trading_day`` with
    ``include_staging`` does: a run must not skip a session whose calendar
    row arrived earlier in the same run.
    """

    def __init__(self, config: Config):
        self._config = config

    def sessions(self, start: date, end: date) -> list[date]:
        days = list_trading_dates(self._config, start, end, include_staging=True)
        return [day for day in days if exchange_may_open(day)]

    def today(self) -> date:
        return shanghai_today()


def last_trading_day(
    config: Config, day: date, *, include_staging: bool = False, now: datetime | None = None
) -> date:
    """The newest trading day on or before *day* whose session is final.

    *day* itself counts only once its session has closed (see
    ``is_session_final``; *now* defaults to the clock). Gives up after 15 calendar days, the longest A-share
    closure plus margin, and returns *day*. The CLI, the dashboard and the
    audit each had their own copy of this loop.
    """
    candidate = day if is_session_final(day, now) else day - timedelta(days=1)
    for _ in range(15):
        if is_trading_day(config, candidate, include_staging=include_staging):
            return candidate
        candidate -= timedelta(days=1)
    return day


# A removal is announced within weeks of the last listed session; a calendar
# gap wider than this means the calendar does not reach that far back.
_MAX_LOOKBACK_DAYS = 60


def last_listed_sessions(config, removals: dict[str, date]) -> dict[str, date]:
    """``symbol -> last trading session before its removal date``.

    Symbols whose removal predates the trading calendar are left out rather
    than given a calendar-day guess.

    The window reaches back to the oldest removal, often decades before what a
    quick lake publishes; the dates filled there are accepted, so that is not
    a warning on every init. Before the holiday table (2016) without bars, a
    filled date is a weekday rule, wrong only around Chinese holidays, and
    still closer than the removal date itself.
    """
    if not removals:
        return {}
    start = min(removals.values()) - timedelta(days=_MAX_LOOKBACK_DAYS)
    sessions = list_trading_dates(
        config, start, max(removals.values()), include_staging=True, warn_partial=False
    )
    out = {}
    for symbol, removal in removals.items():
        index = bisect_left(sessions, removal) - 1
        if index >= 0 and (removal - sessions[index]).days <= _MAX_LOOKBACK_DAYS:
            out[symbol] = sessions[index]
    return out
