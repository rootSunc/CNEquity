"""Checked daily publication for a local A-share lake.

Only the tables a closing read needs decide the verdict: whether they hold the
session, whole, derived from the inputs the lake holds now. How the rest of
the daily update went does not.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

from cnequity.config import Config
from cnequity.domain.schemas import data_version_for
from cnequity.domain.symbols import filter_ingest_universe, is_cdr
from cnequity.meta_layout import LAKE_RECORD, META_DIR, RELEASE_RECORD
from cnequity.quality.cross_checks import STATUS_BARS_ERROR_CONFLICTS
from cnequity.quality.derived_inputs import revised_days
from cnequity.quality.planned_coverage import (
    lake_history_start,
    ledger,
    owed_cells,
    partial_days,
)
from cnequity.query.lake import open_lake
from cnequity.storage.owed import pending
from equitylake_core.release import build_release, publish_release, stable_lake_id

__all__ = ["RELEASE_FILE", "session_release"]

#: Where the release stands, under the data root.
RELEASE_FILE = Path(META_DIR) / RELEASE_RECORD

_DAILY = ("daily_bars", "adj_factors", "index_bars", "market_breadth", "trading_status")
_REQUIRED = (*_DAILY, "instruments", "trading_calendar")
#: Named in the release, so that a new one follows when it lands, but never holding it back.
_FOLLOWS = ("valuation_metrics",)


def _prior_session_problems(config: Config, lake, day: date, version) -> list[str]:
    """What the session before lacks: breadth and limit prices of *day* are counted from it.

    A few names can stay owed for days, until a source tells a halt from a missing
    bar, so only as many as the audit calls an error hold the release back.
    """
    problems = []
    with ledger(config) as catalog:
        begins = lake_history_start(config, catalog, "daily_bars", day)
    if begins is None or begins > day:
        return []
    owed = [symbol for symbol, _day in owed_cells(config, "daily_bars", day, day)]
    owed = filter_ingest_universe(owed, "all_a")
    if len(owed) > STATUS_BARS_ERROR_CONFLICTS:
        problems.append(f"daily_bars: {len(owed)} stock(s) still owed for {day}")
    frames = lake.load_session(("daily_bars", "trading_status"), day=day, snapshot=version)
    return [*problems, *_status_problems(frames, day)]


def _status_problems(frames: dict[str, pl.DataFrame], day: date) -> list[str]:
    traded = set(frames["daily_bars"].filter(pl.col("volume") > 0)["symbol"])
    without = traded - set(frames["trading_status"]["symbol"])
    if len(without) <= STATUS_BARS_ERROR_CONFLICTS:
        return []
    return [f"trading_status: {len(without)} traded symbol(s) without a status on {day}"]


def session_release(
    root: str | Path,
    *,
    now: datetime | None = None,
    session: date | None = None,
    publish: bool = False,
) -> dict:
    """Check the latest completed session; with *publish*, return the release that stands after it.

    Only a publisher may move the release file.
    """
    moment = now or datetime.now(timezone.utc)
    if moment.utcoffset() is None:
        raise ValueError("the session cutoff needs a time zone")
    local = moment.astimezone(ZoneInfo("Asia/Shanghai"))
    end = local.date() - timedelta(days=int(local.time() < time(15)))
    config = Config(data_root=Path(root).expanduser().resolve())
    lake = open_lake(config)
    version = lake.snapshot()
    problems: list[str] = []
    calendar = lake.load(
        "trading_calendar",
        start=end - timedelta(days=30),
        end=end,
        snapshot=version,
        columns=["trade_date", "is_trading"],
    )
    latest = calendar.filter(pl.col("is_trading"))["trade_date"].max()
    day = session or (latest if isinstance(latest, date) else end)
    if day != latest or calendar.filter(pl.col("trade_date") == end).is_empty():
        problems.append("trading_calendar: session unavailable or out of date")
    frames = lake.load_session(_DAILY, day=day, snapshot=version)
    for name in _DAILY:
        if frames[name].is_empty():
            problems.append(f"{name}: no rows for {day}")
    bars = frames["daily_bars"]
    traded = set(bars.filter(pl.col("volume") > 0)["symbol"])
    valid = frames["adj_factors"].filter(
        (pl.col("adjust_type") == "hfq") & (pl.col("factor") > 0) & pl.col("factor").is_finite()
    )
    missing = [s for s in traded - set(valid["symbol"]) if not is_cdr(s)]
    if not traded or missing:
        problems.append(f"adj_factors: {len(missing)} missing factors for {len(traded)} trades")
    metrics = set(frames["market_breadth"].filter(pl.col("value").is_finite())["metric_id"])
    if not {"advance_count", "decline_count", "limit_up_count", "limit_down_count"} <= metrics:
        problems.append("market_breadth: incomplete closing metrics")
    if not {"000300.SH", "000852.SH"} <= set(
        frames["index_bars"].filter((pl.col("close") > 0) & pl.col("close").is_finite())["symbol"]
    ):
        problems.append("index_bars: missing benchmark close")
    # A table can hold rows for the session and still be short of some.
    if owed := owed_cells(config, "daily_bars", day, day):
        problems.append(f"daily_bars: {len(owed)} symbol(s) still owed")
    if day in partial_days(config, "trading_status"):
        problems.append("trading_status: only part of the session was fetched")
    if not frames["trading_status"].is_empty():
        problems.extend(_status_problems(frames, day))
    prior = calendar.filter(pl.col("is_trading") & (pl.col("trade_date") < day))["trade_date"].max()
    if isinstance(prior, date):
        problems.extend(_prior_session_problems(config, lake, prior, version))
    if revised_days(config, "market_breadth", day, day):
        problems.append("market_breadth: derived from earlier inputs or an earlier rule")
    problems.extend(
        f"pending derivation: {debt.kind}"
        for debt in pending(config)
        if debt.kind in ("daily_bars", "corporate_actions", "market_breadth")
    )
    payload = build_release(
        lake,
        lake_id=stable_lake_id(Path(config.meta_root) / LAKE_RECORD, config.data_root, prefix="cn"),
        market="cn",
        session=day,
        snapshot=version,
        required=_REQUIRED,
        also=_FOLLOWS,
        data_versions={name: data_version_for(name) for name in (*_REQUIRED, *_FOLLOWS)},
        issues=problems,
        now=moment,
    )
    if publish:
        return publish_release(lake, config.data_root / RELEASE_FILE, payload)
    return payload
