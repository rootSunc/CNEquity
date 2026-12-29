"""Checked daily publication for a local A-share lake."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

from cnequity.config import Config
from cnequity.domain.symbols import is_cdr
from cnequity.query.lake import open_lake
from cnequity.storage.owed import pending
from equitylake_core.release import build_release, publish_release

__all__ = ["session_release"]

_DAILY = ("daily_bars", "adj_factors", "index_bars", "market_breadth", "trading_status")
_REQUIRED = (*_DAILY, "instruments", "trading_calendar")


def session_release(
    root: str | Path,
    *,
    now: datetime | None = None,
    session: date | None = None,
    publish: bool = False,
    issues: tuple[str, ...] = (),
) -> dict:
    """Check the latest completed session. Only a publisher may move the release file."""
    moment = now or datetime.now(timezone.utc)
    if moment.utcoffset() is None:
        raise ValueError("the session cutoff needs a time zone")
    local = moment.astimezone(ZoneInfo("Asia/Shanghai"))
    end = local.date() - timedelta(days=int(local.time() < time(15)))
    config = Config(data_root=Path(root).expanduser().resolve())
    lake = open_lake(config)
    version = lake.snapshot()
    problems = list(issues)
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
    # Older compatible engines have only the single-table reader.
    tables = _DAILY
    if hasattr(lake, "load_session"):
        frames = lake.load_session(tables, day=day, snapshot=version)
    else:
        frames = {
            name: lake.load(name, start=day, end=day, snapshot=version, sort=False)
            for name in tables
        }
    for name in tables:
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
    problems.extend(
        f"pending derivation: {debt.kind}"
        for debt in pending(config)
        if debt.kind in ("daily_bars", "corporate_actions", "market_breadth")
    )
    payload = build_release(
        lake,
        root=config.data_root,
        market="cn",
        session=day,
        snapshot=version,
        required=_REQUIRED,
        issues=problems,
        now=moment,
    )
    if publish:
        publish_release(lake, config.data_root, payload)
    return payload
