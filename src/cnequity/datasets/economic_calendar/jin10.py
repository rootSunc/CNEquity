"""Economic calendar from 金十数据's 财经日历 (rili.jin10.com).

EastMoney retired RPT_ECONOMICCALENDAR (code 9501). Jin10 answers one day per
request with the release time, country, indicator, star rating, consensus,
previous, revised and actual values. Measured 2026-10-29: 20-55 events a day,
history back to 2008, and future days carry consensus only.

Read on the core protocol (``sources.jin10``), one request per day. Every
event has a stable ``data_id``, which becomes the event identity, so a later
actual or revision updates the same row.
Its ``indicator_id`` names the series across releases and years, where the
indicator text does not: a central bank's decision keeps one id while its
wording changes.
"""

from __future__ import annotations

import math
from datetime import date, timedelta

import httpx
import polars as pl

from cnequity.sources import jin10

SOURCE = jin10.SOURCE


def _parse_float(value: object) -> float | None:
    if value is None or value == "" or value == "--":
        return None
    try:
        parsed = float(str(value).replace(",", "").replace("%", ""))
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _to_int(value: object) -> int | None:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def parse_day(items: list[dict], day: date) -> list[dict]:
    """Rows for one day's answer; events dated on another day are dropped."""
    rows: list[dict] = []
    for item in items:
        data_id = item.get("data_id")
        indicator = str(item.get("indicator_name") or "").strip()
        pub_time = str(item.get("pub_time") or "").strip()
        if data_id is None or not indicator or len(pub_time) < 10:
            continue
        try:
            event_date = date.fromisoformat(pub_time[:10])
        except ValueError:
            continue
        if event_date != day:
            continue
        period = str(item.get("time_period") or "").strip()
        rows.append(
            {
                "event_id": f"{SOURCE}:{data_id}",
                "indicator_code": (
                    f"{SOURCE}:{item['indicator_id']}"
                    if item.get("indicator_id") is not None
                    else None
                ),
                "event_date": event_date,
                "event_time": pub_time[11:16] or None,
                "country": str(item.get("country") or "").strip() or None,
                # The period tells two releases of one indicator apart (an
                # initial and a revised GDP print share a name).
                "indicator": f"{indicator}（{period}）" if period else indicator,
                "importance": _to_int(item.get("star")),
                "forecast": _parse_float(item.get("consensus")),
                "previous": _parse_float(item.get("revised") or item.get("previous")),
                "actual": _parse_float(item.get("actual")),
                "unit": str(item.get("unit") or "").strip() or None,
            }
        )
    return rows


def day_request(day: date):
    return jin10.request(
        "/get/data", {"date": day.isoformat(), "category": "cj"}, key=f"calendar:{day.isoformat()}"
    )


def fetch_economic_calendar_window(
    start: date,
    end: date,
    *,
    config=None,
    run_id: str | None = None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """Events released in [start, end], one request per day."""
    fetcher = jin10.fetcher(
        config,
        "economic_calendar",
        run_id=run_id,
        scope=f"rolling:{start.isoformat()}:{end.isoformat()}",
        client=client,
    )
    rows: list[dict] = []
    day = start
    while day <= end:
        rows.extend(parse_day(jin10.read(fetcher, day_request(day)), day))
        day += timedelta(days=1)
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["event_id"], keep="last")


def fetch_economic_calendar(
    trade_date: date,
    *,
    config=None,
    run_id: str | None = None,
) -> pl.DataFrame:
    """Rolling window [trade_date-2, trade_date+14] for snapshot daily runs."""
    return fetch_economic_calendar_window(
        trade_date - timedelta(days=2),
        trade_date + timedelta(days=14),
        config=config,
        run_id=run_id,
    )
