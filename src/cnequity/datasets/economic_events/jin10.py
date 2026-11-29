"""``economic_events`` from 金十数据's 财经日历 ``/get/event``.

One day of scheduled events (central bank decisions, speeches, meetings) per
request on the core protocol (``sources.jin10``): 15-20 a day, history back to
about 2015 (measured 2026-10-29). The text is the event; there is no value
column. Every row carries a stable ``id``, which becomes the row identity.
"""

from __future__ import annotations

from datetime import date, timedelta

import httpx
import polars as pl

from cnequity.datasets.economic_calendar.jin10 import _to_int
from cnequity.sources import jin10

SOURCE = jin10.SOURCE


def _text(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None


def parse_events(items: list[dict], day: date) -> list[dict]:
    """Rows for one day's events; events dated on another day are dropped."""
    rows: list[dict] = []
    for item in items:
        event_id = item.get("id")
        content = _text(item.get("event_content"))
        event_time = str(item.get("event_time") or "").strip()
        if event_id is None or content is None or len(event_time) < 10:
            continue
        try:
            event_date = date.fromisoformat(event_time[:10])
        except ValueError:
            continue
        if event_date != day:
            continue
        # "待定" marks an event whose time is not fixed; its 00:00 is a
        # placeholder, not midnight.
        status = _text(item.get("time_status"))
        rows.append(
            {
                "event_id": f"{SOURCE}:{event_id}",
                "event_date": event_date,
                "event_time": None if status == "待定" else event_time[11:16] or None,
                "time_status": status,
                "country": _text(item.get("country")),
                "importance": _to_int(item.get("star")),
                "people": _text(item.get("people")),
                "content": content,
            }
        )
    return rows


def fetch_economic_events_window(
    start: date,
    end: date,
    *,
    config=None,
    run_id: str | None = None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """Events scheduled in [start, end], one request per day."""
    fetcher = jin10.fetcher(
        config,
        "economic_events",
        run_id=run_id,
        scope=f"rolling:{start.isoformat()}:{end.isoformat()}",
        client=client,
    )
    rows: list[dict] = []
    day = start
    while day <= end:
        request = jin10.request(
            "/get/event",
            {"date": day.isoformat(), "category": "cj"},
            key=f"event:{day.isoformat()}",
        )
        rows.extend(parse_events(jin10.read(fetcher, request), day))
        day += timedelta(days=1)
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["event_id"], keep="last")


def fetch_economic_events(
    trade_date: date,
    *,
    config=None,
    run_id: str | None = None,
) -> pl.DataFrame:
    """Rolling window [trade_date-2, trade_date+14], as for the calendar."""
    return fetch_economic_events_window(
        trade_date - timedelta(days=2),
        trade_date + timedelta(days=14),
        config=config,
        run_id=run_id,
    )
