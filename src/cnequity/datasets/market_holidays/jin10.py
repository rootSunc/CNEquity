"""``market_holidays`` from 金十数据's 财经日历 ``/get/holiday``.

One request on the core protocol (``sources.jin10``) gives the next 30
exchange closures on or after the asked date, about two months, history back
to about 2014 (measured 2026-10-29). Its note says when Stock Connect is
closed. Every row carries a stable ``id``, which becomes the row identity.
"""

from __future__ import annotations

from datetime import date

import httpx
import polars as pl

from cnequity.datasets.economic_events.jin10 import _text
from cnequity.sources import jin10

SOURCE = jin10.SOURCE


def parse_holidays(items: list[dict]) -> list[dict]:
    rows: list[dict] = []
    for item in items:
        holiday_id = item.get("id")
        try:
            holiday_date = date.fromisoformat(str(item.get("date") or ""))
        except ValueError:
            continue
        if holiday_id is None:
            continue
        rows.append(
            {
                "holiday_id": f"{SOURCE}:{holiday_id}",
                "holiday_date": holiday_date,
                "country": _text(item.get("country")),
                "exchange": _text(item.get("exchange_name")),
                "name": _text(item.get("name")),
                "note": _text(item.get("rest_note")),
            }
        )
    return rows


def fetch_market_holidays(
    trade_date: date,
    *,
    config=None,
    run_id: str | None = None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """The next 30 closures on or after *trade_date*: one request, ~two months."""
    fetcher = jin10.fetcher(
        config,
        "market_holidays",
        run_id=run_id,
        scope=f"from:{trade_date.isoformat()}",
        client=client,
    )
    request = jin10.request(
        "/get/holiday",
        {"date": trade_date.isoformat(), "category": "cj"},
        key=f"holiday:{trade_date.isoformat()}",
    )
    rows = parse_holidays(jin10.read(fetcher, request))
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["holiday_id"], keep="last")
