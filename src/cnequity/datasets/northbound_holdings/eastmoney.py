"""``northbound_holdings`` from EastMoney's 陆股通持股 report ``RPT_MUTUAL_HOLDSTOCKNORTH_STA``.

One quarter-end per query on the core source protocol
(``eastmoney_windows.read_window``), sorted by ``SECUCODE``. A security is
held through one channel only (its own exchange's), so the code alone orders
the rows: 3,953 rows and 3,953 codes for 2026-09-30, about eight pages (live,
2026-11-28).

Since Aug 2024 the CSRC publishes per-stock northbound holdings only on
quarter-ends, so the daily run keeps the latest two quarters fresh. A backfill
nominally walks every quarter from 2016, but the report does not serve that
depth: measured 2026-08 it answered 返回数据为空 for 2023-12-29 and every
older quarter, and on 2026-11-28 for 2026-06-30 as well, while 2026-09-30
answered. See docs/zh/datasets/catalog.md.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.capital import _rows_for_report_date
from cnequity.adapters.eastmoney.common import _to_float, symbol_from_secucode
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import read_window
from cnequity.run_scope import backfill_of

logger = logging.getLogger(__name__)

DATASET = "northbound_holdings"
REPORT = "RPT_MUTUAL_HOLDSTOCKNORTH_STA"
COLUMNS = "SECUCODE,TRADE_DATE,MUTUAL_TYPE,HOLD_SHARES,HOLD_MARKET_CAP,HOLD_SHARES_RATIO"
BACKFILL_START_YEAR = 2016
_QUARTER_END_MMDD = (("03", "31"), ("06", "30"), ("09", "30"), ("12", "31"))


def channel(mutual_type: str | int | None) -> str | None:
    text = str(mutual_type or "")
    if text in {"001", "1"} or "沪" in text or "SH" in text.upper():
        return "SH"
    if text in {"003", "3"} or "深" in text or "SZ" in text.upper():
        return "SZ"
    return None


def quarter_end_dates(
    trade_date: date,
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[str]:
    """Quarter-end dates in the requested window, most recent first."""
    lower = date(BACKFILL_START_YEAR, 1, 1)
    if start is not None:
        lower = max(lower, start)
    upper = trade_date if end is None else min(trade_date, end)
    if lower > upper:
        return []

    out: list[str] = []
    for year in range(lower.year, upper.year + 1):
        for mm, dd in _QUARTER_END_MMDD:
            ds = f"{year}-{mm}-{dd}"
            if lower <= date.fromisoformat(ds) <= upper:
                out.append(ds)
    return sorted(out, reverse=True)


def parse(raw: list[dict], period_date: date) -> list[dict]:
    rows = []
    for item in _rows_for_report_date(raw, "TRADE_DATE", period_date):
        sym = symbol_from_secucode(item.get("SECUCODE"))
        leg = channel(item.get("MUTUAL_TYPE"))
        if not sym or leg is None:
            if leg is None:
                logger.warning(
                    "EastMoney northbound holdings: skipping unknown MUTUAL_TYPE %r",
                    item.get("MUTUAL_TYPE"),
                )
            continue
        rows.append(
            {
                "symbol": sym,
                "trade_date": period_date,
                "channel": leg,
                "holding_shares": _to_float(item.get("HOLD_SHARES")),
                "holding_mv": _to_float(item.get("HOLD_MARKET_CAP")),
                "holding_ratio": _to_float(item.get("HOLD_SHARES_RATIO")),
            }
        )
    return rows


def fetch_northbound_holdings(
    trade_date: date,
    *,
    backfill: bool = False,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
) -> pl.DataFrame:
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    if backfill:
        periods = quarter_end_dates(
            trade_date, start=backfill_of(config).start, end=backfill_of(config).end
        )
    else:
        # The just-ended quarter may not be published yet: keep the last
        # complete one fresh too.
        periods = quarter_end_dates(trade_date)[:2]

    rows: list[dict] = []
    try:
        for period in periods:
            raw = read_window(
                REPORT,
                COLUMNS,
                f"(TRADE_DATE='{period}')",
                key=f"{DATASET}:{period}",
                client=client,
                config=config,
            )
            rows.extend(parse(raw, date.fromisoformat(period)))
    finally:
        if owns:
            client.close()
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "trade_date", "channel"], keep="last")
