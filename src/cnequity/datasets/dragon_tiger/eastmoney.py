"""``dragon_tiger`` from EastMoney's 龙虎榜 report ``RPT_DAILYBILLBOARD_DETAILS``.

One session per query on the core source protocol
(``eastmoney_windows.read_window``), sorted by ``SECUCODE`` then
``EXPLANATION``: a security is listed once per reason, and the pair is unique
(78, 119 and 139 rows on 2026-11-27, 2025-04-07 and 2015-07-08, live). A
session is a single page, so the legacy read's missing sort never cost rows.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.capital import _rows_for_report_date
from cnequity.adapters.eastmoney.common import _to_float, exchange_from_datacenter, symbol_from_em
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import read_window

DATASET = "dragon_tiger"
REPORT = "RPT_DAILYBILLBOARD_DETAILS"
COLUMNS = (
    "SECUCODE,SECURITY_CODE,TRADE_DATE,EXPLANATION,"
    "BILLBOARD_BUY_AMT,BILLBOARD_SELL_AMT,BILLBOARD_NET_AMT"
)
TIEBREAK = "EXPLANATION"


def parse(raw: list[dict], trade_date: date) -> pl.DataFrame:
    rows = []
    for item in _rows_for_report_date(raw, "TRADE_DATE", trade_date):
        code = str(item.get("SECURITY_CODE", "")).zfill(6)
        exch = exchange_from_datacenter(item)
        sym = symbol_from_em(code, 1 if exch == "SH" else (2 if exch == "BJ" else 0))
        if not sym:
            continue
        rows.append(
            {
                "symbol": sym,
                "trade_date": trade_date,
                "reason": str(item.get("EXPLANATION") or ""),
                "buy_amount": _to_float(item.get("BILLBOARD_BUY_AMT")),
                "sell_amount": _to_float(item.get("BILLBOARD_SELL_AMT")),
                "net_amount": _to_float(item.get("BILLBOARD_NET_AMT")),
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "trade_date", "reason"], keep="last")


def fetch_dragon_tiger(
    trade_date: date,
    *,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
) -> pl.DataFrame:
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    ds = trade_date.isoformat()
    try:
        raw = read_window(
            REPORT,
            COLUMNS,
            f"(TRADE_DATE='{ds}')",
            key=f"{DATASET}:{ds}",
            client=client,
            config=config,
            tiebreak=TIEBREAK,
        )
    finally:
        if owns:
            client.close()
    return parse(raw, trade_date)
