"""``block_trades`` from EastMoney's 大宗交易 report ``RPT_BLOCKTRADE_STA``.

One session per query on the core source protocol
(``eastmoney_windows.read_window``), sorted by ``SECUCODE``. The report is a
per-security daily summary, one row per code (59, 25 and 29 rows on
2026-11-27, 2025-04-07 and 2015-07-08, live), so the code alone orders it and
a session is one page. The exchange disclosures stay the fallback
(``steps.capital``).
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.capital import _rows_for_report_date
from cnequity.adapters.eastmoney.common import _to_float, exchange_from_datacenter, symbol_from_em
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import read_window

DATASET = "block_trades"
REPORT = "RPT_BLOCKTRADE_STA"
COLUMNS = "SECUCODE,SECURITY_CODE,TRADE_DATE,VOLUME,DEAL_AMT,AVERAGE_PRICE,PREMIUM_RATIO"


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
                "price": _to_float(item.get("AVERAGE_PRICE")),
                "volume": _to_float(item.get("VOLUME")),
                "amount": _to_float(item.get("DEAL_AMT")),
                "premium_ratio": _to_float(item.get("PREMIUM_RATIO")),
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(
        subset=["symbol", "trade_date", "price", "volume"], keep="last"
    )


def fetch_block_trades(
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
        )
    finally:
        if owns:
            client.close()
    return parse(raw, trade_date)
