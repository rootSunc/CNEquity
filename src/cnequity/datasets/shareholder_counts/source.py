"""股东户数 (``RPT_F10_EH_HOLDERNUM``) from the EastMoney datacenter, on the core source protocol.

Not quarter-only, which is the whole reason this takes a window: companies
disclose 户数 at 旬末 and 月末 too — 2025-07-10 carries 894 rows, 2025-07-31
another 1,162, against 5,635 at the quarter-end. Sweeping quarter-ends
collects the least timely third of a signal whose value is its timeliness.

A backfill window is a calendar year, and since 2016 a year is more than the
datacenter's 100 pages (measured 2026-11-26: 2016 106 pages / 52,760 rows,
2025 133 / 66,221), so the window is re-anchored on ``SECUCODE``
(``datasets/eastmoney_windows``). A row without a disclosure date is dropped
rather than dated with a guess, and the count is logged.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.common import symbol_from_secucode
from cnequity.adapters.eastmoney.shareholders import (
    CHANGE_DATE,
    ShareholderCapture,
    ShareholderProgress,
    _em_date,
    _num,
    _range_filter,
    _rows_in_date_window,
)
from cnequity.datasets.eastmoney_windows import read_window

logger = logging.getLogger(__name__)

DATASET = "shareholder_counts"
REPORT = "RPT_F10_EH_HOLDERNUM"
COLUMNS = (
    "SECUCODE,END_DATE,HOLDER_TOTAL_NUM,TOTAL_NUM_RATIO,AVG_FREE_SHARES,AVG_HOLD_AMT,NOTICE_DATE"
)


def parse(raw: list[dict], label: str = "") -> pl.DataFrame:
    """``shareholder_counts`` rows from the report's raw rows."""
    rows: list[dict] = []
    for item in raw:
        symbol = symbol_from_secucode(item.get("SECUCODE"))
        count_date = _em_date(item.get("END_DATE"))
        if not symbol or count_date is None:
            continue
        rows.append(
            {
                "symbol": symbol,
                "count_date": count_date,
                "holder_count": _num(item.get("HOLDER_TOTAL_NUM")),
                "holder_count_change_pct": _num(item.get("TOTAL_NUM_RATIO")),
                "avg_float_shares": _num(item.get("AVG_FREE_SHARES")),
                "avg_holding_value": _num(item.get("AVG_HOLD_AMT")),
                "announce_date": _em_date(item.get("NOTICE_DATE")),
            }
        )
    undated = sum(row["announce_date"] is None for row in rows)
    if undated:
        logger.info(
            "shareholder_counts %s: dropping %d row(s) without a disclosure date", label, undated
        )
        rows = [row for row in rows if row["announce_date"] is not None]
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "count_date", "announce_date"], keep="last")


def fetch_shareholder_counts(
    start: date,
    end: date,
    *,
    by: str = CHANGE_DATE,
    client=None,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
) -> pl.DataFrame:
    """股东户数 in a date window.

    *by* windows on ``count_date`` (END_DATE, matching the partition column) or
    ``notice_date`` (NOTICE_DATE, for daily runs).
    """
    from cnequity.adapters.eastmoney.em_auth import EastMoneyClient

    column = "END_DATE" if by == CHANGE_DATE else "NOTICE_DATE"
    label = f"{start.isoformat()}..{end.isoformat()}"
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        raw = read_window(
            REPORT,
            COLUMNS,
            _range_filter(column, start, end),
            key=f"{DATASET}:{column.lower()}:{label}",
            client=client,
            config=config,
            archive_context=archive_context,
            progress=progress,
        )
        raw = _rows_in_date_window(raw, column, start, end)
    finally:
        if owns:
            client.close()
    return parse(raw, label)
