"""股本结构变动 (``RPT_F10_EH_EQUITY``) from the EastMoney datacenter, on the core source protocol.

``END_DATE`` on this report is the date the share count *changed*, not a report
period: 600519 has 16 rows in its entire history, dated things like 2015-07-17
(送股上市) and 2025-09-01 (回购). Sweeping quarter-ends therefore collects only
the changes that happen to fall on one — 2,446 rows on 2025-06-30 against ~50
a day for ordinary dates, which looks plausible right up until you notice the
rest is missing. So the report is swept by date window, market-wide with a
filter, never per symbol.

One window is one paged query (``sources.eastmoney_dc``), sorted by
``SECUCODE`` and re-anchored on it past the datacenter's 100-page cap
(``walk_anchored``). The largest backfill window, a calendar year, measured
66 pages (2016: 32,730 rows; 2017: 32,582), so today one stretch reads it. How a window that fails part way is handled
is ``datasets/eastmoney_windows``.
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
from cnequity.datasets.eastmoney_windows import (  # noqa: F401 — ATTEMPTS for tests
    ATTEMPTS,
    read_window,
)

logger = logging.getLogger(__name__)

DATASET = "share_structure"
REPORT = "RPT_F10_EH_EQUITY"
COLUMNS = (
    "SECUCODE,END_DATE,TOTAL_SHARES,LIMITED_SHARES,UNLIMITED_SHARES,"
    "LISTED_A_SHARES,FREELIQCI_SHARES,CHANGE_REASON,NOTICE_DATE"
)


def window_filter(column: str, start: date, end: date, symbols: list[str] | None = None):
    """The filter and request key of the changes whose *column* falls in [*start*, *end*]."""
    filter_expr = _range_filter(column, start, end)
    label = f"{column.lower()}:{start.isoformat()}..{end.isoformat()}"
    if symbols:
        # A targeted refresh after the audit names a stale share count.
        named = sorted(set(symbols))
        quoted = ",".join(f'"{symbol}"' for symbol in named)
        filter_expr += f"(SECUCODE in ({quoted}))"
        label += ":symbols=" + ",".join(named)
    return filter_expr, f"{DATASET}:{label}"


def parse(raw: list[dict]) -> pl.DataFrame:
    """``share_structure`` rows from the report's raw rows."""
    rows: list[dict] = []
    for item in raw:
        symbol = symbol_from_secucode(item.get("SECUCODE"))
        change_date = _em_date(item.get("END_DATE"))
        if not symbol or change_date is None:
            continue
        rows.append(
            {
                "symbol": symbol,
                "change_date": change_date,
                "total_shares": _num(item.get("TOTAL_SHARES")),
                "float_shares": _num(item.get("UNLIMITED_SHARES")),
                "restricted_shares": _num(item.get("LIMITED_SHARES")),
                "float_a_shares": _num(item.get("LISTED_A_SHARES")),
                "free_float_shares": _num(item.get("FREELIQCI_SHARES")),
                "change_reason": str(item.get("CHANGE_REASON") or "") or None,
                "announce_date": _em_date(item.get("NOTICE_DATE")),
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "change_date", "announce_date"], keep="last")


def fetch_share_structure(
    start: date,
    end: date,
    *,
    by: str = CHANGE_DATE,
    client=None,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
    symbols: list[str] | None = None,
) -> pl.DataFrame:
    """股本结构变动 in a date window, optionally for named securities only.

    *by* picks which date the window applies to. ``change_date`` (END_DATE)
    matches the partition column, so a backfill window writes exactly the
    partitions it names. ``notice_date`` is for daily runs, where the question
    is "what was newly disclosed", and a change that took effect weeks ago can
    be announced today.
    """
    from cnequity.adapters.eastmoney.em_auth import EastMoneyClient

    column = "END_DATE" if by == CHANGE_DATE else "NOTICE_DATE"
    filter_expr, key = window_filter(column, start, end, symbols)
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        raw = read_window(
            REPORT,
            COLUMNS,
            filter_expr,
            key=key,
            client=client,
            config=config,
            archive_context=archive_context,
            progress=progress,
        )
        raw = _rows_in_date_window(raw, column, start, end)
    finally:
        if owns:
            client.close()
    return parse(raw)
