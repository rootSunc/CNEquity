"""``northbound_flows`` from EastMoney's 沪深港通资金历史 report ``RPT_MUTUAL_DEAL_HISTORY``.

The whole series is one query on the core source protocol, paged by
``eastmoney_dc.following``. The report rejects range predicates on
``TRADE_DATE`` (``InputMismatchException``), and equality would cost one
request per session, which the daily path cannot afford: the watermark stops
advancing once the source stops publishing, and the gap window then grows
without bound. Both northbound legs over the whole history are 5,122 rows,
about eleven pages (2026-11-28, live), so the series is read whole and sliced
locally. It has no ``SECUCODE``: it is sorted by ``TRADE_DATE`` then
``MUTUAL_TYPE``, which is unique, so a page boundary cannot repeat or drop a
row; the old query sorted by the date alone.

Rows with a null ``NET_DEAL_AMT`` are dropped rather than zero-filled: the
exchanges stopped publishing daily northbound net flow after
``NORTHBOUND_LAST_PUBLISHED``, and a zero would claim a flat session where no
figure exists.
"""

from __future__ import annotations

import logging
import math
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.capital import _em_datetime_to_date
from cnequity.adapters.eastmoney.common import _to_float
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient, rate_limit_if_unconfigured
from cnequity.config import Config
from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

DATASET = "northbound_flows"
REPORT = "RPT_MUTUAL_DEAL_HISTORY"
COLUMNS = "MUTUAL_TYPE,TRADE_DATE,NET_DEAL_AMT,BUY_AMT,SELL_AMT"
SORT_COLUMNS = "TRADE_DATE,MUTUAL_TYPE"
# The report carries all six MUTUAL_TYPE channels; only the two northbound
# legs belong in this dataset. 001 沪股通, 003 深股通. 005 (北向合计) is the sum
# of the two, so storing it would put a third row under a PK that means "one
# leg of one direction".
NORTHBOUND_CHANNELS = {"001": "SH", "003": "SZ"}
# Scale from the report's amount columns to the 元 the lake stores.
#
# Calibrated against ``HOLD_MARKET_CAP`` of the holdings report, which is
# plainly in 元 (2024-08-16, 北向合计: 1,910,745,742,832 = 1.91万亿, the
# published figure). The flow columns need their own scale:
#
#   2024-08-16  沪股通  BUY_AMT = 22080.14   NET_DEAL_AMT = -2568.22
#     ×1e6 → 买入 220.8亿, 净流出 25.7亿   (北向合计净流出 67.7亿)
#     ×1e4 → 买入 2.21亿,  净流出 0.26亿   — two orders below a session whose
#            northbound turnover ran past 900亿, so 万元 cannot be right.
#
# ``QUOTA_BALANCE`` agrees: 53786.23 ×1e6 = 537.9亿 against a 520亿 daily quota
# plus that day's net sell, where ×1e4 would leave 5.4亿 of a 520亿 quota.
AMOUNT_SCALE = 1_000_000.0
# 沪股通's first session. 深股通 opens 2016-12-05 and simply has no earlier rows.
NORTHBOUND_HISTORY_START = date(2014, 11, 17)
# The exchanges stopped publishing daily northbound net flow after this session;
# every row from 2024-08-19 on carries NET_DEAL_AMT = null. Kept as a named
# constant so the docs, the tests and the audit finding cite one date.
NORTHBOUND_LAST_PUBLISHED = date(2024, 8, 16)


def scaled_amount(value: float | None) -> float | None:
    if value is None:
        return None
    scaled = value * AMOUNT_SCALE
    return scaled if math.isfinite(scaled) else None


def read_series(client, config=None) -> list[dict]:
    """Every northbound row of the report, oldest first."""
    from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError

    rate_limit_if_unconfigured(client, config)
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(client)})
    request = eastmoney_dc.report_request(
        REPORT,
        COLUMNS,
        key=f"{DATASET}:series",
        filter_expr='(MUTUAL_TYPE in ("001","003"))',
        sort_columns=SORT_COLUMNS,
        sort_types="1,1",
    )
    pages, failure = eastmoney_dc.walk_kept(fetcher, request)
    if isinstance(failure, FetchError):
        eastmoney_dc.settle(client, [failure])
        raise EastMoneyDatacenterError(f"EastMoney {REPORT} failed: {failure}") from failure
    if failure is not None:
        raise failure
    return [item for page, body in pages for item in eastmoney_dc.records(page, body)]


def parse(raw: list[dict], start: date, end: date) -> pl.DataFrame:
    rows: list[dict] = []
    withheld = 0
    for item in raw:
        channel = NORTHBOUND_CHANNELS.get(str(item.get("MUTUAL_TYPE") or "").strip())
        if channel is None:
            continue
        row_date = _em_datetime_to_date(item.get("TRADE_DATE"))
        if row_date is None or not (start <= row_date <= end):
            continue
        # Read the raw value first because a missing amount is not a real zero.
        # From 2024-08-19 the column is null on every northbound row.
        net = item.get("NET_DEAL_AMT")
        net_buy = None if net in (None, "", "-") else scaled_amount(_to_float(net))
        if net_buy is None:
            withheld += 1
            continue
        rows.append(
            {
                "trade_date": row_date,
                "channel": channel,
                "net_buy": net_buy,
                "buy_amount": scaled_amount(_to_float(item.get("BUY_AMT"))),
                "sell_amount": scaled_amount(_to_float(item.get("SELL_AMT"))),
            }
        )
    if withheld:
        logger.info(
            "northbound_flows: %d row(s) in %s..%s carry no net amount "
            "(source stopped publishing after %s)",
            withheld,
            start.isoformat(),
            end.isoformat(),
            NORTHBOUND_LAST_PUBLISHED.isoformat(),
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["trade_date", "channel"], keep="last")


def fetch_northbound_flows_range(
    start: date,
    end: date,
    *,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
) -> pl.DataFrame:
    """Northbound 沪股通 / 深股通 daily flows over [*start*, *end*]."""
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        raw = read_series(client, config)
    finally:
        if owns:
            client.close()
    return parse(raw, start, end)
