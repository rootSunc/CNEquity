"""The EastMoney fund peer the fund-volume repair checks SSE day K-lines against.

The SSE day K-line itself (URL, parsing, fetch) is ``datasets/daily_bars/exchange_history``;
it is re-exported here for the repair.
"""

import json
import math
from datetime import datetime

import polars as pl

from cnequity.datasets.daily_bars.exchange_history import (  # noqa: F401 — re-exported
    PARAMS,
    SZ_URL_ROOT,
    URL_ROOT,
    fund_dayk_url,
    parse_sse_dayk,
    parse_sse_fund_dayk,
)

PEER_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"


def fund_peer_params(symbol, start, end):
    fund_dayk_url(symbol)
    code, exchange = symbol.split(".")
    return {
        "secid": f"{'1' if exchange == 'SH' else '0'}.{code}",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        "klt": "101",
        "fqt": "0",
        "beg": start.strftime("%Y%m%d"),
        "end": end.strftime("%Y%m%d"),
    }


def parse_fund_peer(payload, symbol):
    """Read peer OHLC/amount only; whole-lot quantity cannot prove odd shares."""
    fund_dayk_url(symbol)
    code, exchange = symbol.split(".")
    response = json.loads(payload)
    data = response.get("data") if isinstance(response, dict) else None
    if (
        not isinstance(data, dict)
        or data.get("code") != code
        or data.get("market") != (1 if exchange == "SH" else 0)
        or not isinstance(data.get("klines"), list)
    ):
        raise ValueError("fund peer identity or daily bars differ")
    rows, seen = [], set()
    for line in data["klines"]:
        parts = str(line).split(",")
        if len(parts) != 11:
            raise ValueError("fund peer field shape differs")
        day = datetime.strptime(parts[0], "%Y-%m-%d").date()
        if day in seen:
            raise ValueError("fund peer repeats a trading session")
        seen.add(day)
        open_, close, high, low, amount = map(float, [*parts[1:5], parts[6]])
        if not all(math.isfinite(v) and v > 0 for v in (open_, close, high, low, amount)):
            continue
        if not low <= min(open_, close) <= max(open_, close) <= high:
            raise ValueError("fund peer prices are inconsistent")
        rows.append(
            dict(
                symbol=symbol,
                trade_date=day,
                open=open_,
                high=high,
                low=low,
                close=close,
                amount=amount,
            )
        )
    return pl.DataFrame(
        rows,
        schema={
            "symbol": pl.String,
            "trade_date": pl.Date,
            **dict.fromkeys(("open", "high", "low", "close", "amount"), pl.Float64),
        },
    )
