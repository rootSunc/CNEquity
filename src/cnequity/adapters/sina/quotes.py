"""Sina's batch quote endpoint as a same-day, whole-market daily bar.

``hq.sinajs.cn/list=sh600519,sz000001,...`` answers 800 codes in one request
(measured 2026-11-24: 800 asked, 800 answered, about one second). After the
close each line is that session's final bar: open, high, low, last price (the
close), volume in shares and amount in yuan, stamped with the quote's date.
It is a different vendor from TDX and from the exchanges, which publish most
of a session's first-published rows, so it serves as the independent peer the
``daily_bars`` revision gate compares against. On 2026-11-24 its values for
600519.SH, 000001.SZ and 920001.BJ equalled the lake's; TDX live quotes round
volume to hundreds of shares, well inside the gate's tolerance.

A line whose date is not the requested session (a suspended code keeps its
last trading day) or whose volume is zero says nothing about that session and
is dropped.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from datetime import date

import httpx
import polars as pl

from cnequity.adapters.sina.adj_factors import to_sina_symbol
from cnequity.domain.http_policy import record_http_response
from cnequity.domain.rate_limit import source_request

logger = logging.getLogger(__name__)

__all__ = ["fetch_daily_bars_sina_quotes", "parse_quote_lines", "SinaQuotesError"]

_URL = "https://hq.sinajs.cn/list="
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}
#: Codes per request; 800 measured to answer in full with a ~7 KB URL.
BATCH_SIZE = 800
_LINE = re.compile(r'^var hq_str_(?P<code>[a-z]{2}\d{6})="(?P<body>[^"]*)";?\s*$')
_SUFFIX = {"sh": "SH", "sz": "SZ", "bj": "BJ"}
_SCHEMA = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
}


class SinaQuotesError(RuntimeError):
    """A response that is not Sina's quote format."""


def _number(text: str) -> float | None:
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if value == value else None


def parse_quote_lines(text: str, trade_date: date) -> list[dict]:
    """Rows for *trade_date* from a ``hq.sinajs.cn`` response body.

    Fields: name, open, prev_close, last, high, low, bid, ask, volume (shares),
    amount (yuan), five bid and five ask levels, date, time, ...
    """
    rows: list[dict] = []
    seen = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        match = _LINE.match(line)
        if match is None:
            raise SinaQuotesError(f"unexpected Sina quote line: {line[:80]!r}")
        seen += 1
        fields = match.group("body").split(",")
        if len(fields) < 32:
            continue  # an unknown or retired code answers with an empty string
        try:
            quoted = date.fromisoformat(fields[30])
        except ValueError:
            continue
        open_, last, high, low = (_number(fields[i]) for i in (1, 3, 4, 5))
        volume, amount = _number(fields[8]), _number(fields[9])
        if quoted != trade_date or not volume or None in (open_, last, high, low):
            continue
        code = match.group("code")
        rows.append(
            {
                "symbol": f"{code[2:]}.{_SUFFIX[code[:2]]}",
                "trade_date": quoted,
                "open": open_,
                "high": high,
                "low": low,
                "close": last,
                "volume": int(volume),
                "amount": amount,
            }
        )
    if text.strip() and not seen:
        raise SinaQuotesError("Sina quote response has no quote lines")
    return rows


def fetch_daily_bars_sina_quotes(
    trade_date: date,
    symbols: Iterable[str],
    *,
    config=None,
    client: httpx.Client | None = None,
) -> pl.DataFrame:
    """*trade_date*'s bar for each of *symbols* that traded that session."""
    codes = sorted({to_sina_symbol(symbol) for symbol in symbols})
    owns = client is None
    if client is None:
        client = httpx.Client(timeout=30.0)
    rows: list[dict] = []
    try:
        for start in range(0, len(codes), BATCH_SIZE):
            batch = codes[start : start + BATCH_SIZE]
            with source_request(config, "sina"):
                response = client.get(_URL + ",".join(batch), headers=_HEADERS)
                record_http_response(config, "sina", response)
            response.raise_for_status()
            text = response.content.decode("gb18030", errors="replace")
            rows.extend(parse_quote_lines(text, trade_date))
    finally:
        if owns:
            client.close()
    return pl.DataFrame(rows, schema=_SCHEMA)
