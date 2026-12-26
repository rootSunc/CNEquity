"""Tencent batch quotes (``qt.gtimg.cn``) as a realtime source: 400 codes a request.

Tencent is the source that fills the columns a lake would otherwise have to:
the exchange's price limits, turnover rate, volume ratio and market caps come
on every line, so a user with no lake still gets them. It covers Beijing.

Each line is ``v_sh600519="f0~f1~...";``, fields read by position (checked on
2026-12-18 against Sina and TDX for 600519.SH, 000001.SZ, 000300.SH,
159915.SZ, 920002.BJ and the delisted 000003.SZ):

======  ==========================  ====================================
field   meaning                     unit
======  ==========================  ====================================
1       name
3, 4    last, previous close
5       open
6       volume                      lots: 100 shares, 10 张 of a bond
                                    (an index: the vendors' number)
9-18    bid, bid volume × 5         volume in lots
19-28   ask, ask volume × 5         volume in lots
30      quote time                  ``YYYYMMDDHHMMSS``, Beijing time
31, 32  change, percent change
33, 34  high, low
35      ``last/volume/amount``      amount in yuan, exact
38      turnover rate               percent
40      ``D`` on a delisted code
44, 45  float, total market cap     100 million yuan, two decimals
47, 48  limit up, limit down        ``-1`` where there is none (an index)
49      volume ratio
51      average price
80      speed: price change over    percent
        the last five minutes
======  ==========================  ====================================

A request for 500 codes answered in full, 800 failed outright; 400 keeps a
margin. A code Tencent does not know is left out of the answer, or answered
``v_pv_none_match``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import polars as pl

from cnequity.realtime import tencent_series
from cnequity.realtime._symbols import asset, from_prefixed, number, positive, prefixed, shares
from cnequity.sources import tencent
from equitylake_core.realtime import DEPTH_LEVELS, Session
from equitylake_core.source import FetchError, Request

BATCH_SIZE = 400
_LINE = re.compile(r'^v_(?P<code>[a-z]{2}\d{6})="(?P<body>[^"]*)";?\s*$')
_NONE = re.compile(r'^v_pv_none_match="[^"]*";?\s*$')
_ASSETS = frozenset({"stock", "b_stock", "fund", "index", "convertible_bond"})
#: Fewer fields than this and a line is not a quote.
_FIELDS = 52
_HUNDRED_MILLION = 1e8
#: The field that holds ``speed``. On 2026-12-25 it was the ``speed`` of Tencent's own
#: ranking for 80 of 80 stocks, and best fits the change over five minute bars.
_SPEED = 80


#: What has a trade list: Shanghai and Shenzhen stocks, funds and convertible
#: bonds (see :mod:`.tencent_series`).
_TICK_ASSETS = frozenset({"stock", "b_stock", "fund", "convertible_bond"})


class TencentQuoteSource:
    """Quotes, minute lines (:mod:`.tencent_series`) and trade lists."""

    name = tencent.SOURCE
    capabilities = frozenset({"quote", "depth", "intraday", "ticks"})
    precision: Mapping[str, str] = {
        "volume": "lot",
        "float_mcap": "1e6",
        "total_mcap": "1e6",
        **{f"{side}_vol{level}": "lot" for side in ("bid", "ask") for level in range(1, 6)},
    }

    def covers(self, kind: str, symbol: str) -> bool:
        if kind == "ticks":
            return asset(symbol) in _TICK_ASSETS and not symbol.endswith(".BJ")
        return kind in ("quote", "intraday") and asset(symbol) in _ASSETS

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        if kind == "intraday":
            return [
                tencent_series.minute_request(self.name, symbol, prefixed(symbol), kind)
                for symbol in symbols
            ]
        if kind == "ticks":
            return [
                tencent_series.summary_request(self.name, symbol, prefixed(symbol), kind)
                for symbol in symbols
            ]
        out = []
        for start in range(0, len(symbols), BATCH_SIZE):
            batch = symbols[start : start + BATCH_SIZE]
            codes = [prefixed(symbol) for symbol in batch]
            out.append(
                Request(
                    tencent.SOURCE,
                    f"realtime_quotes:{codes[0]}+{len(codes)}",
                    tencent.QUOTE_URL + ",".join(codes),
                    archive=False,
                    cells=tuple((kind, symbol) for symbol in batch),
                )
            )
        return out

    def rest(
        self, kind: str, request: Request, body: bytes, options: Mapping[str, Any]
    ) -> list[Request]:
        """The pages of a trade list its summary names."""
        if kind != "ticks":
            return []
        return tencent_series.page_requests(request, body, options.get("last"))

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        if kind == "intraday":
            return tencent_series.parse_minutes(request, body)
        if kind == "ticks":
            return tencent_series.parse_page(request, body)
        rows = []
        seen = 0
        for raw in body.decode("gb18030", errors="replace").splitlines():
            line = raw.strip()
            if not line or _NONE.match(line):
                seen += bool(line)
                continue
            match = _LINE.match(line)
            if match is None:
                raise FetchError(request, f"unexpected Tencent quote line: {line[:80]!r}")
            seen += 1
            fields = match.group("body").split("~")
            if len(fields) >= _FIELDS:
                rows.append(quote_row(from_prefixed(match.group("code")), fields))
        if body.strip() and not seen:
            raise FetchError(request, "the Tencent answer holds no quote line")
        return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def quote_row(symbol: str, fields: list[str]) -> dict:
    """One Tencent line in the contract's columns."""

    def at(position: int) -> float | None:
        return number(fields[position])

    kind = asset(symbol)
    index = kind == "index"
    # Field 38 of a bond line is not a turnover rate (962.06 for 111012.SH on
    # 2026-12-18, which traded 9.8 million 张); a bond has no market cap.
    equity = kind not in ("index", "convertible_bond")
    open_ = positive(at(5))
    turnover = fields[35].split("/")
    amount = number(turnover[2]) if len(turnover) == 3 else None

    def caps(position: int) -> float | None:
        value = positive(at(position))
        # Sent to 0.01 of 100 million yuan: whole yuan is already more than it says.
        return round(value * _HUNDRED_MILLION) if value is not None and equity else None

    row: dict[str, Any] = {
        "symbol": symbol,
        "name": fields[1] or None,
        # No open, no trade this session: the line's "last" repeats the close.
        "last": positive(at(3)) if open_ else None,
        "prev_close": positive(at(4)),
        "open": open_,
        "high": positive(at(33)),
        "low": positive(at(34)),
        "change": at(31) if open_ else None,
        "pct_change": at(32) if open_ else None,
        "avg_price": positive(at(51)) if open_ and not index else None,
        "volume": shares(symbol, at(6)),
        "amount": amount,
        "limit_up": None if index else positive(at(47)),
        "limit_down": None if index else positive(at(48)),
        "turnover_rate": at(38) if equity else None,
        "volume_ratio": at(49),
        "float_mcap": caps(44),
        "total_mcap": caps(45),
        "quote_time": _stamp(fields[30]),
        "session_date": stamp.date() if (stamp := _stamp(fields[30])) else None,
        "status": "delisted" if fields[40] == "D" else None,
        "speed": at(_SPEED) if open_ and len(fields) > _SPEED else None,
    }
    for level in range(1, DEPTH_LEVELS + 1):
        for side, first in (("bid", 9), ("ask", 19)):
            position = first + 2 * (level - 1)
            lots = at(position + 1)
            row[f"{side}{level}"] = positive(at(position)) if lots else None
            row[f"{side}_vol{level}"] = shares(symbol, lots) if lots else None
    return row


def _stamp(text: str) -> datetime | None:
    try:
        return datetime.strptime(text, "%Y%m%d%H%M%S")
    except ValueError:
        return None
