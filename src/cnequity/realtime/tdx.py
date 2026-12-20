"""TDX batch quotes as a realtime source: 80 SH/SZ securities a packet, with five levels.

The packet and its parser are the ones the ``daily_bars`` tip already uses
(:mod:`cnequity.sources.tdx_quotes`); this reads every field a quote carries.

What the wire gives, checked against Sina and Tencent on 2026-12-18:

* prices as integers scaled by the security type (1/100 for stocks and
  indices, 1/1000 for funds); the order book as offsets from the last price,
  equal to Tencent's level for level;
* volumes in lots (odd lots truncated) and turnover as a float32-precision
  number (5,044,425,728 against 5,044,425,977 yuan) — the receipt says so;
* no date, and a ``server_time`` whose encoding is not known: eight digits
  for some codes, nine for others, and no one reading fits every row seen.
  ``quote_time`` stays null rather than guessed, so the core takes the
  session's date and cannot judge a TDX quote stale by its stamp.

No Beijing market: TDX quotes carry none, so BJ symbols go to the next source.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

import polars as pl

from cnequity.realtime._symbols import TDX_MARKETS, asset, positive, shares
from cnequity.sources import tdx, tdx_quotes
from equitylake_core.realtime import DEPTH_LEVELS, Session
from equitylake_core.source import Request

_ASSETS = frozenset({"stock", "b_stock", "fund", "index"})
_EXCHANGES = {market: exchange for exchange, market in TDX_MARKETS.items()}


class TdxQuoteSource:
    name = tdx.SOURCE
    capabilities = frozenset({"quote", "depth"})
    precision: Mapping[str, str] = {
        "volume": "lot",
        "amount": "float32",
        **{f"{side}_vol{level}": "lot" for side in ("bid", "ask") for level in range(1, 6)},
    }

    def covers(self, kind: str, symbol: str) -> bool:
        if kind != "quote":
            return False
        _code, _, exchange = symbol.partition(".")
        return exchange in TDX_MARKETS and asset(symbol) in _ASSETS

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        out = []
        for start in range(0, len(symbols), tdx_quotes.PER_REQUEST):
            batch = symbols[start : start + tdx_quotes.PER_REQUEST]
            pairs = []
            for symbol in batch:
                code, _, exchange = symbol.partition(".")
                pairs.append((TDX_MARKETS[exchange], code))
            request = tdx_quotes.request_for(pairs)
            out.append(replace(request, cells=tuple((kind, symbol) for symbol in batch)))
        return out

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        rows = [row for raw in tdx_quotes.records(request, body) if (row := quote_row(raw))]
        return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def quote_row(raw: Mapping[str, Any]) -> dict | None:
    """One quote in the contract's columns, or ``None`` for a code with no known price scale."""
    from cnequity.sources.tdx_protocol._wire.helper import get_security_coefficient

    exchange = _EXCHANGES.get(int(raw["market"]))
    if exchange is None:
        return None
    symbol = f"{raw['code']}.{exchange}"
    try:
        # A divisor, not the table's multiplier: 135060 / 100 is the double
        # 1350.6, while 135060 * 0.01 is not (see trade_ticks.price_divisor).
        divisor = round(1 / get_security_coefficient(raw["market"], raw["code"]))
    except (NotImplementedError, KeyError):
        return None

    def price(key: str) -> float | None:
        value = raw.get(key)
        return positive(value / divisor) if value is not None else None

    traded = (raw.get("open_raw") or 0) > 0
    index = asset(symbol) == "index"
    volume = shares(symbol, raw.get("vol"))
    amount = float(raw["amount"]) if raw.get("amount") is not None else None
    row: dict[str, Any] = {
        "symbol": symbol,
        # Before a first trade the wire's last price is 0; no price is not 0.
        "last": price("price_raw") if traded else None,
        "prev_close": price("last_close_raw"),
        "open": price("open_raw"),
        "high": price("high_raw"),
        "low": price("low_raw"),
        "volume": volume,
        "amount": amount,
        "avg_price": (amount / volume if traded and volume and amount and not index else None),
    }
    # An index has no order book; the wire still fills the levels (000300.SH
    # showed a bid of 132 at its last value on 2026-12-18).
    for level in range(1, DEPTH_LEVELS + 1):
        for side in ("bid", "ask"):
            lots = None if index else raw.get(f"{side}_vol{level}")
            quantity = shares(symbol, lots) if lots else None
            row[f"{side}{level}"] = price(f"{side}{level}_raw") if quantity else None
            row[f"{side}_vol{level}"] = quantity
    return row
