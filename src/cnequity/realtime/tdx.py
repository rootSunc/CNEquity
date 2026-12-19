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

**Trades** (``ticks``): the same-session transaction command, up to 1,800
trades a packet, the newest packet first (offset 0) and oldest first within
it. Checked against Tencent's list for 900901.SH on 2026-12-18: the same 121
trades, prices and lots, but stamped to the minute only, and direction ``0``
is a buy, ``1`` a sell; ``2`` marked the 15:00 closing auction, read as
neutral. No amount comes with a trade, so it stays null. No trade list for
indices. Trades after 15:00 (the after-hours session) are left out.

No minute line: the minute-line command (``0x051d``) answers here in a layout
that does not match the one tdxpy decodes, and Tencent's line is used.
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

_ASSETS = frozenset({"stock", "b_stock", "fund", "index", "convertible_bond"})
_EXCHANGES = {market: exchange for exchange, market in TDX_MARKETS.items()}


#: Trades a transaction packet holds at most.
TICKS_PER_PACKET = 1800
_TICK_ASSETS = frozenset({"stock", "b_stock", "fund", "convertible_bond"})
_TICK_SIDES = {0: "buy", 1: "sell"}
_LAST_MINUTE = "15:00"


class TdxQuoteSource:
    name = tdx.SOURCE
    capabilities = frozenset({"quote", "depth", "ticks"})
    #: Trade packets run newest first (see the module docstring).
    pages_newest_first = True
    precision: Mapping[str, str] = {
        "time": "minute",
        "volume": "lot",
        "amount": "float32",
        **{f"{side}_vol{level}": "lot" for side in ("bid", "ask") for level in range(1, 6)},
    }

    def covers(self, kind: str, symbol: str) -> bool:
        _code, _, exchange = symbol.partition(".")
        if exchange not in TDX_MARKETS:
            return False
        if kind == "ticks":
            return asset(symbol) in _TICK_ASSETS
        return kind == "quote" and asset(symbol) in _ASSETS

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        if kind == "ticks":
            return [tick_request(symbol, 0, kind) for symbol in symbols]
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

    def following(
        self, kind: str, request: Request, body: bytes, earlier: list[bytes]
    ) -> Request | None:
        """The next, older packet while the last one came back full."""
        if kind != "ticks" or len(tick_records(request, body)) < TICKS_PER_PACKET:
            return None
        ((_kind, symbol),) = request.cells
        return tick_request(symbol, (len(earlier) + 1) * TICKS_PER_PACKET, kind)

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        if kind == "ticks":
            ((_kind, symbol),) = request.cells
            rows = tick_rows(symbol, tick_records(request, body), session.date)
            return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()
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

    places = _places(symbol)

    def price(key: str) -> float | None:
        value = raw.get(key)
        return positive(round(value / divisor, places)) if value is not None else None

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


def _places(symbol: str) -> int:
    """Decimals a price of *symbol* has: a bond's wire carries a fourth digit the
    exchange's 0.001 tick does not (721.4781 for 111012.SH's bid, 721.478 on
    Tencent and Sina, 2026-12-18); others keep the division's own digits."""
    return 3 if asset(symbol) == "convertible_bond" else 6


def tick_request(symbol: str, start: int, kind: str = "ticks") -> Request:
    """The transaction packet for *symbol*'s trades, *start* trades back from the newest."""
    import struct

    code, _, exchange = symbol.partition(".")
    packet = bytearray.fromhex("0c 17 08 01 01 01 0e 00 0e 00 c5 0f")
    packet.extend(
        struct.pack("<H6sHH", TDX_MARKETS[exchange], code.encode(), start, TICKS_PER_PACKET)
    )
    return Request(
        tdx.SOURCE,
        f"realtime_ticks:{symbol}:{start}",
        f"tdx://ticks/{symbol}?start={start}",
        archive=False,
        cells=((kind, symbol),),
        body=bytes(packet),
    )


def tick_records(request: Request, frame: bytes) -> list[dict]:
    """The trades a response *frame* holds; :class:`FetchError` if it cannot be read."""
    import struct

    from cnequity.sources.tdx_protocol._wire.parser.std.get_transaction_data import (
        GetTransactionDataCmd,
    )
    from equitylake_core.source import FetchError

    body = tdx.body_of(request, frame)
    try:
        return list(GetTransactionDataCmd(None).parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        raise FetchError(request, f"unreadable TDX trades body: {exc}") from None


def tick_rows(symbol: str, records: list[dict], day) -> list[dict]:
    """*records* in the tick contract's columns, stamped on *day* to the minute."""
    from cnequity.sources.tdx_protocol._wire.helper import get_security_coefficient

    code, _, exchange = symbol.partition(".")
    try:
        divisor = round(1 / get_security_coefficient(TDX_MARKETS[exchange], code))
    except (NotImplementedError, KeyError):
        return []
    rows = []
    for raw in records:
        if raw["time"] > _LAST_MINUTE:
            continue
        rows.append(
            {
                "symbol": symbol,
                "time": f"{day.isoformat()}T{raw['time']}:00",
                "price": positive(round(raw["price_raw"] / divisor, _places(symbol))),
                "volume": shares(symbol, raw["vol"]),
                "side": _TICK_SIDES.get(int(raw["direction"]), "neutral"),
            }
        )
    return rows
