"""Sina batch quotes (``hq.sinajs.cn``) as a realtime source: 800 codes a request.

The line reader is the one the ``daily_bars`` peer uses
(:func:`cnequity.datasets.daily_bars.sina.quote_lines`), so the two cannot
read a line differently. Sina is the exact source of the three: volume in
shares, odd lots included (3,347,004 for 600519.SH on 2026-12-18, where TDX and
Tencent say 33,470 lots), turnover to the fen, and a date and time on every
line. It covers Beijing, which TDX does not.

Each line: name, open, previous close, last, high, low, bid, ask, volume,
amount, five (bid volume, bid) pairs, five (ask volume, ask) pairs, date,
time, status. The status is ``00`` on a normal line and on a suspended one
alike, so it says nothing; ``-3`` was seen on a delisted code (000003.SZ,
which Tencent marks ``D`` on the same day) and is read as delisted.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from typing import Any

import polars as pl

from cnequity.datasets.daily_bars.sina import SinaQuotesError, quote_lines
from cnequity.realtime._symbols import asset, number, positive, prefixed
from cnequity.sources import sina
from equitylake_core.realtime import DEPTH_LEVELS, Session
from equitylake_core.source import FetchError, Request

QUOTE_URL = "https://hq.sinajs.cn/list="
#: Codes per request; 800 measured to answer in full (2026-11-24).
BATCH_SIZE = 800
#: The headers the host wants; without the referer it refuses.
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}
_ASSETS = frozenset({"stock", "b_stock", "fund", "index", "convertible_bond"})
_STATUS = {"-3": "delisted"}


class SinaQuoteSource:
    name = sina.SOURCE
    capabilities = frozenset({"quote", "depth"})
    precision: Mapping[str, str] = {}

    def covers(self, kind: str, symbol: str) -> bool:
        return kind == "quote" and asset(symbol) in _ASSETS

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        out = []
        for start in range(0, len(symbols), BATCH_SIZE):
            batch = symbols[start : start + BATCH_SIZE]
            codes = [prefixed(symbol) for symbol in batch]
            out.append(
                Request(
                    sina.SOURCE,
                    f"realtime_quotes:{codes[0]}+{len(codes)}",
                    QUOTE_URL + ",".join(codes),
                    archive=False,
                    cells=tuple((kind, symbol) for symbol in batch),
                )
            )
        return out

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        try:
            rows = quote_rows(body.decode("gb18030", errors="replace"))
        except SinaQuotesError as exc:
            raise FetchError(request, str(exc)) from None
        return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def quote_rows(text: str) -> list[dict]:
    """The rows of a Sina answer; raises :class:`SinaQuotesError` when it is not one."""
    return [quote_row(symbol, fields) for symbol, fields in quote_lines(text)]


def quote_row(symbol: str, fields: list[str]) -> dict:
    """One Sina line in the contract's columns."""
    open_ = positive(number(fields[1]))
    volume = number(fields[8])
    amount = number(fields[9])
    index = asset(symbol) == "index"
    row: dict[str, Any] = {
        "symbol": symbol,
        "name": fields[0] or None,
        # A line with no open has not traded that session: its "last" is the
        # previous close repeated, not a price.
        "last": positive(number(fields[3])) if open_ else None,
        "prev_close": positive(number(fields[2])),
        "open": open_,
        "high": positive(number(fields[4])),
        "low": positive(number(fields[5])),
        "volume": int(volume) if volume is not None else None,
        "amount": amount,
        "avg_price": amount / volume if open_ and volume and amount and not index else None,
        "session_date": _date(fields[30]),
        "quote_time": _stamp(fields[30], fields[31]),
        "status": _STATUS.get(fields[32]) if len(fields) > 32 else None,
    }
    for level in range(1, DEPTH_LEVELS + 1):
        for side, first in (("bid", 10), ("ask", 20)):
            at = first + 2 * (level - 1)
            quantity = number(fields[at])
            row[f"{side}{level}"] = positive(number(fields[at + 1])) if quantity else None
            row[f"{side}_vol{level}"] = int(quantity) if quantity else None
    return row


def _date(text: str) -> date | None:
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _stamp(day: str, clock: str) -> datetime | None:
    on = _date(day)
    try:
        at = time.fromisoformat(clock)
    except ValueError:
        return None
    return datetime.combine(on, at) if on else None
