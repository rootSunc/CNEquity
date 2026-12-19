"""Realtime A-share quotes: ``cne.quote``, ``market``, ``watch``, ``intraday``, ``ticks``, ``bars``,
and futures quotes (``futures_quote``, ``futures_market``, ``futures_watch``, :mod:`.futures`) (:mod:`.api`).

Built on the core's realtime interface (:mod:`equitylake_core.realtime`):
three sources (:mod:`.tencent`, :mod:`.sina`, :mod:`.tdx`, preferred in that
order, :mod:`.sources`) and the A-share market (:mod:`.market`). Nothing here
writes to the lake.
"""

from cnequity.realtime.api import (
    Client,
    bars,
    futures_market,
    futures_market_with_receipt,
    futures_quote,
    futures_quote_with_receipt,
    futures_watch,
    intraday,
    intraday_with_receipt,
    market,
    market_with_receipt,
    quote,
    quote_with_receipt,
    ticks,
    ticks_with_receipt,
    watch,
)
from cnequity.realtime.api import (
    bars as load_bars,
)
from equitylake_core.realtime import (
    Limits,
    RealtimeLimitError,
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    UnknownSymbol,
)

__all__ = [
    "Client",
    "Limits",
    "RealtimeLimitError",
    "RealtimeReceipt",
    "RealtimeResult",
    "RealtimeUnavailable",
    "Session",
    "UnknownSymbol",
    "bars",
    "load_bars",
    "futures_market",
    "futures_market_with_receipt",
    "futures_quote",
    "futures_quote_with_receipt",
    "futures_watch",
    "intraday",
    "intraday_with_receipt",
    "market",
    "market_with_receipt",
    "quote",
    "quote_with_receipt",
    "ticks",
    "ticks_with_receipt",
    "watch",
]
