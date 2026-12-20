"""Realtime A-share quotes: ``cne.quote``, ``market``, ``watch``, ``intraday``, ``ticks``, ``bars`` (:mod:`.api`).

Built on the core's realtime interface (:mod:`equitylake_core.realtime`):
three sources (:mod:`.tencent`, :mod:`.sina`, :mod:`.tdx`, preferred in that
order, :mod:`.sources`) and the A-share market (:mod:`.market`). Nothing here
writes to the lake.
"""

from cnequity.realtime.api import (
    Client,
    bars,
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
