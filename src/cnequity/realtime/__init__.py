"""Realtime A-share quotes: ``cne.quote``, ``market``, ``watch``, ``intraday``, ``ticks``, ``bars``,
and futures quotes (``futures_quote``, ``futures_market``, ``futures_watch``, :mod:`.futures`) (:mod:`.api`);
their asyncio forms (``aquote``, ``awatch``... and ``AsyncClient``, :mod:`.aio`).

``sectors`` ranks the sectors (:mod:`.sector_ranking`) and ``limit_pool`` lists the
stocks at their price limits (:mod:`.price_limit_pool`).

Built on the core's realtime interface (:mod:`equitylake_core.realtime`):
three sources (:mod:`.tencent`, :mod:`.sina`, :mod:`.tdx`, preferred in that
order, :mod:`.sources`) and the A-share market (:mod:`.market`). Nothing here
writes to the lake.
"""

from cnequity.realtime.aio import (
    AsyncClient,
    abars,
    afutures_market,
    afutures_quote,
    afutures_watch,
    aintraday,
    alimit_pool,
    amarket,
    amovers,
    aquote,
    asectors,
    aticks,
    awatch,
)
from cnequity.realtime.api import (
    Client,
    bars,
    futures_market,
    futures_market_with_receipt,
    futures_quote,
    futures_quote_with_receipt,
    futures_watch,
    futures_watch_with_receipt,
    intraday,
    intraday_with_receipt,
    limit_pool,
    limit_pool_with_receipt,
    market,
    market_with_receipt,
    movers,
    movers_with_receipt,
    quote,
    quote_with_receipt,
    sectors,
    sectors_with_receipt,
    ticks,
    ticks_with_receipt,
    watch,
    watch_with_receipt,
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
    "AsyncClient",
    "Client",
    "Limits",
    "RealtimeLimitError",
    "RealtimeReceipt",
    "RealtimeResult",
    "RealtimeUnavailable",
    "Session",
    "UnknownSymbol",
    "abars",
    "afutures_market",
    "afutures_quote",
    "afutures_watch",
    "aintraday",
    "alimit_pool",
    "amarket",
    "amovers",
    "aquote",
    "asectors",
    "aticks",
    "awatch",
    "bars",
    "load_bars",
    "futures_market",
    "futures_market_with_receipt",
    "futures_quote",
    "futures_quote_with_receipt",
    "futures_watch",
    "futures_watch_with_receipt",
    "intraday",
    "intraday_with_receipt",
    "limit_pool",
    "limit_pool_with_receipt",
    "market",
    "market_with_receipt",
    "movers",
    "movers_with_receipt",
    "quote",
    "quote_with_receipt",
    "sectors",
    "sectors_with_receipt",
    "ticks",
    "ticks_with_receipt",
    "watch",
    "watch_with_receipt",
]
