"""Realtime quotes for asyncio: ``await cne.aquote(...)``, ``async for frame in cne.awatch(...)``.

    import asyncio
    import cnequity as cne

    async def main():
        quotes, futures = await asyncio.gather(
            cne.aquote(["600519", "000001"]),
            cne.afutures_quote(["rb2705", "IF2701"]),
        )
        async for frame in cne.awatch(["600519"], interval=3, rounds=5):
            print(frame)

    asyncio.run(main())

Each call runs the synchronous client in a worker thread
(:func:`asyncio.to_thread`): the vendors are reached over blocking sockets
(TDX's protocol, Sina's and Tencent's HTTP under one shared pacing), and the
client is safe to share between threads, so concurrent calls overlap their
waits without a second set of connections or a second pacing budget. A watch
holds one worker thread while it runs; cancelling it stops at the end of the
round in progress.

:class:`AsyncClient` mirrors :class:`cnequity.realtime.Client` method for
method; the module functions share one per lake and output, as the
synchronous ones do.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from datetime import date, datetime
from typing import Any

from cnequity.realtime.api import ORDER, Client, Frame, Symbols, _shared_client
from equitylake_core.realtime import Limits, RealtimeResult

__all__ = [
    "AsyncClient",
    "abars",
    "afutures_intraday",
    "afutures_market",
    "afutures_params",
    "afutures_cost",
    "afutures_quote",
    "afutures_watch",
    "aintraday",
    "alimit_pool",
    "amarket",
    "amovers",
    "aoption_chain",
    "aoptions_quote",
    "aquote",
    "asectors",
    "aticks",
    "awatch",
]

_DONE = object()


async def _run(call: Callable[..., Any], *args, **kwargs) -> Any:
    return await asyncio.to_thread(functools.partial(call, *args, **kwargs))


async def _rounds(frames: Iterator[Any] | None) -> AsyncIterator[Any]:
    """*frames* (a synchronous watch) one round at a time, each waited for in a thread."""
    if frames is None:
        return
    try:
        while True:
            frame = await asyncio.to_thread(next, frames, _DONE)
            if frame is _DONE:
                return
            yield frame
    finally:
        try:
            frames.close()  # type: ignore[attr-defined]
        except ValueError:
            pass  # still inside a round in its thread: it ends when that round does


class AsyncClient:
    """:class:`cnequity.realtime.Client` for asyncio; ``async with`` it, or ``await aclose()``."""

    def __init__(
        self,
        config=None,
        *,
        sources: Sequence[str] = ORDER,
        limits: Limits | None = None,
        output: str = "polars",
    ):
        self.sync = Client(config, sources=sources, limits=limits, output=output)

    async def quote(self, symbols: Symbols, *, depth: bool = False, source: str = "auto") -> Frame:
        return await _run(self.sync.quote, symbols, depth=depth, source=source)

    async def quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False, source: str = "auto"
    ) -> RealtimeResult:
        return await _run(self.sync.quote_with_receipt, symbols, depth=depth, source=source)

    async def market(self, **options) -> Frame:
        """See :meth:`Client.market` for *options* (board, sort, descending, top, where...)."""
        return await _run(self.sync.market, **options)

    async def market_with_receipt(self, **options) -> RealtimeResult:
        return await _run(self.sync.market_with_receipt, **options)

    async def sectors(self, kind: str = "industry", **options) -> Frame:
        """See :meth:`Client.sectors` for *options* (sort, descending, top, where)."""
        return await _run(self.sync.sectors, kind, **options)

    async def sectors_with_receipt(self, kind: str = "industry", **options) -> RealtimeResult:
        return await _run(self.sync.sectors_with_receipt, kind, **options)

    async def limit_pool(self, state: str = "up", **options) -> Frame:
        """See :meth:`Client.limit_pool` for *options* (board, top)."""
        return await _run(self.sync.limit_pool, state, **options)

    async def limit_pool_with_receipt(self, state: str = "up", **options) -> RealtimeResult:
        return await _run(self.sync.limit_pool_with_receipt, state, **options)

    async def movers(self, window: float = 300, **options) -> Frame:
        """See :meth:`Client.movers` for *options* (board, sort, descending, top, where, wait)."""
        return await _run(self.sync.movers, window, **options)

    async def movers_with_receipt(self, window: float = 300, **options) -> RealtimeResult:
        return await _run(self.sync.movers_with_receipt, window, **options)

    async def intraday(self, symbol: str, *, every: int = 1, source: str = "auto") -> Frame:
        return await _run(self.sync.intraday, symbol, every=every, source=source)

    async def intraday_with_receipt(
        self, symbol: str, *, every: int = 1, source: str = "auto"
    ) -> RealtimeResult:
        return await _run(self.sync.intraday_with_receipt, symbol, every=every, source=source)

    async def ticks(self, symbol: str, *, last: int | None = None, source: str = "auto") -> Frame:
        return await _run(self.sync.ticks, symbol, last=last, source=source)

    async def ticks_with_receipt(
        self, symbol: str, *, last: int | None = None, source: str = "auto"
    ) -> RealtimeResult:
        return await _run(self.sync.ticks_with_receipt, symbol, last=last, source=source)

    async def bars(self, symbols: Symbols, **options) -> Frame:
        """See :meth:`Client.bars` for *options* (start, end, adjust, include_now, freq)."""
        return await _run(self.sync.bars, symbols, **options)

    async def futures_params(self, symbols: Symbols | None = None, **options) -> Frame:
        return await _run(self.sync.futures_params, symbols, **options)

    async def futures_params_with_receipt(
        self, symbols: Symbols | None = None, **options
    ) -> RealtimeResult:
        return await _run(self.sync.futures_params_with_receipt, symbols, **options)

    async def futures_cost(self, symbols: Symbols | None = None, **options) -> Frame:
        return await _run(self.sync.futures_cost, symbols, **options)

    async def futures_cost_with_receipt(
        self, symbols: Symbols | None = None, **options
    ) -> RealtimeResult:
        return await _run(self.sync.futures_cost_with_receipt, symbols, **options)

    async def futures_quote(self, symbols: Symbols, *, depth: bool = False) -> Frame:
        return await _run(self.sync.futures_quote, symbols, depth=depth)

    async def futures_quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False
    ) -> RealtimeResult:
        return await _run(self.sync.futures_quote_with_receipt, symbols, depth=depth)

    async def futures_intraday(self, symbol: str, *, every: int = 1) -> Frame:
        return await _run(self.sync.futures_intraday, symbol, every=every)

    async def futures_intraday_with_receipt(self, symbol: str, *, every: int = 1) -> RealtimeResult:
        return await _run(self.sync.futures_intraday_with_receipt, symbol, every=every)

    async def options_quote(self, symbols: Symbols, *, depth: bool = False) -> Frame:
        return await _run(self.sync.options_quote, symbols, depth=depth)

    async def options_quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False
    ) -> RealtimeResult:
        return await _run(self.sync.options_quote_with_receipt, symbols, depth=depth)

    async def option_chain(self, underlying: str, expiry: str | date | None = None) -> Frame:
        return await _run(self.sync.option_chain, underlying, expiry)

    async def option_chain_with_receipt(
        self, underlying: str, expiry: str | date | None = None
    ) -> RealtimeResult:
        return await _run(self.sync.option_chain_with_receipt, underlying, expiry)

    async def futures_market(self, **options) -> Frame:
        return await _run(self.sync.futures_market, **options)

    async def futures_market_with_receipt(self, **options) -> RealtimeResult:
        return await _run(self.sync.futures_market_with_receipt, **options)

    def watch(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        source: str = "auto",
        via: str = "poll",
    ) -> AsyncIterator[Frame]:
        """``async for`` the rounds of :meth:`Client.watch`: every row first, then those that moved."""
        return _rounds(
            self.sync.watch(
                symbols,
                interval=interval,
                until=until,
                rounds=rounds,
                depth=depth,
                source=source,
                via=via,
            )
        )

    def watch_with_receipt(self, symbols: Symbols, **options) -> AsyncIterator[RealtimeResult]:
        """:meth:`watch`, each frame with its receipt."""
        return _rounds(self.sync.watch_with_receipt(symbols, **options))

    def futures_watch(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        via: str = "poll",
    ) -> AsyncIterator[Frame]:
        """``async for`` the rounds of :meth:`Client.futures_watch`."""
        return _rounds(
            self.sync.futures_watch(
                symbols, interval=interval, until=until, rounds=rounds, depth=depth, via=via
            )
        )

    def futures_watch_with_receipt(
        self, symbols: Symbols, **options
    ) -> AsyncIterator[RealtimeResult]:
        """:meth:`futures_watch`, each frame with its receipt."""
        return _rounds(self.sync.futures_watch_with_receipt(symbols, **options))

    async def aclose(self) -> None:
        await asyncio.to_thread(self.sync.close)

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *exc_info) -> None:
        await self.aclose()


async def aquote(
    symbols: Symbols,
    *,
    depth: bool = False,
    source: str = "auto",
    output: str = "polars",
    config=None,
) -> Frame:
    """:func:`cnequity.realtime.quote`, awaited."""
    client = _shared_client(config, output)
    return await _run(client.quote, symbols, depth=depth, source=source)


async def amarket(*, output: str = "polars", config=None, **options) -> Frame:
    """:func:`cnequity.realtime.market`, awaited."""
    return await _run(_shared_client(config, output).market, **options)


async def asectors(
    kind: str = "industry", *, output: str = "polars", config=None, **options
) -> Frame:
    """:func:`cnequity.realtime.sectors`, awaited."""
    return await _run(_shared_client(config, output).sectors, kind, **options)


async def alimit_pool(
    state: str = "up", *, output: str = "polars", config=None, **options
) -> Frame:
    """:func:`cnequity.realtime.limit_pool`, awaited."""
    return await _run(_shared_client(config, output).limit_pool, state, **options)


async def amovers(window: float = 300, *, output: str = "polars", config=None, **options) -> Frame:
    """:func:`cnequity.realtime.movers`, awaited."""
    return await _run(_shared_client(config, output).movers, window, **options)


async def aintraday(
    symbol: str, *, every: int = 1, source: str = "auto", output: str = "polars", config=None
) -> Frame:
    """:func:`cnequity.realtime.intraday`, awaited."""
    client = _shared_client(config, output)
    return await _run(client.intraday, symbol, every=every, source=source)


async def aticks(
    symbol: str,
    *,
    last: int | None = None,
    source: str = "auto",
    output: str = "polars",
    config=None,
) -> Frame:
    """:func:`cnequity.realtime.ticks`, awaited."""
    client = _shared_client(config, output)
    return await _run(client.ticks, symbol, last=last, source=source)


async def abars(symbols: Symbols, *, output: str = "polars", config=None, **options) -> Frame:
    """:func:`cnequity.realtime.bars`, awaited."""
    return await _run(_shared_client(config, output).bars, symbols, **options)


async def afutures_params(
    symbols: Symbols | None = None, *, output: str = "polars", config=None, **options
) -> Frame:
    return await _run(_shared_client(config, output).futures_params, symbols, **options)


async def afutures_cost(
    symbols: Symbols | None = None, *, output: str = "polars", config=None, **options
) -> Frame:
    return await _run(_shared_client(config, output).futures_cost, symbols, **options)


async def afutures_quote(
    symbols: Symbols, *, depth: bool = False, output: str = "polars", config=None
) -> Frame:
    """:func:`cnequity.realtime.futures_quote`, awaited."""
    return await _run(_shared_client(config, output).futures_quote, symbols, depth=depth)


async def afutures_intraday(
    symbol: str, *, every: int = 1, output: str = "polars", config=None
) -> Frame:
    """:func:`cnequity.realtime.futures_intraday`, awaited."""
    return await _run(_shared_client(config, output).futures_intraday, symbol, every=every)


async def aoptions_quote(
    symbols: Symbols, *, depth: bool = False, output: str = "polars", config=None
) -> Frame:
    """:func:`cnequity.realtime.options_quote`, awaited."""
    return await _run(_shared_client(config, output).options_quote, symbols, depth=depth)


async def aoption_chain(
    underlying: str, expiry: str | date | None = None, *, output: str = "polars", config=None
) -> Frame:
    """:func:`cnequity.realtime.option_chain`, awaited."""
    return await _run(_shared_client(config, output).option_chain, underlying, expiry)


async def afutures_market(*, output: str = "polars", config=None, **options) -> Frame:
    """:func:`cnequity.realtime.futures_market`, awaited."""
    return await _run(_shared_client(config, output).futures_market, **options)


def awatch(
    symbols: Symbols,
    *,
    interval: float | None = None,
    until: datetime | None = None,
    rounds: int | None = None,
    depth: bool = False,
    source: str = "auto",
    via: str = "poll",
    output: str = "polars",
    config=None,
) -> AsyncIterator[Frame]:
    """:func:`cnequity.realtime.watch` as an async iterator of frames."""
    client = _shared_client(config, output)
    return _rounds(
        client.watch(
            symbols,
            interval=interval,
            until=until,
            rounds=rounds,
            depth=depth,
            source=source,
            via=via,
        )
    )


def afutures_watch(
    symbols: Symbols,
    *,
    interval: float | None = None,
    until: datetime | None = None,
    rounds: int | None = None,
    depth: bool = False,
    via: str = "poll",
    output: str = "polars",
    config=None,
) -> AsyncIterator[Frame]:
    """:func:`cnequity.realtime.futures_watch` as an async iterator of frames."""
    client = _shared_client(config, output)
    return _rounds(
        client.futures_watch(
            symbols, interval=interval, until=until, rounds=rounds, depth=depth, via=via
        )
    )
