"""``cne.quote`` and friends: realtime A-share quotes in one call.

    import cnequity as cne

    cne.quote("600519")                                  # one stock
    cne.quote(["茅台", "000001.SZ", "sz300750", "gzmt"])  # any spelling, names and pinyin
    cne.quote("600519", depth=True)                      # with the five-level book
    cne.market(board="star", sort="pct_change", top=20)  # a whole board, ranked
    for frame in cne.watch(["600519", "000001"], interval=3):
        ...                                              # only the rows that moved
    cne.intraday("600519")                               # today's minute line, 240 bars
    cne.intraday("600519", every=5)                      # in five-minute bars
    cne.ticks("600519", last=50)                         # the latest 50 trades
    cne.bars("600519", start="2026-01-01", adjust="qfq", include_now=True)  # lake + today
    cne.bars("600519", start="2026-12-14", freq="5m", include_now=True)     # minute bars too
    cne.futures_quote(["rb2705", "IF2701", "SA705"])    # futures, any spelling
    cne.futures_market(board="shf", sort="volume", top=10)

Quotes come in the columns of :func:`equitylake_core.realtime.quote_schema`,
plus ``name_flag`` (the vendor's XD / XR / DR / N / C prefix); minute lines
and trades in those of ``intraday_schema`` and ``tick_schema``. Futures
quotes add ``open_interest``, ``settle``, ``pre_settle``, ``product`` and
``exchange`` (:mod:`cnequity.realtime.futures`). The ``*_with_receipt`` forms return
the frame with its receipt: which source answered each symbol, which symbols
none did and why, and whether the session was live.

The module functions share one :class:`Client` per lake, opened on first use
and closed at exit; it keeps the vendor connections, so a loop of calls is
cheap. Open a :class:`Client` yourself to choose the sources or the caps, or
to close the connections when you are done.
"""

from __future__ import annotations

import atexit
import threading
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.realtime.futures import FuturesMarket, SinaFuturesSource, listed_contracts
from cnequity.realtime.market import AShareMarket, live_bond_listing, live_listing
from cnequity.realtime.minutes import check_every, merge_minutes
from cnequity.realtime.search import Search
from cnequity.realtime.sources import ORDER, QuoteSources
from equitylake_core.realtime import Limits, RealtimeClient, RealtimeResult
from equitylake_core.source import Fetcher

__all__ = [
    "Client",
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

Symbols = str | Sequence[str]
#: A frame as returned: polars, or pandas with ``output="pandas"``.
Frame = Any
#: What a frame comes back as: ``output="pandas"`` converts each one.
OUTPUTS = ("polars", "pandas")


def check_output(output: str) -> str:
    if output not in OUTPUTS:
        raise ValueError(f"output must be one of {', '.join(OUTPUTS)}, got {output!r}")
    return output


def as_output(frame: pl.DataFrame, output: str):
    """*frame* as *output* asks: itself, or a ``pandas.DataFrame`` (timestamps keep their zone)."""
    return frame.to_pandas() if check_output(output) == "pandas" else frame


def _config(config):
    """The lake's config: as given, from a path, or found the way ``load()`` finds it; else none."""
    from cnequity.query.reader import ReaderError, resolve_config

    if config is False:
        return None
    try:
        return resolve_config(config=config)
    except ReaderError:
        if config is not None:
            raise
        return None


class Client:
    """Realtime quotes over this market's sources; close it, or use it in a ``with``.

    *config* is the lake's config or its path; by default the one ``load()``
    would use, and no lake at all when there is none (``config=False`` asks
    for none). *sources* names the sources in the order to prefer them.
    ``output="pandas"`` returns ``pandas.DataFrame`` frames (the receipt
    forms keep their polars frame: ``result.frame.to_pandas()``).
    """

    def __init__(
        self,
        config=None,
        *,
        sources: Sequence[str] = ORDER,
        limits: Limits | None = None,
        output: str = "polars",
    ):
        self.output = check_output(output)
        self.config = _config(config)
        self._limits = limits
        self._sources = QuoteSources(self.config, names=tuple(sources))
        self._futures: RealtimeClient | None = None
        self._futures_lock = threading.Lock()
        from cnequity.sources import tencent

        search = Search(Fetcher({tencent.SOURCE: tencent.policy(self.config)}))
        self._market = AShareMarket(
            self.config,
            search=search,
            listing=lambda known: live_listing(self.config, known),
            bond_listing=lambda: live_bond_listing(self.config),
        )
        self._client = RealtimeClient(
            self._market, self._sources.sources, self._sources.fetcher, limits=limits
        )

    def quote(self, symbols: Symbols, *, depth: bool = False, source: str = "auto") -> Frame:
        """The current quote of each symbol, in the order asked."""
        return as_output(
            self.quote_with_receipt(symbols, depth=depth, source=source).frame, self.output
        )

    def quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False, source: str = "auto"
    ) -> RealtimeResult:
        return self._client.quote(symbols, depth=depth, source=source)

    def market(
        self,
        *,
        board: str | None = None,
        sort: str | None = None,
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        depth: bool = False,
        source: str = "auto",
    ) -> Frame:
        """Every listed security on *board* (``all`` stocks, ``sh``, ``sz``, ``bj``,
        ``main``, ``chinext``, ``star``, ``etf``), filtered, sorted and cut to *top*."""
        result = self.market_with_receipt(
            board=board,
            sort=sort,
            descending=descending,
            top=top,
            where=where,
            depth=depth,
            source=source,
        )
        return as_output(result.frame, self.output)

    def market_with_receipt(
        self,
        *,
        board: str | None = None,
        sort: str | None = None,
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        depth: bool = False,
        source: str = "auto",
    ) -> RealtimeResult:
        return self._client.market(
            board=board,
            sort=sort,
            descending=descending,
            top=top,
            where=where,
            depth=depth,
            source=source,
        )

    def intraday(self, symbol: str, *, every: int = 1, source: str = "auto") -> Frame:
        """The session's minute line, in bars of *every* minutes (1, 5, 15, 30 or 60),
        each labelled by the minute it ends."""
        result = self.intraday_with_receipt(symbol, every=every, source=source)
        return as_output(result.frame, self.output)

    def intraday_with_receipt(
        self, symbol: str, *, every: int = 1, source: str = "auto"
    ) -> RealtimeResult:
        check_every(every)
        result = self._client.intraday(symbol, source=source)
        return RealtimeResult(merge_minutes(result.frame, every), result.receipt)

    def ticks(self, symbol: str, *, last: int | None = None, source: str = "auto") -> Frame:
        """The session's trades, oldest first; only the latest *last* when given."""
        return as_output(
            self.ticks_with_receipt(symbol, last=last, source=source).frame, self.output
        )

    def ticks_with_receipt(
        self, symbol: str, *, last: int | None = None, source: str = "auto"
    ) -> RealtimeResult:
        return self._client.ticks(symbol, last=last, source=source)

    def bars(
        self,
        symbols: Symbols,
        *,
        start=None,
        end=None,
        adjust: str | None = None,
        include_now: bool = False,
        freq: str = "1d",
    ) -> Frame:
        """Bars of *symbols* (*freq* ``1d``, ``1m`` or ``5m``). With a lake, the lake's;
        with none, daily bars are fetched now.

        With *include_now*, the live session's bars are added. ``adjust=`` and the
        minute bars need a lake. See :mod:`cnequity.realtime.bars` and
        :mod:`cnequity.realtime.live_bars`.
        """
        from cnequity.realtime.bars import bars

        frame = bars(
            self,
            symbols,
            start=start,
            end=end,
            adjust=adjust,
            include_now=include_now,
            freq=freq,
        )
        return as_output(frame, self.output)

    def watch(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        source: str = "auto",
        on_change: Callable[[Frame], object] | None = None,
    ) -> Iterator[Frame] | None:
        """Quotes every *interval* seconds (3 at least): all rows first, then the ones that moved.

        Ends at *until*, after *rounds*, or when the session closes. With
        *on_change*, calls it with each frame and returns when the watch ends;
        without, returns an iterator of frames.
        """
        rounds_of = self._client.watch(
            symbols, interval=interval, until=until, rounds=rounds, depth=depth, source=source
        )
        frames = (as_output(result.frame, self.output) for result in rounds_of)
        if on_change is None:
            return frames
        for frame in frames:
            on_change(frame)
        return None

    # --- futures --------------------------------------------------------

    def _futures_client(self) -> RealtimeClient:
        with self._futures_lock:
            if self._futures is None:
                fetcher = Fetcher({SinaFuturesSource.name: self._sources.sina_policy})
                limits = self._limits or Limits()
                market = FuturesMarket(
                    listing=lambda symbols: listed_contracts(fetcher, symbols),
                    stale_after=limits.stale_after,
                )
                self._futures = RealtimeClient(
                    market, [SinaFuturesSource()], fetcher, limits=limits
                )
            return self._futures

    def futures_quote(self, symbols: Symbols, *, depth: bool = False) -> Frame:
        """The current quote of each futures contract (``RB2705``, ``rb2705.SHFE``, ``SA705``)."""
        return as_output(self.futures_quote_with_receipt(symbols, depth=depth).frame, self.output)

    def futures_quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False
    ) -> RealtimeResult:
        return self._futures_client().quote(symbols, depth=depth)

    def futures_market(
        self,
        *,
        board: str | None = None,
        sort: str | None = None,
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        depth: bool = False,
    ) -> Frame:
        """Every contract quoted on *board* (``all``; an exchange: ``shf``, ``ine``, ``dce``,
        ``czc``, ``cfe``, ``gfe``; or a product: ``rb``), filtered, sorted and cut to *top*."""
        result = self.futures_market_with_receipt(
            board=board, sort=sort, descending=descending, top=top, where=where, depth=depth
        )
        return as_output(result.frame, self.output)

    def futures_market_with_receipt(
        self,
        *,
        board: str | None = None,
        sort: str | None = None,
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        depth: bool = False,
    ) -> RealtimeResult:
        return self._futures_client().market(
            board=board, sort=sort, descending=descending, top=top, where=where, depth=depth
        )

    def futures_watch(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        on_change: Callable[[Frame], object] | None = None,
    ) -> Iterator[Frame] | None:
        """Futures quotes every *interval* seconds, as :meth:`watch` does for stocks."""
        rounds_of = self._futures_client().watch(
            symbols, interval=interval, until=until, rounds=rounds, depth=depth
        )
        frames = (as_output(result.frame, self.output) for result in rounds_of)
        if on_change is None:
            return frames
        for frame in frames:
            on_change(frame)
        return None

    def close(self) -> None:
        self._sources.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


_shared: dict[tuple, Client] = {}
_lock = threading.Lock()


def _key(config) -> tuple:
    if config is None or config is False:
        return (config,)
    if isinstance(config, str | Path):
        return ("path", str(Path(config).expanduser().resolve()))
    # A Config object: the shared client holds it, so its id stays its own.
    return ("config", id(config))


def _shared_client(config, output: str = "polars") -> Client:
    key = (*_key(config), check_output(output))
    with _lock:
        client = _shared.get(key)
        if client is None:
            client = _shared[key] = Client(config, output=output)
        return client


@atexit.register
def _close_shared() -> None:
    with _lock:
        clients = list(_shared.values())
        _shared.clear()
    for client in clients:
        client.close()


def quote(
    symbols: Symbols,
    *,
    depth: bool = False,
    source: str = "auto",
    output: str = "polars",
    config=None,
) -> Frame:
    """The current quote of each symbol, in the order asked (see the module docstring)."""
    return _shared_client(config, output).quote(symbols, depth=depth, source=source)


def quote_with_receipt(
    symbols: Symbols, *, depth: bool = False, source: str = "auto", config=None
) -> RealtimeResult:
    return _shared_client(config).quote_with_receipt(symbols, depth=depth, source=source)


def market(
    *,
    board: str | None = None,
    sort: str | None = None,
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    depth: bool = False,
    source: str = "auto",
    output: str = "polars",
    config=None,
) -> Frame:
    """A whole board's quotes, filtered, sorted and cut (see :meth:`Client.market`)."""
    return _shared_client(config, output).market(
        board=board,
        sort=sort,
        descending=descending,
        top=top,
        where=where,
        depth=depth,
        source=source,
    )


def market_with_receipt(
    *,
    board: str | None = None,
    sort: str | None = None,
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    depth: bool = False,
    source: str = "auto",
    config=None,
) -> RealtimeResult:
    return _shared_client(config).market_with_receipt(
        board=board,
        sort=sort,
        descending=descending,
        top=top,
        where=where,
        depth=depth,
        source=source,
    )


def bars(
    symbols: Symbols,
    *,
    start=None,
    end=None,
    adjust: str | None = None,
    include_now: bool = False,
    freq: str = "1d",
    output: str = "polars",
    config=None,
) -> Frame:
    """Bars: the lake's when one is configured, otherwise daily bars fetched now (see :meth:`Client.bars`)."""
    return _shared_client(config, output).bars(
        symbols, start=start, end=end, adjust=adjust, include_now=include_now, freq=freq
    )


#: Same as :func:`bars`. The name AlphaPilot users look for.
load_bars = bars


def intraday(
    symbol: str, *, every: int = 1, source: str = "auto", output: str = "polars", config=None
) -> Frame:
    """The session's minute line (see :meth:`Client.intraday`)."""
    return _shared_client(config, output).intraday(symbol, every=every, source=source)


def intraday_with_receipt(
    symbol: str, *, every: int = 1, source: str = "auto", config=None
) -> RealtimeResult:
    return _shared_client(config).intraday_with_receipt(symbol, every=every, source=source)


def ticks(
    symbol: str,
    *,
    last: int | None = None,
    source: str = "auto",
    output: str = "polars",
    config=None,
) -> Frame:
    """The session's trades (see :meth:`Client.ticks`)."""
    return _shared_client(config, output).ticks(symbol, last=last, source=source)


def ticks_with_receipt(
    symbol: str, *, last: int | None = None, source: str = "auto", config=None
) -> RealtimeResult:
    return _shared_client(config).ticks_with_receipt(symbol, last=last, source=source)


def watch(
    symbols: Symbols,
    *,
    interval: float | None = None,
    until: datetime | None = None,
    rounds: int | None = None,
    depth: bool = False,
    source: str = "auto",
    on_change: Callable[[Frame], object] | None = None,
    output: str = "polars",
    config=None,
) -> Iterator[Frame] | None:
    """Quotes every *interval* seconds; see :meth:`Client.watch`."""
    return _shared_client(config, output).watch(
        symbols,
        interval=interval,
        until=until,
        rounds=rounds,
        depth=depth,
        source=source,
        on_change=on_change,
    )


def futures_quote(
    symbols: Symbols, *, depth: bool = False, output: str = "polars", config=None
) -> Frame:
    """The current quote of each futures contract (see :meth:`Client.futures_quote`)."""
    return _shared_client(config, output).futures_quote(symbols, depth=depth)


def futures_quote_with_receipt(
    symbols: Symbols, *, depth: bool = False, config=None
) -> RealtimeResult:
    return _shared_client(config).futures_quote_with_receipt(symbols, depth=depth)


def futures_market(
    *,
    board: str | None = None,
    sort: str | None = None,
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    depth: bool = False,
    output: str = "polars",
    config=None,
) -> Frame:
    """Every futures contract on *board* (see :meth:`Client.futures_market`)."""
    return _shared_client(config, output).futures_market(
        board=board, sort=sort, descending=descending, top=top, where=where, depth=depth
    )


def futures_market_with_receipt(
    *,
    board: str | None = None,
    sort: str | None = None,
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    depth: bool = False,
    config=None,
) -> RealtimeResult:
    return _shared_client(config).futures_market_with_receipt(
        board=board, sort=sort, descending=descending, top=top, where=where, depth=depth
    )


def futures_watch(
    symbols: Symbols,
    *,
    interval: float | None = None,
    until: datetime | None = None,
    rounds: int | None = None,
    depth: bool = False,
    on_change: Callable[[Frame], object] | None = None,
    output: str = "polars",
    config=None,
) -> Iterator[Frame] | None:
    """Futures quotes every *interval* seconds (see :meth:`Client.futures_watch`)."""
    return _shared_client(config, output).futures_watch(
        symbols, interval=interval, until=until, rounds=rounds, depth=depth, on_change=on_change
    )
