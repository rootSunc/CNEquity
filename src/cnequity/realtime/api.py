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
    cne.sectors(top=10)                                  # Shenwan industries, best first
    cne.sectors(kind="concept", sort="est_main_net_inflow", top=10)
    cne.limit_pool()                                     # limit-up stocks, with their streaks
    cne.movers(top=20)                                   # fastest risers of the last five minutes
    for frame in cne.watch("600519", via="stream"):      # as the vendor pushes them
        ...
    cne.futures_quote(["rb2705", "IF2701", "SA705"])    # futures, any spelling
    cne.futures_market(board="shf", sort="volume", top=10)
    cne.futures_intraday("rb2705", every=5)             # a contract's minute line, night first
    cne.options_quote(["io2701C3900", "10012880"])      # options: commodity, index and ETF
    cne.option_chain("510300", expiry="2701")           # every strike, with IV and Greeks
    cne.option_chain("cu2702")

Quotes come in the columns of :func:`equitylake_core.realtime.quote_schema`,
plus ``name_flag`` (the vendor's XD / XR / DR / N / C prefix) and ``speed``
(percent over about the last five minutes, from Tencent only); minute lines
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
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.realtime import futures_minutes, price_moves
from cnequity.realtime import price_limit_pool as pools
from cnequity.realtime import sector_ranking as boards
from cnequity.realtime.chains import OptionChains
from cnequity.realtime.futures import (
    FuturesMarket,
    SinaFuturesSource,
    listed_contracts,
    product_session,
    stretches,
    under,
)
from cnequity.realtime.market import AShareMarket, live_bond_listing, live_listing
from cnequity.realtime.minutes import check_every, merge_minutes
from cnequity.realtime.search import Search
from cnequity.realtime.sources import ORDER, QuoteSources
from equitylake_core.realtime import Limits, RealtimeClient, RealtimeLimitError, RealtimeResult
from equitylake_core.source import Fetcher

__all__ = [
    "Client",
    "bars",
    "load_bars",
    "futures_intraday",
    "futures_intraday_with_receipt",
    "futures_market",
    "futures_market_with_receipt",
    "futures_params",
    "futures_params_with_receipt",
    "futures_cost",
    "futures_cost_with_receipt",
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
    "option_chain",
    "option_chain_with_receipt",
    "options_quote",
    "options_quote_with_receipt",
    "quote",
    "quote_with_receipt",
    "sectors",
    "sectors_with_receipt",
    "ticks",
    "ticks_with_receipt",
    "watch",
    "watch_with_receipt",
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


def _check_top(top: int | None) -> None:
    if top is not None and top < 1:
        raise RealtimeLimitError(f"top must be at least 1, got {top}")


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
        self._options: OptionChains | None = None
        from cnequity.sources import tencent

        search = Search(Fetcher({tencent.SOURCE: tencent.policy(self.config)}))
        self._market = AShareMarket(
            self.config,
            search=search,
            listing=lambda known: live_listing(self.config, known),
            bond_listing=lambda: live_bond_listing(self.config),
        )
        self._client = RealtimeClient(
            self._market,
            self._sources.sources,
            self._sources.fetcher,
            limits=limits,
            stream=self._sources.stream,
        )
        self._sector_fetcher = Fetcher({tencent.SOURCE: self._sources.tencent_policy})
        #: Kind of board -> (monotonic time fetched, every board of it).
        self._sectors: dict[str, tuple[float, RealtimeResult]] = {}
        self._streaks = pools.Streaks(self.config)
        self._snapshots = price_moves.Snapshots()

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

    def sectors(
        self,
        kind: str = "industry",
        *,
        sort: str = "pct_change",
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
    ) -> Frame:
        """Sectors ranked now: *kind* ``industry`` (Shenwan level 1), ``industry_l2``,
        ``concept`` (styles included) or ``region`` (see :mod:`cnequity.realtime.sector_ranking`)."""
        result = self.sectors_with_receipt(
            kind, sort=sort, descending=descending, top=top, where=where
        )
        return as_output(result.frame, self.output)

    def sectors_with_receipt(
        self,
        kind: str = "industry",
        *,
        sort: str = "pct_change",
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
    ) -> RealtimeResult:
        boards.check_kind(kind)
        _check_top(top)
        if sort not in boards.SCHEMA:
            raise ValueError(f"cannot sort by {sort!r}: no such column")
        limits = self._limits or Limits()
        kept = self._sectors.get(kind)
        age = 0.0 if kept is None else time.monotonic() - kept[0]
        if kept is None or age >= limits.market_every:
            now = datetime.now(UTC)
            result, age = (
                boards.fetch(
                    self._sector_fetcher,
                    kind,
                    self._market.session(now),
                    lambda: datetime.now(UTC),
                ),
                0.0,
            )
            self._sectors[kind] = (time.monotonic(), result)
        else:
            result = kept[1]
        frame = result.frame if where is None else result.frame.filter(where)
        frame = frame.sort(sort, descending=descending, nulls_last=True)
        return RealtimeResult(
            frame if top is None else frame.head(top), replace(result.receipt, age=round(age, 3))
        )

    def limit_pool(
        self, state: str = "up", *, board: str | None = None, top: int | None = None
    ) -> Frame:
        """The stocks at their price limits: *state* ``up``, ``broken`` (was at the upper
        limit today, is not now), ``down`` or ``all`` (see :mod:`cnequity.realtime.price_limit_pool`)."""
        return as_output(
            self.limit_pool_with_receipt(state, board=board, top=top).frame, self.output
        )

    def limit_pool_with_receipt(
        self, state: str = "up", *, board: str | None = None, top: int | None = None
    ) -> RealtimeResult:
        state, board = pools.check(state, board)
        _check_top(top)
        found = pools.pool(self._client.market(board=board, depth=True), state, self._streaks)
        return found if top is None else RealtimeResult(found.frame.head(top), found.receipt)

    def movers(
        self,
        window: float = price_moves.VENDOR_WINDOW,
        *,
        board: str | None = None,
        sort: str = "speed",
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        wait: bool = False,
    ) -> Frame:
        """What moved most over the last *window* seconds (30 to 900), across *board*.

        The default 300 answers at once. Another window compares with a
        snapshot kept from an earlier call and raises until one is old enough;
        ``wait=True`` waits for it (see :mod:`cnequity.realtime.price_moves`).
        """
        result = self.movers_with_receipt(
            window,
            board=board,
            sort=sort,
            descending=descending,
            top=top,
            where=where,
            wait=wait,
        )
        return as_output(result.frame, self.output)

    def movers_with_receipt(
        self,
        window: float = price_moves.VENDOR_WINDOW,
        *,
        board: str | None = None,
        sort: str = "speed",
        descending: bool = True,
        top: int | None = None,
        where: pl.Expr | None = None,
        wait: bool = False,
    ) -> RealtimeResult:
        price_moves.check(window, sort)
        _check_top(top)
        key = board or "all"

        def ask() -> RealtimeResult:
            return price_moves.moves(self._client.market(board=key), window, key, self._snapshots)

        found = price_moves.waited(ask, time.sleep, wait=wait)
        frame = found.frame if where is None else found.frame.filter(where)
        frame = frame.sort(sort, descending=descending, nulls_last=True)
        return RealtimeResult(frame if top is None else frame.head(top), found.receipt)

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
        via: str = "poll",
        on_change: Callable[[Frame], object] | None = None,
    ) -> Iterator[Frame] | None:
        """Quotes every *interval* seconds (3 at least): all rows first, then the ones that moved.

        ``via="stream"`` takes them as Sina pushes them, *interval* seconds
        apart at least (0.5 by default), and asks instead while the push is
        down or behind. Ends at *until*, after *rounds*, or when the session
        closes. With *on_change*, calls it with each frame and returns when
        the watch ends; without, returns an iterator of frames.
        """
        rounds_of = self.watch_with_receipt(
            symbols,
            interval=interval,
            until=until,
            rounds=rounds,
            depth=depth,
            source=source,
            via=via,
        )
        return self._frames(rounds_of, on_change)

    def watch_with_receipt(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        source: str = "auto",
        via: str = "poll",
    ) -> Iterator[RealtimeResult]:
        """:meth:`watch`, each frame with its receipt: ``receipt.via`` says how it came."""
        return self._client.watch(
            symbols,
            interval=interval,
            until=until,
            rounds=rounds,
            depth=depth,
            source=source,
            via=via,
        )

    def _frames(
        self, results: Iterator[RealtimeResult], on_change: Callable[[Frame], object] | None
    ) -> Iterator[Frame] | None:
        frames = (as_output(result.frame, self.output) for result in results)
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
                    market,
                    [SinaFuturesSource()],
                    fetcher,
                    limits=limits,
                    stream=self._sources.futures_stream,
                )
            return self._futures

    def futures_params(self, symbols: Symbols | None = None, **options) -> Frame:
        """Current limit order sizes, rates and margins, or the lake snapshot for trade_date."""
        return as_output(self.futures_params_with_receipt(symbols, **options).frame, self.output)

    def futures_params_with_receipt(
        self, symbols: Symbols | None = None, **options
    ) -> RealtimeResult:
        from cnequity.realtime.params import parameters

        return parameters(self, symbols, **options)

    def futures_cost(self, symbols: Symbols | None = None, **options) -> Frame:
        """Estimate the minimum opening margin and fee. Capital tests the budget only."""
        return as_output(self.futures_cost_with_receipt(symbols, **options).frame, self.output)

    def futures_cost_with_receipt(
        self, symbols: Symbols | None = None, **options
    ) -> RealtimeResult:
        from cnequity.realtime.params import cost

        return cost(self, symbols, **options)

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
        via: str = "poll",
        on_change: Callable[[Frame], object] | None = None,
    ) -> Iterator[Frame] | None:
        """Futures quotes every *interval* seconds, or as pushed, as :meth:`watch` does for stocks."""
        rounds_of = self.futures_watch_with_receipt(
            symbols, interval=interval, until=until, rounds=rounds, depth=depth, via=via
        )
        return self._frames(rounds_of, on_change)

    def futures_watch_with_receipt(
        self,
        symbols: Symbols,
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        via: str = "poll",
    ) -> Iterator[RealtimeResult]:
        return self._futures_client().watch(
            symbols, interval=interval, until=until, rounds=rounds, depth=depth, via=via
        )

    def futures_intraday(self, symbol: str, *, every: int = 1) -> Frame:
        """A futures contract's minute line for the trading day, its night session first, in
        bars of *every* minutes (see :mod:`cnequity.realtime.futures_minutes`)."""
        return as_output(self.futures_intraday_with_receipt(symbol, every=every).frame, self.output)

    def futures_intraday_with_receipt(self, symbol: str, *, every: int = 1) -> RealtimeResult:
        check_every(every)
        result = self._futures_client().intraday(symbol)
        if not result.frame.height:
            return result
        product, day = result.frame.select("product", "session_date").row(0)
        return RealtimeResult(
            futures_minutes.merge(result.frame, every, stretches(product, day)),
            under(result.receipt, product_session(product, result.receipt.asked_at)),
        )

    # --- options --------------------------------------------------------

    def _option_chains(self) -> OptionChains:
        with self._futures_lock:
            if self._options is None:
                self._options = OptionChains(
                    Fetcher({SinaFuturesSource.name: self._sources.sina_policy}),
                    self.config,
                    futures=self._futures_client,
                    stocks=self._client,
                    limits=self._limits,
                )
            return self._options

    def options_quote(self, symbols: Symbols, *, depth: bool = False) -> Frame:
        """The current quote of each option (``io2701C3900``, ``m2705-C-3000``, ``10012880``)."""
        return as_output(self.options_quote_with_receipt(symbols, depth=depth).frame, self.output)

    def options_quote_with_receipt(
        self, symbols: Symbols, *, depth: bool = False
    ) -> RealtimeResult:
        return self._option_chains().quote(symbols, depth=depth)

    def option_chain(self, underlying: str, expiry: str | date | None = None) -> Frame:
        """Every strike on *underlying* now, with implied volatility and Greeks.

        *underlying* is a futures contract (``cu2702``), an index (``000300``, ``IO``)
        or an ETF (``510300``); *expiry* picks an index's or an ETF's month
        (``2701``; ``all``), the nearest by default. See :mod:`cnequity.realtime.chains`.
        """
        return as_output(self.option_chain_with_receipt(underlying, expiry).frame, self.output)

    def option_chain_with_receipt(
        self, underlying: str, expiry: str | date | None = None
    ) -> RealtimeResult:
        return self._option_chains().chain(underlying, expiry)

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


def sectors(
    kind: str = "industry",
    *,
    sort: str = "pct_change",
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    output: str = "polars",
    config=None,
) -> Frame:
    """Sectors ranked now (see :meth:`Client.sectors`)."""
    return _shared_client(config, output).sectors(
        kind, sort=sort, descending=descending, top=top, where=where
    )


def sectors_with_receipt(
    kind: str = "industry",
    *,
    sort: str = "pct_change",
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    config=None,
) -> RealtimeResult:
    return _shared_client(config).sectors_with_receipt(
        kind, sort=sort, descending=descending, top=top, where=where
    )


def limit_pool(
    state: str = "up",
    *,
    board: str | None = None,
    top: int | None = None,
    output: str = "polars",
    config=None,
) -> Frame:
    """The stocks at their price limits (see :meth:`Client.limit_pool`)."""
    return _shared_client(config, output).limit_pool(state, board=board, top=top)


def limit_pool_with_receipt(
    state: str = "up", *, board: str | None = None, top: int | None = None, config=None
) -> RealtimeResult:
    return _shared_client(config).limit_pool_with_receipt(state, board=board, top=top)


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
    via: str = "poll",
    on_change: Callable[[Frame], object] | None = None,
    output: str = "polars",
    config=None,
) -> Iterator[Frame] | None:
    """Quotes every *interval* seconds, or as pushed (``via="stream"``); see :meth:`Client.watch`."""
    return _shared_client(config, output).watch(
        symbols,
        interval=interval,
        until=until,
        rounds=rounds,
        depth=depth,
        source=source,
        via=via,
        on_change=on_change,
    )


def watch_with_receipt(symbols: Symbols, *, config=None, **options) -> Iterator[RealtimeResult]:
    """:func:`watch`, each frame with its receipt; *options* as :meth:`Client.watch_with_receipt`."""
    return _shared_client(config).watch_with_receipt(symbols, **options)


def movers(
    window: float = price_moves.VENDOR_WINDOW,
    *,
    board: str | None = None,
    sort: str = "speed",
    descending: bool = True,
    top: int | None = None,
    where: pl.Expr | None = None,
    wait: bool = False,
    output: str = "polars",
    config=None,
) -> Frame:
    """What moved most over the last *window* seconds (see :meth:`Client.movers`)."""
    return _shared_client(config, output).movers(
        window, board=board, sort=sort, descending=descending, top=top, where=where, wait=wait
    )


def movers_with_receipt(
    window: float = price_moves.VENDOR_WINDOW, *, config=None, **options
) -> RealtimeResult:
    """:func:`movers` with its receipt; *options* as :meth:`Client.movers_with_receipt`."""
    return _shared_client(config).movers_with_receipt(window, **options)


def futures_params(
    symbols: Symbols | None = None, *, output: str = "polars", config=None, **options
) -> Frame:
    """Current limit order sizes, rates and margins, or the lake snapshot for trade_date."""
    return _shared_client(config, output).futures_params(symbols, **options)


def futures_params_with_receipt(
    symbols: Symbols | None = None, *, config=None, **options
) -> RealtimeResult:
    return _shared_client(config).futures_params_with_receipt(symbols, **options)


def futures_cost(
    symbols: Symbols | None = None, *, output: str = "polars", config=None, **options
) -> Frame:
    """Estimate the minimum opening margin and fee. Capital tests the budget only."""
    return _shared_client(config, output).futures_cost(symbols, **options)


def futures_cost_with_receipt(
    symbols: Symbols | None = None, *, config=None, **options
) -> RealtimeResult:
    return _shared_client(config).futures_cost_with_receipt(symbols, **options)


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
    via: str = "poll",
    on_change: Callable[[Frame], object] | None = None,
    output: str = "polars",
    config=None,
) -> Iterator[Frame] | None:
    """Futures quotes every *interval* seconds (see :meth:`Client.futures_watch`)."""
    return _shared_client(config, output).futures_watch(
        symbols,
        interval=interval,
        until=until,
        rounds=rounds,
        depth=depth,
        via=via,
        on_change=on_change,
    )


def futures_watch_with_receipt(
    symbols: Symbols, *, config=None, **options
) -> Iterator[RealtimeResult]:
    """:func:`futures_watch`, each frame with its receipt."""
    return _shared_client(config).futures_watch_with_receipt(symbols, **options)


def futures_intraday(symbol: str, *, every: int = 1, output: str = "polars", config=None) -> Frame:
    """A futures contract's minute line (see :meth:`Client.futures_intraday`)."""
    return _shared_client(config, output).futures_intraday(symbol, every=every)


def futures_intraday_with_receipt(symbol: str, *, every: int = 1, config=None) -> RealtimeResult:
    return _shared_client(config).futures_intraday_with_receipt(symbol, every=every)


def options_quote(
    symbols: Symbols, *, depth: bool = False, output: str = "polars", config=None
) -> Frame:
    """The current quote of each option (see :meth:`Client.options_quote`)."""
    return _shared_client(config, output).options_quote(symbols, depth=depth)


def options_quote_with_receipt(
    symbols: Symbols, *, depth: bool = False, config=None
) -> RealtimeResult:
    return _shared_client(config).options_quote_with_receipt(symbols, depth=depth)


def option_chain(
    underlying: str, expiry: str | date | None = None, *, output: str = "polars", config=None
) -> Frame:
    """Every strike on *underlying* now, with its Greeks (see :meth:`Client.option_chain`)."""
    return _shared_client(config, output).option_chain(underlying, expiry)


def option_chain_with_receipt(
    underlying: str, expiry: str | date | None = None, *, config=None
) -> RealtimeResult:
    return _shared_client(config).option_chain_with_receipt(underlying, expiry)
