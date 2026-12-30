"""Realtime quotes: a market's current prices, asked for now and never stored.

A lake answers what happened; this module answers what is trading right now.
Nothing here writes to the lake: a quote is a vendor's answer at one moment,
served with the time it was asked and the source that gave it, and gone after.
A market that wants intraday history records it as a dataset of its own.

The split follows the lake's fetch protocol (:mod:`equitylake_core.source`).

* **A source** (:class:`QuoteSource`) turns symbols into :class:`Request`
  objects and a response body into rows, both pure; every request goes through
  the same :class:`Fetcher`, so pacing is shared with the market's daily runs.
* **The market** (:class:`RealtimeMarket`) knows what the core cannot: how a
  user writes a symbol, which symbols make up a board, what state the session
  is in, and which columns the lake can fill in (a name, a price limit).
* **The core** (:class:`RealtimeClient`) chooses the source, falls over to the
  next when one fails, keeps answers for a moment so a loop does not hammer a
  vendor, enforces the caps, and shapes every answer to one set of columns.

Every answer comes back as a :class:`RealtimeResult`: the rows and a receipt
saying which sources were asked, which symbols none of them answered and why,
and whether the session was live. An empty frame is never the answer to "every
source failed": that raises :class:`RealtimeUnavailable` naming each failure.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Protocol

import polars as pl

from equitylake_core.realtime_stream import QuoteHub, StreamSubscription, rows_frame
from equitylake_core.source import Fetcher, FetchError, Request

__all__ = [
    "Attempt",
    "DEPTH_COLUMNS",
    "DEPTH_LEVELS",
    "LIVE_STATES",
    "Limits",
    "QuoteSource",
    "RealtimeClient",
    "RealtimeLimitError",
    "RealtimeMarket",
    "RealtimeReceipt",
    "RealtimeResult",
    "RealtimeUnavailable",
    "SESSION_STATES",
    "Session",
    "UnknownSymbol",
    "intraday_schema",
    "quote_schema",
    "tick_schema",
]

#: What a session can be doing when it is asked. A market maps its own
#: timetable onto these; a state it does not have is never reported.
SESSION_STATES = (
    "pre_open",  # before the day's first auction or trade
    "opening_auction",  # orders matched at one price to open
    "pre_market",  # extended trading before the regular session
    "continuous",  # the regular session
    "break",  # a pause inside the day: no matching (a lunch break, an auction's cool-off)
    "closing_auction",  # orders matched at one price to close
    "post_market",  # trading after the close (extended hours, fixed-price trading)
    "closed",  # the day's trading is over
    "non_trading_day",  # no session today; quotes are the last session's
)

#: States in which a price can still move.
LIVE_STATES = frozenset(
    {"opening_auction", "pre_market", "continuous", "closing_auction", "post_market"}
)

#: Order-book levels each side of a quote carries.
DEPTH_LEVELS = 5

#: The order-book columns: dropped unless a caller asks for depth.
DEPTH_COLUMNS: tuple[str, ...] = tuple(
    f"{side}{suffix}{level}"
    for side in ("bid", "ask")
    for suffix in ("", "_vol")
    for level in range(1, DEPTH_LEVELS + 1)
)

#: The kinds of answer; each is also the capability a source needs to give it.
_KINDS = ("quote", "intraday", "ticks")


def quote_schema(tz: str) -> dict[str, pl.DataType]:
    """The columns of a quote, in order; *tz* is the market's time zone.

    Prices are in the market's currency per share. ``volume`` is in the unit
    the market's lake stores volume in (a source converts, e.g. lots to
    shares), ``amount`` is turnover in the currency. ``pct_change`` and
    ``turnover_rate`` are percentages (2.5 means 2.5%). A market may append
    columns of its own after these; it may not rename or retype them.
    """
    stamp = pl.Datetime("us", tz)
    columns: dict[str, pl.DataType] = {
        "symbol": pl.Utf8(),
        "name": pl.Utf8(),
        "last": pl.Float64(),
        "prev_close": pl.Float64(),
        "open": pl.Float64(),
        "high": pl.Float64(),
        "low": pl.Float64(),
        "change": pl.Float64(),
        "pct_change": pl.Float64(),
        "avg_price": pl.Float64(),
        "volume": pl.Int64(),
        "amount": pl.Float64(),
    }
    for name in DEPTH_COLUMNS:
        columns[name] = pl.Int64() if "_vol" in name else pl.Float64()
    columns.update(
        {
            "limit_up": pl.Float64(),
            "limit_down": pl.Float64(),
            "turnover_rate": pl.Float64(),
            "volume_ratio": pl.Float64(),
            "float_mcap": pl.Float64(),
            "total_mcap": pl.Float64(),
            "session_date": pl.Date(),
            # The time the source stamped the quote with; null if it stamps none.
            "quote_time": stamp,
            "fetched_at": stamp,
            "session_state": pl.Utf8(),
            # trading / suspended / not_listed / delisted; null when unknown.
            "status": pl.Utf8(),
            "is_stale": pl.Boolean(),
            "source": pl.Utf8(),
            "origin": pl.Utf8(),
        }
    )
    return columns


def intraday_schema(tz: str) -> dict[str, pl.DataType]:
    """The columns of a session's minute-by-minute price line, in order."""
    stamp = pl.Datetime("us", tz)
    return {
        "symbol": pl.Utf8(),
        "minute": stamp,
        "price": pl.Float64(),
        "avg_price": pl.Float64(),
        "volume": pl.Int64(),
        "amount": pl.Float64(),
        "session_date": pl.Date(),
        "fetched_at": stamp,
        "source": pl.Utf8(),
        "origin": pl.Utf8(),
    }


def tick_schema(tz: str) -> dict[str, pl.DataType]:
    """The columns of a session's trades, in order; ``side`` is buy / sell / neutral."""
    stamp = pl.Datetime("us", tz)
    return {
        "symbol": pl.Utf8(),
        "time": stamp,
        "price": pl.Float64(),
        "volume": pl.Int64(),
        "amount": pl.Float64(),
        "side": pl.Utf8(),
        "session_date": pl.Date(),
        "fetched_at": stamp,
        "source": pl.Utf8(),
        "origin": pl.Utf8(),
    }


_SCHEMAS: dict[str, Callable[[str], dict[str, pl.DataType]]] = {
    "quote": quote_schema,
    "intraday": intraday_schema,
    "ticks": tick_schema,
}

#: The column that orders a series' rows.
_SERIES_TIME = {"intraday": "minute", "ticks": "time"}

#: What ``origin`` says on every row served here.
ORIGIN = "realtime"


class RealtimeUnavailable(RuntimeError):
    """No source could answer; :attr:`attempts` says what each one did."""

    def __init__(self, message: str, attempts: Sequence[Attempt] = ()):
        super().__init__(message)
        self.attempts = tuple(attempts)


class RealtimeLimitError(ValueError):
    """A request beyond a cap: too many symbols, or asked again too soon."""


class UnknownSymbol(LookupError):
    """A symbol the market cannot resolve; :attr:`candidates` lists near matches."""

    def __init__(self, query: str, candidates: Sequence[str] = ()):
        hint = f"; did you mean {', '.join(candidates)}?" if candidates else ""
        super().__init__(f"unknown symbol {query!r}{hint}")
        self.query = query
        self.candidates = tuple(candidates)


@dataclass(frozen=True)
class Session:
    """The session quotes belong to, as the market sees it when asked."""

    #: The session the quotes describe: today once its first auction or trade
    #: has begun; before that, and on a day with no session, the last one.
    date: date
    #: One of :data:`SESSION_STATES`.
    state: str

    def __post_init__(self) -> None:
        if self.state not in SESSION_STATES:
            raise ValueError(f"unknown session state {self.state!r}")

    @property
    def live(self) -> bool:
        """Whether prices can still move."""
        return self.state in LIVE_STATES


class QuoteSource(Protocol):
    """A vendor of current prices: requests for symbols, and rows from an answer.

    Both halves are pure, as with :class:`equitylake_core.source.Source`: a
    source is tested on saved bodies. A source that pages (a day's trades)
    also has one of:

    * ``following(kind, request, body, earlier) -> Request | None``: the next
      page, read off the one before; pages are asked for one at a time;
    * ``rest(kind, request, body, options) -> list[Request]``: every page
      after the first, when the first names them all (a page count); they
      are asked for together, under the source's pacing.

    A source whose pages run newest first sets ``pages_newest_first = True``:
    its pages are put back in time order before their rows are joined, so
    rows stamped alike (trades to the minute) keep their order.
    """

    #: The :class:`Policy` its requests are sent under (``Request.source``).
    name: str
    #: The kinds it can answer (``quote``, ``intraday``, ``ticks``), and
    #: ``depth`` when its quotes carry the order book.
    capabilities: frozenset[str]
    #: How exact a column is when it comes from this source, for the receipt
    #: (``{"volume": "lot"}``); columns not named are exact.
    precision: Mapping[str, str]

    def covers(self, kind: str, symbol: str) -> bool:
        """Whether it can answer *kind* for *symbol* at all; not asked otherwise."""
        ...

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        """Requests that ask for *kind* of *symbols*, batched as the vendor allows.

        Each request names the symbols it asks for in :attr:`Request.cells`
        as ``(kind, symbol)``: that is how a failure is charged to its symbols.
        *options* carry the call's arguments (``depth``; ``last`` for ticks).
        """
        ...

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        """The rows *body* holds, in the columns of :func:`quote_schema` (or the
        intraday / tick schema) the source can fill; the core adds the rest.

        A symbol the vendor does not know is left out, not given an empty row.
        Raise :class:`FetchError` for a body that cannot be read.
        """
        ...


class RealtimeMarket(Protocol):
    """What only the market can say about its symbols and its session."""

    #: The IANA time zone the market trades in: every timestamp is in it.
    timezone: str

    def resolve(self, queries: Sequence[str], *, kind: str | None = None) -> list[str]:
        """Canonical symbols for what a user typed (a code in any spelling, a name).

        *kind* narrows an ambiguous code (``"index"``). Raises
        :class:`UnknownSymbol` for one that names nothing, or names several.
        """
        ...

    def universe(self, board: str | None = None) -> list[str]:
        """Every symbol quoted on *board* (the whole market when ``None``)."""
        ...

    def session(self, now: datetime) -> Session:
        """The session at *now*."""
        ...

    def enrich(self, frame: pl.DataFrame, session: Session) -> pl.DataFrame:
        """*frame*'s quotes with what the market can add (names, limits, market caps).

        *frame* holds every column of :func:`quote_schema` (null where no
        source filled it), not yet cast. Fills null columns only and keeps
        every row; it may append columns.
        """
        ...


@dataclass(frozen=True)
class Limits:
    """The caps a client enforces; an agent-facing surface passes tighter ones."""

    #: Symbols per :meth:`RealtimeClient.quote` call.
    max_symbols: int = 800
    #: Symbols a :meth:`RealtimeClient.watch` may follow.
    watch_symbols: int = 200
    #: The shortest watch interval, in seconds.
    watch_interval: float = 3.0
    #: Seconds a whole-board snapshot is reused before the board is asked again.
    market_every: float = 10.0
    #: Seconds a symbol's quote is reused.
    quote_ttl: float = 1.0
    #: Seconds a minute line or a day's trades are reused.
    series_ttl: float = 3.0
    #: A continuous-session quote older than this many seconds is stale.
    stale_after: float = 60.0
    #: The shortest time between two frames of a pushed watch, in seconds.
    stream_interval: float = 0.5
    #: Seconds between two asked quotes a pushed watch is checked against.
    stream_check: float = 15.0
    #: Seconds a push may trail an asked quote before the watch asks instead.
    stream_lag: float = 5.0
    #: Failed calls in a row that rest a source, and for how many seconds.
    breaker_failures: int = 3
    breaker_cooldown: float = 30.0


@dataclass(frozen=True)
class Attempt:
    """What one source did for one call."""

    source: str
    #: Symbols it was asked for.
    asked: int
    #: Symbols it returned rows for.
    answered: int
    #: Why requests failed, one line each.
    errors: tuple[str, ...] = ()
    #: Why it was not asked at all (switched off, or resting after failures).
    skipped: str | None = None


@dataclass(frozen=True)
class RealtimeReceipt:
    """How an answer was made."""

    kind: str
    session: Session
    #: When the call was made.
    asked_at: datetime
    attempts: tuple[Attempt, ...]
    #: Symbols no source answered, with the reason.
    missing: Mapping[str, str]
    #: Column -> source -> how exact it is, for the sources in the answer.
    precision: Mapping[str, Mapping[str, str]]
    #: Seconds since the oldest row in the answer was fetched; 0 if all are new.
    age: float = 0.0
    warnings: tuple[str, ...] = ()
    #: How the rows came: ``poll`` (asked for) or ``stream`` (pushed).
    via: str = "poll"


@dataclass(frozen=True)
class RealtimeResult:
    frame: pl.DataFrame
    receipt: RealtimeReceipt


@dataclass
class _Breaker:
    failures: int = 0
    resting_until: float = 0.0


@dataclass
class _Routed:
    """What routing one call across the sources produced."""

    frame: pl.DataFrame
    attempts: list[Attempt] = field(default_factory=list)
    missing: dict[str, str] = field(default_factory=dict)
    sources: set[str] = field(default_factory=set)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class RealtimeClient:
    """Current prices from a market's sources, in the order they are preferred.

    Safe to share between threads: the cache and the source breakers are
    guarded, and fetching happens outside the lock.
    """

    def __init__(
        self,
        market: RealtimeMarket,
        sources: Sequence[QuoteSource],
        fetcher: Fetcher,
        *,
        limits: Limits | None = None,
        stream: QuoteHub | None = None,
        clock: Callable[[], datetime] = _utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        names = [source.name for source in sources]
        if len(set(names)) != len(names):
            raise ValueError(f"two sources share a name: {names}")
        self._market = market
        self.sources = tuple(sources)
        self.fetcher = fetcher
        self.limits = limits or Limits()
        self._stream = stream
        self._clock, self._monotonic, self._sleep = clock, monotonic, sleep
        self._lock = threading.Lock()
        self._breakers: dict[str, _Breaker] = {name: _Breaker() for name in names}
        #: symbol -> (monotonic time fetched, source, batch frame, row index or -1 for whole frame).
        self._quotes: dict[str, tuple[float, str, pl.DataFrame, int]] = {}
        #: (kind, symbol, options, source) -> (monotonic, routed answer).
        self._kept_series: dict[tuple, tuple[float, _Routed]] = {}
        #: (board, depth, source) -> (monotonic, enriched frame, receipt).
        self._boards: dict[tuple, tuple[float, RealtimeResult]] = {}

    # --- public calls -----------------------------------------------------

    def quote(
        self,
        symbols: str | Sequence[str],
        *,
        depth: bool = False,
        source: str = "auto",
        kind: str | None = None,
    ) -> RealtimeResult:
        """The current quote of each symbol, in the order asked.

        *symbols* may be spelt any way the market resolves. A symbol no source
        answers is left out and named in ``receipt.missing``; when none is
        answered, :class:`RealtimeUnavailable` is raised.
        """
        resolved = self._resolve(symbols, kind)
        if len(resolved) > self.limits.max_symbols:
            raise RealtimeLimitError(
                f"at most {self.limits.max_symbols} symbols per quote, got {len(resolved)}; "
                "split the request, or use market() for a whole board"
            )
        return self._quote(resolved, depth=depth, source=source)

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
    ) -> RealtimeResult:
        """Every symbol on *board*, filtered by *where*, sorted by *sort*, the first *top*.

        The board's snapshot is reused for ``Limits.market_every`` seconds, so
        asking again with another sort or filter costs no request.
        """
        if top is not None and top < 1:
            raise RealtimeLimitError(f"top must be at least 1, got {top}")
        key = (board, depth, source)
        now = self._monotonic()
        with self._lock:
            kept = self._boards.get(key)
        if kept is not None and now - kept[0] < self.limits.market_every:
            snapshot = kept[1]
            receipt = _aged(snapshot.receipt, now - kept[0])
        else:
            universe = self._market.universe(board)
            snapshot = self._quote(list(dict.fromkeys(universe)), depth=depth, source=source)
            receipt = snapshot.receipt
            with self._lock:
                self._boards[key] = (now, snapshot)
        frame = snapshot.frame
        if where is not None:
            frame = frame.filter(where)
        if sort is not None:
            if sort not in frame.columns:
                raise ValueError(f"cannot sort by {sort!r}: no such column")
            frame = frame.sort(sort, descending=descending, nulls_last=True)
        if top is not None:
            frame = frame.head(top)
        return RealtimeResult(frame, receipt)

    def intraday(self, symbol: str, *, source: str = "auto") -> RealtimeResult:
        """Today's minute-by-minute price line of *symbol* (the last session's after the close)."""
        return self._series("intraday", symbol, {}, source)

    def ticks(
        self, symbol: str, *, last: int | None = None, source: str = "auto"
    ) -> RealtimeResult:
        """Today's trades of *symbol*, oldest first; only the latest *last* when given."""
        if last is not None and last < 1:
            raise RealtimeLimitError(f"last must be at least 1, got {last}")
        result = self._series("ticks", symbol, {"last": last}, source)
        if last is not None and result.frame.height > last:
            result = RealtimeResult(result.frame.tail(last), result.receipt)
        return result

    def watch(
        self,
        symbols: str | Sequence[str],
        *,
        interval: float | None = None,
        until: datetime | None = None,
        rounds: int | None = None,
        depth: bool = False,
        source: str = "auto",
        via: str = "poll",
        stop_when_closed: bool = True,
    ) -> Iterator[RealtimeResult]:
        """Quotes of *symbols* every *interval* seconds: the first round whole,
        then only the rows that moved.

        Ends at *until*, after *rounds* rounds, or once the session is no
        longer live (unless *stop_when_closed* is false); a ``break`` is a
        pause inside the day, so it keeps watching through one. A round no source
        answers yields nothing; three in a row raise
        :class:`RealtimeUnavailable`.

        With *via* ``stream`` a frame comes as soon as the vendor pushes a
        change, *interval* seconds apart at least (``Limits.stream_interval``
        by default), and *rounds* counts the frames. The pushes are checked
        against an asked quote every ``Limits.stream_check`` seconds; while
        the stream is down or behind, the symbols are asked for at the poll
        interval instead. ``receipt.via`` says which each frame was.
        """
        if via not in ("poll", "stream"):
            raise ValueError(f"via must be poll or stream, got {via!r}")
        least = self.limits.watch_interval if via == "poll" else self.limits.stream_interval
        every = least if interval is None else interval
        if every < least:
            raise RealtimeLimitError(f"watch interval is at least {least}s, got {every}s")
        resolved = self._resolve(symbols, None)
        if len(resolved) > self.limits.watch_symbols:
            raise RealtimeLimitError(
                f"watch follows at most {self.limits.watch_symbols} symbols, got {len(resolved)}"
            )
        if via == "stream":
            yield from self._watch_stream(
                resolved,
                every=every,
                until=until,
                rounds=rounds,
                depth=depth,
                source=source,
                stop_when_closed=stop_when_closed,
            )
            return
        previous: pl.DataFrame | None = None
        failed = done = 0
        tick = self._monotonic()
        while True:
            if until is not None and self._clock() >= until:
                return
            try:
                result = self._quote(resolved, depth=depth, source=source)
            except RealtimeUnavailable:
                failed += 1
                if failed >= 3:
                    raise
                result = None
            if result is not None:
                failed = 0
                moved = _moved(previous, result.frame, depth)
                previous = result.frame
                if moved.height:
                    yield RealtimeResult(moved, result.receipt)
                session = result.receipt.session
                if stop_when_closed and not session.live and session.state != "break":
                    return
            done += 1
            if rounds is not None and done >= rounds:
                return
            tick += every
            self._sleep(max(0.0, tick - self._monotonic()))

    def _watch_stream(
        self,
        symbols: list[str],
        *,
        every: float,
        until: datetime | None,
        rounds: int | None,
        depth: bool,
        source: str,
        stop_when_closed: bool,
    ) -> Iterator[RealtimeResult]:
        """:meth:`watch` by push, falling back to asking.

        After the first quote everything comes from the stream's own vendor,
        asked or pushed: another vendor's volume may be rounded to lots, and
        every switch between the two would look like a trade.
        """
        hub = self._stream
        if hub is None:
            raise ValueError("this client has no quote stream; use via='poll'")
        vendor = hub.source.name
        if source not in ("auto", vendor):
            raise ValueError(f"via='stream' is pushed by {vendor!r}, not {source!r}")
        limits = self.limits
        slow = max(every, limits.watch_interval)

        def ask() -> RealtimeResult:
            try:
                return self._quote(symbols, depth=depth, source=vendor)
            except RealtimeUnavailable:
                if source == vendor:
                    raise
                return self._quote(symbols, depth=depth, source=source)

        def over(session: Session) -> bool:
            return stop_when_closed and not session.live and session.state != "break"

        base = self._quote(symbols, depth=depth, source=source)
        if over(base.receipt.session):
            yield base
            return
        refused: str | None = None
        subscription: StreamSubscription | None = None
        if strangers := [symbol for symbol in symbols if not hub.source.covers(symbol)]:
            refused = f"{vendor} does not push {', '.join(strangers[:3])}"
        elif disabled := self.fetcher.disabled(vendor):
            refused = f"{vendor}: {disabled}"
        else:
            try:
                subscription = hub.subscribe(symbols)
            except OSError as exc:
                refused = str(exc)
        try:
            if subscription is not None:
                subscription.ready(limits.stream_lag)
            shown: pl.DataFrame | None = None
            behind: list[str] = []
            #: symbol -> the volume an asked quote showed, to be matched by a push.
            owed: dict[str, int] = {}
            owed_at = 0.0
            failed = done = 0
            asked = given = float("-inf")
            while True:
                if until is not None and self._clock() >= until:
                    return
                now = self._monotonic()
                if subscription is not None and owed and now - owed_at >= limits.stream_lag:
                    behind = [
                        symbol
                        for symbol, volume in owed.items()
                        if (subscription.value(symbol, "volume") or 0) < volume
                    ]
                    owed = {}
                problem = refused if subscription is None else subscription.problem
                if problem is None and behind:
                    problem = f"pushes are behind for {', '.join(behind[:3])}"
                left = asked + (slow if problem else limits.stream_check) - now
                result: RealtimeResult | None = None
                if left <= 0:
                    asked = now
                    try:
                        result = ask()
                    except RealtimeUnavailable:
                        failed += 1
                        if failed >= 3 and problem:
                            raise
                        continue
                    failed = 0
                    frame = _carried(result.frame, base.frame, hub.source.holds)
                    if subscription is not None and not owed:
                        mine = frame.filter(
                            (pl.col("source") == vendor) & pl.col("volume").is_not_null()
                        )
                        owed = dict(mine.select("symbol", "volume").iter_rows())
                        owed_at = self._monotonic()
                    receipt = result.receipt
                    if problem:
                        note = f"not pushed ({problem}): asked every {slow:g}s instead"
                        receipt = replace(receipt, warnings=(*receipt.warnings, note))
                    result = RealtimeResult(frame, receipt)
                elif problem or subscription is None:
                    self._sleep(min(left, 1.0))
                    continue
                elif (early := given + every - now) > 0:
                    self._sleep(min(early, left))
                    continue
                else:
                    rows = subscription.take(min(left, 1.0))
                    if not rows:
                        continue
                    result = self._pushed(rows, base.frame, symbols, depth=depth)
                fresh = _not_older(result.frame, shown)
                moved = _moved(shown, fresh, depth)
                shown = _merged(shown, fresh)
                if moved.height:
                    given = self._monotonic()
                    yield RealtimeResult(moved, result.receipt)
                    done += 1
                    if rounds is not None and done >= rounds:
                        return
                if result.receipt.via == "poll" and over(result.receipt.session):
                    return
        finally:
            if subscription is not None:
                subscription.close()

    def _pushed(
        self, rows: list[dict[str, Any]], base: pl.DataFrame, symbols: list[str], *, depth: bool
    ) -> RealtimeResult:
        """Pushed *rows* as a quote: what a push leaves out comes from *base*."""
        assert self._stream is not None
        vendor = self._stream.source.name
        asked_at = self._clock()
        session = self._market.session(asked_at)
        raw = rows_frame(rows, vendor)
        schema = quote_schema(self._market.timezone)
        raw = raw.with_columns(
            pl.lit(None, dtype=t).alias(n) for n, t in schema.items() if n not in raw.columns
        )
        # Named already: the market need not look a cut name up on every push.
        known = dict(base.select("symbol", "name").iter_rows())
        named = pl.col("symbol").replace_strict(known, default=None, return_dtype=pl.Utf8)
        raw = self._market.enrich(raw.with_columns(name=pl.coalesce(named, "name")), session)
        frame = self._shape("quote", raw, session, asked_at, depth=depth)
        frame = _carried(frame, base, self._stream.source.holds)
        order = {symbol: at for at, symbol in enumerate(symbols)}
        frame = frame.sort(pl.col("symbol").replace_strict(order, default=len(order)))
        receipt = RealtimeReceipt(
            kind="quote",
            session=session,
            asked_at=asked_at,
            attempts=(),
            missing={},
            precision=self._precision({vendor}, frame),
            warnings=_warnings(session),
            via="stream",
        )
        return RealtimeResult(frame, receipt)

    # --- the work ---------------------------------------------------------

    def _resolve(self, symbols: str | Sequence[str], kind: str | None) -> list[str]:
        queries = [symbols] if isinstance(symbols, str) else list(symbols)
        queries = [query.strip() for query in queries if query and query.strip()]
        if not queries:
            raise ValueError("no symbols given")
        return list(dict.fromkeys(self._market.resolve(queries, kind=kind)))

    def _quote(self, symbols: list[str], *, depth: bool, source: str) -> RealtimeResult:
        asked_at = self._clock()
        session = self._market.session(asked_at)
        now = self._monotonic()
        kept: list[pl.DataFrame] = []
        kept_batches: dict[int, tuple[pl.DataFrame, list[int]]] = {}
        kept_sources: set[str] = set()
        oldest = now
        need: list[str] = []
        with self._lock:
            for symbol in symbols:
                cached = self._quotes.get(symbol)
                if cached is not None and self._usable(cached, now, depth=depth, source=source):
                    at, src, batch_frame, idx = cached
                    if idx < 0:
                        kept.append(batch_frame)
                    else:
                        key = id(batch_frame)
                        entry = kept_batches.get(key)
                        if entry is None:
                            kept_batches[key] = (batch_frame, [idx])
                        else:
                            entry[1].append(idx)
                    kept_sources.add(src)
                    oldest = min(oldest, at)
                else:
                    need.append(symbol)
        for batch_frame, indices in kept_batches.values():
            kept.append(batch_frame[indices])
        routed = _Routed(pl.DataFrame())
        if need:
            routed = self._route("quote", need, {"depth": depth}, source, session)
            if routed.frame.height:
                fetched = self._monotonic()
                batch = routed.frame
                unique_symbols = batch["symbol"].n_unique() == batch.height
                with self._lock:
                    if unique_symbols:
                        for idx, (symbol, src) in enumerate(
                            zip(batch["symbol"].to_list(), batch["source"].to_list(), strict=True)
                        ):
                            self._quotes[str(symbol)] = (fetched, str(src), batch, idx)
                    else:
                        for (symbol,), row in batch.partition_by(
                            "symbol", as_dict=True, maintain_order=True
                        ).items():
                            self._quotes[str(symbol)] = (fetched, str(row["source"][0]), row, -1)
        frames = [frame for frame in [*kept, routed.frame] if frame.height]
        if not frames:
            raise RealtimeUnavailable(_failure("quote", routed), routed.attempts)
        raw = pl.concat(frames, how="diagonal_relaxed")
        schema = quote_schema(self._market.timezone)
        missing = [
            pl.lit(None, dtype=t).alias(n) for n, t in schema.items() if n not in raw.columns
        ]
        raw = self._market.enrich(raw.with_columns(missing), session)
        frame = self._shape("quote", raw, session, asked_at, depth=depth)
        order = {symbol: at for at, symbol in enumerate(symbols)}
        frame = frame.sort(pl.col("symbol").replace_strict(order, default=len(order)))
        receipt = RealtimeReceipt(
            kind="quote",
            session=session,
            asked_at=asked_at,
            attempts=tuple(routed.attempts),
            missing=dict(routed.missing),
            precision=self._precision(kept_sources | routed.sources, frame),
            age=round(now - oldest, 3),
            warnings=_warnings(session),
        )
        return RealtimeResult(frame, receipt)

    def _series(
        self, kind: str, symbol: str, options: dict[str, Any], source: str
    ) -> RealtimeResult:
        (resolved,) = self._resolve([symbol], None)[:1]
        asked_at = self._clock()
        session = self._market.session(asked_at)
        key = (kind, resolved, tuple(sorted(options.items())), source)
        now = self._monotonic()
        with self._lock:
            kept = self._kept_series.get(key)
        if kept is not None and now - kept[0] < self.limits.series_ttl:
            routed, age = kept[1], now - kept[0]
        else:
            routed, age = self._route(kind, [resolved], options, source, session), 0.0
            if routed.frame.height:
                with self._lock:
                    self._kept_series[key] = (now, routed)
        # A minute line or a trade list may be empty and true (before the open);
        # it is an answer as long as some source answered without failing.
        heard = any(attempt.asked and not attempt.errors for attempt in routed.attempts)
        if not routed.frame.height and not heard:
            raise RealtimeUnavailable(_failure(kind, routed), routed.attempts)
        frame = self._shape(kind, routed.frame, session, asked_at, depth=False)
        frame = frame.sort(_SERIES_TIME[kind], maintain_order=True)
        receipt = RealtimeReceipt(
            kind=kind,
            session=session,
            asked_at=asked_at,
            attempts=tuple(routed.attempts),
            missing=dict(routed.missing),
            precision=self._precision(routed.sources, frame),
            age=round(age, 3),
            warnings=_warnings(session),
        )
        return RealtimeResult(frame, receipt)

    def _usable(
        self,
        cached: tuple[float, str, pl.DataFrame, int],
        now: float,
        *,
        depth: bool,
        source: str,
    ) -> bool:
        at, name, _frame, _idx = cached
        if now - at >= self.limits.quote_ttl:
            return False
        if source != "auto" and name != source:
            return False
        if depth:
            owner = next((item for item in self.sources if item.name == name), None)
            return owner is not None and "depth" in owner.capabilities
        return True

    def _candidates(self, kind: str, options: Mapping[str, Any], source: str) -> list[QuoteSource]:
        if kind not in _KINDS:
            raise ValueError(f"unknown kind {kind!r}")
        needed = {kind} | ({"depth"} if options.get("depth") else set())
        if source != "auto":
            chosen = [item for item in self.sources if item.name == source]
            if not chosen:
                known = ", ".join(item.name for item in self.sources)
                raise ValueError(f"unknown source {source!r}; known: {known}")
            if not needed <= chosen[0].capabilities:
                lacks = ", ".join(sorted(needed - chosen[0].capabilities))
                raise ValueError(f"source {source!r} cannot answer {lacks}")
            return chosen
        able = [item for item in self.sources if needed <= item.capabilities]
        if not able:
            raise ValueError(f"no source can answer {', '.join(sorted(needed))}")
        return able

    def _route(
        self,
        kind: str,
        symbols: list[str],
        options: Mapping[str, Any],
        source: str,
        session: Session,
    ) -> _Routed:
        """Ask each source in turn for the symbols the ones before it did not answer."""
        routed = _Routed(pl.DataFrame())
        frames: list[pl.DataFrame] = []
        remaining = list(symbols)
        reasons: dict[str, str] = {}
        for item in self._candidates(kind, options, source):
            if not remaining:
                break
            skipped = self.fetcher.disabled(item.name) or self._resting(item.name)
            if skipped is not None:
                routed.attempts.append(Attempt(item.name, 0, 0, skipped=skipped))
                for symbol in remaining:
                    if item.covers(kind, symbol):
                        reasons[symbol] = f"{item.name}: {skipped}"
                continue
            mine = [symbol for symbol in remaining if item.covers(kind, symbol)]
            for symbol in remaining:
                if symbol not in mine:
                    reasons.setdefault(symbol, f"{item.name}: does not cover it")
            if not mine:
                continue
            frame, errors, failed_symbols, answered_any = self._ask(
                item, kind, mine, options, session
            )
            got = set(frame["symbol"].to_list()) if frame.height else set()
            routed.attempts.append(Attempt(item.name, len(mine), len(got), tuple(errors)))
            self._record(item.name, ok=answered_any)
            if frame.height:
                frames.append(frame)
                routed.sources.add(item.name)
            for symbol in mine:
                if symbol in got:
                    continue
                reasons[symbol] = failed_symbols.get(symbol, f"{item.name}: no quote for it")
            remaining = [symbol for symbol in remaining if symbol not in got]
        if frames:
            routed.frame = pl.concat(frames, how="diagonal_relaxed")
        routed.missing = {symbol: reasons.get(symbol, "no source asked") for symbol in remaining}
        return routed

    def _ask(
        self,
        item: QuoteSource,
        kind: str,
        symbols: list[str],
        options: Mapping[str, Any],
        session: Session,
    ) -> tuple[pl.DataFrame, list[str], dict[str, str], bool]:
        """One source's rows for *symbols*: (rows, errors, symbol -> error, any answer)."""
        requests = item.requests(kind, symbols, options)
        following = getattr(item, "following", None)
        frames: list[pl.DataFrame] = []
        errors: list[str] = []
        failed: dict[str, str] = {}
        answered = False

        def charge(request: Request, reason: str) -> None:
            errors.append(reason)
            for _kind, symbol in request.cells:
                failed.setdefault(symbol, f"{item.name}: {reason}")

        rest = getattr(item, "rest", None)
        if following is None:
            answers: list[list[tuple[Request, bytes]] | FetchError] = [
                [(request, body)] if isinstance(body, bytes) else body
                for request, body in zip(requests, self.fetcher.fetch_all(requests), strict=True)
            ]
            if rest is not None:
                answers = [self._rest(rest, kind, answer, options) for answer in answers]
        else:

            def walked(request: Request) -> list[tuple[Request, bytes]] | FetchError:
                try:
                    return self.fetcher.walk(
                        request, lambda page, body, earlier: following(kind, page, body, earlier)
                    )
                except FetchError as exc:
                    return exc

            # One request's pages follow each other; different requests overlap.
            answers = self.fetcher._each(requests, walked)
        fetched_at = self._clock()
        for request, answer in zip(requests, answers, strict=True):
            if isinstance(answer, FetchError):
                charge(request, str(answer))
                continue
            if getattr(item, "pages_newest_first", False):
                answer = answer[::-1]
            try:
                pages = [item.parse(kind, page, body, session) for page, body in answer]
            except FetchError as exc:
                charge(request, str(exc))
                continue
            answered = True
            frames.extend(page for page in pages if page.height)
        if not frames:
            return pl.DataFrame(), errors, failed, answered
        frame = pl.concat(frames, how="diagonal_relaxed")
        frame = frame.filter(pl.col("symbol").is_in(symbols)).with_columns(
            source=pl.lit(item.name),
            fetched_at=pl.lit(fetched_at.astimezone(timezone.utc)),
        )
        return frame, errors, failed, answered

    def _rest(
        self,
        rest: Callable[..., list[Request]],
        kind: str,
        answer: list[tuple[Request, bytes]] | FetchError,
        options: Mapping[str, Any],
    ) -> list[tuple[Request, bytes]] | FetchError:
        """*answer*'s first page and every page it names; a page that fails fails it all."""
        if isinstance(answer, FetchError):
            return answer
        ((first, body),) = answer
        try:
            pages = rest(kind, first, body, options)
        except FetchError as exc:
            return exc
        bodies = self.fetcher.fetch_all(pages) if pages else []
        for page in bodies:
            if isinstance(page, FetchError):
                return page
        return [(first, body), *zip(pages, bodies, strict=True)]  # type: ignore[list-item]

    def _resting(self, name: str) -> str | None:
        with self._lock:
            breaker = self._breakers[name]
            left = breaker.resting_until - self._monotonic()
        if left > 0:
            return f"resting for {left:.0f}s after {self.limits.breaker_failures} failed calls"
        return None

    def _record(self, name: str, *, ok: bool) -> None:
        with self._lock:
            breaker = self._breakers[name]
            if ok:
                breaker.failures, breaker.resting_until = 0, 0.0
                return
            breaker.failures += 1
            if breaker.failures >= self.limits.breaker_failures:
                breaker.failures = 0
                breaker.resting_until = self._monotonic() + self.limits.breaker_cooldown

    def _precision(self, names: set[str], frame: pl.DataFrame) -> dict[str, dict[str, str]]:
        """How exact each answered column is, per source: only the values a source filled."""
        out: dict[str, dict[str, str]] = {}
        for item in self.sources:
            if item.name not in names:
                continue
            mine = frame.filter(pl.col("source") == item.name)
            for column, how in getattr(item, "precision", {}).items():
                if column in mine.columns and mine[column].is_not_null().any():
                    out.setdefault(column, {})[item.name] = how
        return out

    def _shape(
        self,
        kind: str,
        raw: pl.DataFrame,
        session: Session,
        asked_at: datetime,
        *,
        depth: bool,
    ) -> pl.DataFrame:
        """*raw* in the kind's columns and types, with what the core derives filled in."""
        tz = self._market.timezone
        schema = _SCHEMAS[kind](tz)
        frame = raw if raw.columns else pl.DataFrame(schema=schema)
        for name, dtype in schema.items():
            if name not in frame.columns:
                frame = frame.with_columns(pl.lit(None, dtype=dtype).alias(name))
            elif isinstance(dtype, pl.Datetime):
                frame = frame.with_columns(_in_zone(frame, name, tz))
            elif isinstance(dtype, pl.Date) and frame.schema[name] == pl.Utf8:
                frame = frame.with_columns(pl.col(name).str.to_date())
            else:
                frame = frame.with_columns(pl.col(name).cast(dtype))
        frame = frame.with_columns(
            session_date=pl.col("session_date").fill_null(session.date),
            origin=pl.lit(ORIGIN),
        )
        if kind == "quote":
            frame = self._derive_quote(frame, session, asked_at)
        extra = [name for name in frame.columns if name not in schema]
        keep = [name for name in schema if depth or name not in DEPTH_COLUMNS]
        return frame.select(keep + extra)

    def _derive_quote(
        self, frame: pl.DataFrame, session: Session, asked_at: datetime
    ) -> pl.DataFrame:
        change = pl.col("last") - pl.col("prev_close")
        frame = frame.with_columns(
            change=pl.col("change").fill_null(change),
            session_state=pl.col("session_state").fill_null(session.state),
        )
        frame = frame.with_columns(
            pct_change=pl.col("pct_change").fill_null(
                pl.when(pl.col("prev_close") > 0)
                .then(pl.col("change") / pl.col("prev_close") * 100)
                .otherwise(None)
            )
        )
        cutoff = asked_at - timedelta(seconds=self.limits.stale_after)
        behind = pl.col("session_date") < session.date
        if session.state == "continuous":
            late = pl.col("quote_time") < pl.lit(cutoff).dt.convert_time_zone(self._market.timezone)
            stale = behind | late.fill_null(False)
        else:
            stale = behind
        return frame.with_columns(is_stale=pl.col("is_stale").fill_null(stale))


def _in_zone(frame: pl.DataFrame, name: str, tz: str) -> pl.Series:
    """Column *name* as microsecond timestamps in *tz*: a naive value is read as local.

    ISO text is accepted, so a source reading a text protocol need not parse
    its own timestamps.
    """
    column = frame.get_column(name)
    if column.dtype == pl.Utf8:
        column = column.str.to_datetime(time_unit="us")
    elif not isinstance(column.dtype, pl.Datetime):
        column = column.cast(pl.Datetime("us"))
    column = column.dt.cast_time_unit("us")
    dtype = column.dtype
    if isinstance(dtype, pl.Datetime) and dtype.time_zone is None:
        return column.dt.replace_time_zone(tz)
    return column.dt.convert_time_zone(tz)


#: What makes a quote "moved" for :meth:`RealtimeClient.watch`.
_MOVING = ("last", "volume", "amount", "session_state", "status")


def _moved(previous: pl.DataFrame | None, current: pl.DataFrame, depth: bool) -> pl.DataFrame:
    """Rows of *current* that differ from *previous* in a moving column, or are new."""
    if previous is None or not previous.height:
        return current
    watched = [*_MOVING, *(DEPTH_COLUMNS if depth else ())]
    watched = [name for name in watched if name in current.columns]
    before = previous.select("symbol", *watched)
    joined = current.join(before, on="symbol", how="left", suffix="__before")
    differs = pl.lit(False)
    for name in watched:
        differs = differs | pl.col(name).ne_missing(pl.col(f"{name}__before"))
    fresh = pl.col("symbol").is_in(before["symbol"].to_list()).not_()
    return joined.filter(differs | fresh).select(current.columns)


def _carried(frame: pl.DataFrame, base: pl.DataFrame, holds: Sequence[str]) -> pl.DataFrame:
    """*frame* with what holds all session filled in from *base*, an earlier quote.

    The name, the price limits and the market's own *holds* are copied where
    they are null; the caps and the turnover rate follow from *base*'s share
    counts at *frame*'s price and volume.
    """
    copied = [
        name
        for name in ("name", "limit_up", "limit_down", *holds)
        if name in base.columns and name in frame.columns
    ]
    # Before the first trade there is no last price: the cap is at the previous close.
    price = pl.coalesce("last", "prev_close")
    shares = {
        f"_{cap}": pl.when(price > 0).then(pl.col(cap) / price)
        for cap in ("float_mcap", "total_mcap")
    }
    known = base.select("symbol", *(pl.col(name).alias(f"_{name}") for name in copied), **shares)
    joined = frame.join(known, on="symbol", how="left")
    return joined.with_columns(
        *(pl.coalesce(name, f"_{name}") for name in copied),
        float_mcap=pl.coalesce("float_mcap", pl.col("_float_mcap") * pl.col("last")),
        total_mcap=pl.coalesce("total_mcap", pl.col("_total_mcap") * pl.col("last")),
        turnover_rate=pl.coalesce(
            "turnover_rate",
            pl.when(pl.col("_float_mcap") > 0).then(pl.col("volume") / pl.col("_float_mcap") * 100),
        ),
    ).select(frame.columns)


def _not_older(frame: pl.DataFrame, shown: pl.DataFrame | None) -> pl.DataFrame:
    """Rows of *frame* that are not stamped before the row already shown for their symbol."""
    if shown is None:
        return frame
    before = shown.select("symbol", _shown_time="quote_time")
    joined = frame.join(before, on="symbol", how="left", maintain_order="left")
    older = (pl.col("quote_time") < pl.col("_shown_time")).fill_null(False)
    return joined.filter(~older).select(frame.columns)


def _merged(shown: pl.DataFrame | None, fresh: pl.DataFrame) -> pl.DataFrame:
    """*shown* with *fresh*'s rows in place of its own."""
    if shown is None:
        return fresh
    kept = shown.filter(~pl.col("symbol").is_in(fresh["symbol"].to_list()))
    return pl.concat([kept, fresh], how="diagonal_relaxed")


def _aged(receipt: RealtimeReceipt, seconds: float) -> RealtimeReceipt:
    return replace(receipt, age=round(receipt.age + seconds, 3))


def _warnings(session: Session) -> tuple[str, ...]:
    if session.live:
        return ()
    return (
        f"the session of {session.date.isoformat()} is {session.state}: "
        "these prices are not moving now",
    )


def _failure(kind: str, routed: _Routed) -> str:
    if not routed.attempts:
        detail = "; ".join(f"{symbol}: {why}" for symbol, why in routed.missing.items())
        return f"no source could answer {kind}: {detail or 'none was asked'}"
    lines = []
    for attempt in routed.attempts:
        if attempt.skipped:
            lines.append(f"{attempt.source}: {attempt.skipped}")
        elif attempt.errors:
            lines.append(f"{attempt.source}: {attempt.errors[0]}")
        else:
            lines.append(f"{attempt.source}: answered none of {attempt.asked}")
    return f"no source answered {kind}: " + "; ".join(lines)
