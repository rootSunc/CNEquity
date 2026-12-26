"""Pushed quotes: one set of vendor connections shared by everyone who watches.

A :class:`StreamSource` opens a connection for some symbols and reads its
messages into quote rows; a :class:`QuoteHub` keeps those connections open,
reconnects them, and holds the newest row of each symbol. A watcher subscribes
to its symbols and takes what changed since it last looked, so a slow one skips
rows instead of falling behind.

The engine has no WebSocket of its own: a market's source brings the transport.
Whether a stream can be trusted is not decided here.
:meth:`equitylake_core.realtime.RealtimeClient.watch` compares it with asked
quotes and goes back to asking when it lags.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Protocol

import polars as pl

__all__ = [
    "QuoteHub",
    "StreamConnection",
    "StreamSource",
    "StreamSubscription",
]

logger = logging.getLogger(__name__)

#: Seconds before each reconnect in a row; the last one repeats.
_BACKOFF = (1.0, 2.0, 5.0, 15.0, 30.0, 60.0)
#: Seconds one wait for a message lasts, so a closed hub is noticed soon.
_LISTEN = 0.5
#: Seconds a connection must last before its next failure counts as the first.
_SETTLED = 60.0

Row = dict[str, Any]


class StreamConnection(Protocol):
    """One open connection; used by one thread."""

    def receive(self, timeout: float) -> bytes | None:
        """The next message, or ``None`` if none came in *timeout* seconds.

        Raises :class:`OSError` once the connection is gone.
        """
        ...

    def keepalive(self) -> None:
        """Tell the vendor someone is still listening."""
        ...

    def close(self) -> None: ...


class StreamSource(Protocol):
    """A vendor that pushes quotes."""

    #: The source its rows name; the quote source of the same name must use the
    #: same units, since the two are compared.
    name: str
    #: Symbols one connection may carry.
    max_symbols: int
    #: Seconds between two :meth:`StreamConnection.keepalive` calls.
    keepalive_every: float
    #: Columns the market appends that hold all session and that a push leaves
    #: null: kept from the quote a watch starts with.
    holds: Sequence[str]

    def covers(self, symbol: str) -> bool:
        """Whether it pushes *symbol* at all."""
        ...

    def connect(self, symbols: Sequence[str]) -> StreamConnection:
        """An open connection for *symbols*; raises :class:`OSError` when refused."""
        ...

    def parse(self, message: bytes) -> list[Row]:
        """The quote rows in *message*, in the columns a quote source fills.

        Raises :class:`ValueError` for a message that cannot be read.
        """
        ...


class _Lane:
    """One connection and the thread that keeps it open."""

    def __init__(self, hub: QuoteHub, symbols: tuple[str, ...]) -> None:
        self.symbols = symbols
        self.up = False
        #: Why it is not up; ``None`` until the first connection has worked or failed.
        self.problem: str | None = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(
            target=hub._run, args=(self,), name=f"quote-stream-{hub.source.name}", daemon=True
        )


class StreamSubscription:
    """What one watcher follows on a hub; close it when done."""

    def __init__(self, hub: QuoteHub, symbols: frozenset[str]) -> None:
        self._hub = hub
        self.symbols = symbols
        self._seen = 0

    def take(self, timeout: float) -> list[Row]:
        """The newest row of each symbol pushed since the last call, waiting up to
        *timeout* seconds for the first; empty when nothing was pushed."""
        rows, self._seen = self._hub._take(self.symbols, self._seen, timeout)
        return rows

    def value(self, symbol: str, column: str) -> Any:
        """*column* of the newest row pushed for *symbol*; ``None`` when there is none."""
        return self._hub._value(symbol, column)

    def ready(self, timeout: float) -> None:
        """Wait until each of its connections has worked or failed once, *timeout* seconds at most."""
        self._hub._ready(self.symbols, timeout)

    @property
    def problem(self) -> str | None:
        """Why some of its symbols are not being pushed; ``None`` when all are."""
        return self._hub._problem(self.symbols)

    def close(self) -> None:
        self._hub._release(self)


class QuoteHub:
    """Every open stream of one source, shared by its subscribers. Safe between threads."""

    def __init__(
        self,
        source: StreamSource,
        *,
        max_connections: int = 4,
        backoff: Sequence[float] = _BACKOFF,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self.source = source
        self.max_connections = max_connections
        self._backoff = tuple(backoff)
        self._clock = clock
        self._changed = threading.Condition()
        self._lanes: list[_Lane] = []
        self._subscriptions: set[StreamSubscription] = set()
        #: symbol -> (order it arrived in, row).
        self._rows: dict[str, tuple[int, Row]] = {}
        self._order = 0
        self._closed = False

    def subscribe(self, symbols: Sequence[str]) -> StreamSubscription:
        """Follow *symbols*, opening connections for those no open one carries.

        Raises :class:`OSError` when that takes more than ``max_connections``.
        """
        wanted = list(dict.fromkeys(symbols))
        size = self.source.max_symbols
        with self._changed:
            if self._closed:
                raise OSError("the quote stream is closed")
            carried = {symbol for lane in self._lanes for symbol in lane.symbols}
            fresh = [symbol for symbol in wanted if symbol not in carried]
            batches = [tuple(fresh[at : at + size]) for at in range(0, len(fresh), size)]
            if len(self._lanes) + len(batches) > self.max_connections:
                raise OSError(
                    f"{self.source.name}: {self.max_connections} stream connections are in use"
                )
            subscription = StreamSubscription(self, frozenset(wanted))
            self._subscriptions.add(subscription)
            lanes = [_Lane(self, batch) for batch in batches]
            self._lanes.extend(lanes)
        for lane in lanes:
            lane.thread.start()
        return subscription

    def close(self) -> None:
        with self._changed:
            self._closed = True
            lanes, self._lanes = self._lanes, []
            for lane in lanes:
                lane.stopped.set()
            self._changed.notify_all()
        for lane in lanes:
            if lane.thread is not threading.current_thread():
                lane.thread.join(timeout=4 * _LISTEN)

    # --- for subscriptions ------------------------------------------------

    def _take(self, symbols: frozenset[str], seen: int, timeout: float) -> tuple[list[Row], int]:
        def news() -> list[tuple[int, Row]]:
            rows = self._rows
            return [rows[s] for s in symbols if s in rows and rows[s][0] > seen]

        with self._changed:
            self._changed.wait_for(lambda: self._closed or bool(news()), max(0.0, timeout))
            found = sorted(news(), key=lambda item: item[0])
        return [row for _, row in found], found[-1][0] if found else seen

    def _value(self, symbol: str, column: str) -> Any:
        with self._changed:
            kept = self._rows.get(symbol)
        return kept[1].get(column) if kept else None

    def _ready(self, symbols: frozenset[str], timeout: float) -> None:
        def settled() -> bool:
            mine = [lane for lane in self._lanes if not symbols.isdisjoint(lane.symbols)]
            return self._closed or all(lane.up or lane.problem for lane in mine)

        with self._changed:
            self._changed.wait_for(settled, timeout)

    def _problem(self, symbols: frozenset[str]) -> str | None:
        with self._changed:
            if self._closed:
                return "the stream is closed"
            for lane in self._lanes:
                if not lane.up and not symbols.isdisjoint(lane.symbols):
                    return lane.problem or "still connecting"
        return None

    def _release(self, subscription: StreamSubscription) -> None:
        with self._changed:
            self._subscriptions.discard(subscription)
            followed = {s for item in self._subscriptions for s in item.symbols}
            idle = [lane for lane in self._lanes if followed.isdisjoint(lane.symbols)]
            for lane in idle:
                lane.stopped.set()
                self._lanes.remove(lane)
                for symbol in lane.symbols:
                    self._rows.pop(symbol, None)

    # --- one lane's thread --------------------------------------------------

    def _run(self, lane: _Lane) -> None:
        failures = 0
        while not lane.stopped.is_set():
            started = time.monotonic()
            try:
                self._listen(lane)
            except Exception as exc:  # a lane outlives any one connection
                reason = f"{type(exc).__name__}: {exc}"
                logger.info("%s quote stream: %s", self.source.name, reason)
                with self._changed:
                    lane.up, lane.problem = False, reason
                    self._changed.notify_all()
            if time.monotonic() - started >= _SETTLED:
                failures = 0
            lane.stopped.wait(self._backoff[min(failures, len(self._backoff) - 1)])
            failures += 1

    def _listen(self, lane: _Lane) -> None:
        """Keep one connection's rows coming until it drops or the lane is stopped."""
        connection = self.source.connect(lane.symbols)
        try:
            greeted = time.monotonic()
            while not lane.stopped.is_set():
                message = connection.receive(_LISTEN)
                now = time.monotonic()
                if now - greeted >= self.source.keepalive_every:
                    connection.keepalive()
                    greeted = now
                if message is not None:
                    self._store(lane, self.source.parse(message))
        finally:
            connection.close()

    def _store(self, lane: _Lane, rows: Sequence[Mapping[str, Any]]) -> None:
        carried = set(lane.symbols)
        at = self._clock()
        with self._changed:
            if lane.stopped.is_set():
                return  # its rows were dropped with it
            lane.up = True
            for row in rows:
                symbol = row["symbol"]
                if symbol in carried:
                    self._order += 1
                    self._rows[symbol] = (self._order, {**row, "fetched_at": at})
            self._changed.notify_all()


def rows_frame(rows: Sequence[Row], source: str) -> pl.DataFrame:
    """*rows* as a quote source's answer: one frame naming *source*."""
    return pl.DataFrame(rows, infer_schema_length=None).with_columns(source=pl.lit(source))
