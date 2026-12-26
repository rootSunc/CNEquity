"""What is moving now (异动): the change over the last minutes, across a whole board.

Two ways to a window's change:

* **vendor**: Tencent sends each stock's change over about the last five
  minutes (``speed``) with its quote, so ``window=300`` is one board snapshot.
* **snapshots**: any other window is this board against the snapshot kept from
  that long ago. That needs a snapshot that old: call again as time passes
  (each call keeps one), or let ``wait=True`` take the first and wait.
  Only this way is there a ``window_amount``, so ``window=300`` uses it too
  once a snapshot is old enough.

``amount_pace`` (放量) is the turnover of the window over what the same stock
turned over per window earlier in the session: 3 is three times its pace so
far today. ``window_seconds`` is the time really between the two snapshots,
null for the vendor's. The clock runs through the lunch break, so a window
that reaches into it covers fewer minutes of trading.
"""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, time, timedelta

import polars as pl

from cnequity.domain.market_time import shanghai_now
from equitylake_core.realtime import RealtimeResult, RealtimeUnavailable

#: The window Tencent's own ``speed`` covers, in seconds.
VENDOR_WINDOW = 300
MIN_WINDOW, MAX_WINDOW = 30, 900
#: How much older than the window a snapshot may be and still stand for it.
_SLACK = 0.5
BASES = ("vendor", "snapshots")
SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.Utf8(),
    "name": pl.Utf8(),
    "last": pl.Float64(),
    "pct_change": pl.Float64(),
    "speed": pl.Float64(),
    "window_amount": pl.Float64(),
    "amount_pace": pl.Float64(),
    "volume_ratio": pl.Float64(),
    "amount": pl.Float64(),
    "turnover_rate": pl.Float64(),
    "float_mcap": pl.Float64(),
    "window_seconds": pl.Float64(),
    "basis": pl.Utf8(),
    "quote_time": pl.Datetime("us", "Asia/Shanghai"),
    "session_date": pl.Date(),
    "is_stale": pl.Boolean(),
    "source": pl.Utf8(),
    "origin": pl.Utf8(),
}


class WindowNotFilled(RealtimeUnavailable):
    """No snapshot is old enough yet; :attr:`seconds_left` until one is."""

    def __init__(self, window: float, seconds_left: float):
        super().__init__(
            f"no snapshot from {window:g}s ago yet: ask again in {seconds_left:.0f}s or pass "
            f"wait=True; window={VENDOR_WINDOW} needs none while Tencent answers"
        )
        self.seconds_left = seconds_left


def check(window: float, sort: str) -> None:
    if not MIN_WINDOW <= window <= MAX_WINDOW:
        raise ValueError(f"window must be {MIN_WINDOW} to {MAX_WINDOW} seconds, got {window}")
    if sort not in SCHEMA:
        raise ValueError(f"cannot sort by {sort!r}: no such column")


class Snapshots:
    """The board snapshots kept for :data:`MAX_WINDOW` seconds, a few columns of each."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._kept: dict[str, deque[tuple[datetime, pl.DataFrame]]] = {}

    def keep(self, board: str, at: datetime, frame: pl.DataFrame) -> None:
        with self._lock:
            kept = self._kept.setdefault(board, deque())
            if not kept or at > kept[-1][0]:
                kept.append((at, frame.select("symbol", "last", "amount", "session_date")))
            while (at - kept[0][0]).total_seconds() > MAX_WINDOW * (1 + _SLACK):
                kept.popleft()

    def before(
        self, board: str, at: datetime, window: float
    ) -> tuple[tuple[datetime, pl.DataFrame] | None, float]:
        """The newest snapshot at least *window* seconds before *at*, and the seconds
        until there is one (0 when there is)."""
        with self._lock:
            kept = list(self._kept.get(board, ()))
        ages = [(at - taken).total_seconds() for taken, _ in kept]
        fit = [i for i, age in enumerate(ages) if window <= age <= window * (1 + _SLACK)]
        if fit:
            return kept[fit[-1]], 0.0
        filling = [age for age in ages if age < window]
        return None, window - max(filling, default=0.0)


def traded_seconds(at: datetime) -> float:
    """Seconds of continuous trading the A-share session had had by *at*."""
    local = shanghai_now(at)
    total = 0.0
    for start, end in ((time(9, 30), time(11, 30)), (time(13, 0), time(15, 0))):
        opened = datetime.combine(local.date(), start, local.tzinfo)
        closed = datetime.combine(local.date(), end, local.tzinfo)
        total += max(timedelta(0), min(local, closed) - opened).total_seconds()
    return total


def moves(snapshot: RealtimeResult, window: float, board: str, kept: Snapshots) -> RealtimeResult:
    """*snapshot*'s stocks with their change over *window* seconds.

    Raises :class:`WindowNotFilled` when only a kept snapshot could tell and
    none is old enough.
    """
    session, at = snapshot.receipt.session, snapshot.receipt.asked_at
    traded = pl.col("last").is_not_null() & (pl.col("session_date") == session.date)
    frame = snapshot.frame.filter(traded)
    earlier, left = None, float(window)
    if session.live or session.state == "break":
        kept.keep(board, at, frame)
        earlier, left = kept.before(board, at, window)
    elif window != VENDOR_WINDOW:
        raise RealtimeUnavailable(
            f"the session of {session.date.isoformat()} is {session.state}, so prices are not "
            f"moving; window={VENDOR_WINDOW} gives its last five minutes"
        )
    if earlier is not None:
        taken, then = earlier
        seconds = (at - taken).total_seconds()
        span = traded_seconds(at) - traded_seconds(taken)
        before = traded_seconds(taken)
        then = then.filter(pl.col("session_date") == session.date).select(
            "symbol", _last="last", _amount="amount"
        )
        amount = pl.col("amount") - pl.col("_amount")
        frame = frame.join(then, on="symbol", how="left").with_columns(
            speed=(pl.col("last") / pl.col("_last") - 1) * 100,
            window_amount=pl.when(amount >= 0).then(amount),
            window_seconds=pl.lit(round(seconds, 1)),
            basis=pl.lit("snapshots"),
        )
        if span > 0 and before > 0:
            pace = (pl.col("window_amount") / span) / (pl.col("_amount") / before)
            frame = frame.with_columns(amount_pace=pl.when(pl.col("_amount") > 0).then(pace))
    elif window == VENDOR_WINDOW:
        if "speed" not in frame.columns or (frame.height and frame["speed"].is_null().all()):
            if session.live or session.state == "break":
                raise WindowNotFilled(window, left)
            raise RealtimeUnavailable(
                "no source gave the last five minutes' change (only Tencent does)",
                snapshot.receipt.attempts,
            )
        frame = frame.with_columns(basis=pl.lit("vendor"))
    else:
        raise WindowNotFilled(window, left)
    for name, dtype in SCHEMA.items():
        if name not in frame.columns:
            frame = frame.with_columns(pl.lit(None, dtype=dtype).alias(name))
    precision = {k: v for k, v in snapshot.receipt.precision.items() if k in SCHEMA}
    return RealtimeResult(
        frame.select(pl.col(name).cast(dtype) for name, dtype in SCHEMA.items()),
        replace(snapshot.receipt, kind="movers", precision=precision),
    )


def waited(
    ask: Callable[[], RealtimeResult], sleep: Callable[[float], None], *, wait: bool
) -> RealtimeResult:
    """*ask*'s answer; with *wait*, asked again once its window has filled."""
    for _ in range(3):
        try:
            return ask()
        except WindowNotFilled as exc:
            if not wait:
                raise
            sleep(exc.seconds_left + 0.5)
    return ask()
