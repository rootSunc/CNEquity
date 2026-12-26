"""The day's limit-up, broken and limit-down stocks, read off the whole board's quotes.

No source of its own: a stock is in the pool by its price, its high and its
order book against the exchange's limits, all in one market snapshot. On
2026-12-25 the 29 limit-up and 94 limit-down stocks this finds in the closing
quotes are the same ones the lake's bars and limit prices give.

======  ====================================================================
state   the stock
======  ====================================================================
up      trades at its upper limit now (or closed there)
broken  traded at its upper limit today and is below it now (炸板)
down    trades at its lower limit now (or closed there)
======  ====================================================================

``limit_up_streak`` counts the sessions in a row the stock closed at its upper
limit (连板), over the sessions it traded in: with today for ``up``, up to the
last session for ``broken``. It needs a lake that holds the last session, and
is null otherwise. When a stock first reached its limit is not in a
snapshot, so it is not given.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from datetime import date, timedelta

import polars as pl

from cnequity.sources import tencent
from equitylake_core.realtime import RealtimeResult, RealtimeUnavailable

logger = logging.getLogger(__name__)

STATES = ("up", "broken", "down")
#: The boards of stocks; funds and convertible bonds have other limits.
BOARDS = ("all", "sh", "sz", "bj", "main", "chinext", "star")
COLUMNS = (
    "symbol",
    "name",
    "name_flag",
    "state",
    "last",
    "pct_change",
    "limit_up",
    "limit_down",
    "sealed",
    "seal_volume",
    "seal_amount",
    "limit_up_streak",
    "open",
    "high",
    "low",
    "volume",
    "amount",
    "turnover_rate",
    "float_mcap",
    "total_mcap",
    "quote_time",
    "session_date",
    "is_stale",
    "source",
    "origin",
)
#: Prices are to the cent; anything closer than this is the same price.
_SAME = 0.001
#: Calendar days of bars a streak is counted over; longer than any on record here.
_STREAK_DAYS = 120


def check(state: str, board: str | None) -> tuple[str, str]:
    if state not in (*STATES, "all"):
        raise ValueError(f"unknown state {state!r}; known: {', '.join(STATES)}, all")
    board = board or "all"
    if board not in BOARDS:
        raise ValueError(f"no limit pool for board {board!r}; known: {', '.join(BOARDS)}")
    return state, board


def _at(price: str, limit: str) -> pl.Expr:
    return ((pl.col(price) - pl.col(limit)).abs() < _SAME).fill_null(False)


def pool(
    snapshot: RealtimeResult,
    state: str,
    streaks: Callable[[list[str], date], Mapping[str, int | None]],
) -> RealtimeResult:
    """The stocks of *snapshot* (a board's quotes, with depth) that are in *state*.

    *streaks* gives the limit-up sessions in a row before the session's date.
    """
    session = snapshot.receipt.session
    board = snapshot.frame.filter(
        pl.col("last").is_not_null() & (pl.col("session_date") == session.date)
    )
    # Tencent sends the limits, and none for a new listing that has none. From
    # another source, no limit only means that it was not said.
    unknown = board.filter(
        pl.col("limit_up").is_null() & (pl.col("source") != tencent.SOURCE).fill_null(True)
    )["symbol"].to_list()
    if board.height and len(unknown) == board.height:
        raise RealtimeUnavailable(
            "no source gave the day's price limits, so there is no limit pool "
            "(Tencent, or a lake that holds them, does)",
            snapshot.receipt.attempts,
        )
    up, down = _at("last", "limit_up"), _at("last", "limit_down")
    sealed = pl.when(up).then(pl.col("ask1").is_null() & _at("bid1", "limit_up"))
    sealed = sealed.when(down).then(pl.col("bid1").is_null() & _at("ask1", "limit_down"))
    volume = pl.when(up).then(pl.col("bid_vol1")).otherwise(pl.col("ask_vol1"))
    found = (
        board.with_columns(
            state=pl.when(up)
            .then(pl.lit("up"))
            .when(down)
            .then(pl.lit("down"))
            .when(_at("high", "limit_up"))
            .then(pl.lit("broken")),
        )
        .filter(
            pl.col("state").is_not_null() & (pl.lit(state == "all") | (pl.col("state") == state))
        )
        .with_columns(sealed=sealed)
        .with_columns(seal_volume=pl.when(pl.col("sealed")).then(volume))
        .with_columns(seal_amount=(pl.col("seal_volume") * pl.col("last")).round(2))
    )
    rising = found.filter(pl.col("state") != "down")["symbol"].to_list()
    before = streaks(rising, session.date) if rising else {}
    counted = pl.Series(
        [
            None if (held := before.get(symbol)) is None else held + (kind == "up")
            for symbol, kind in found.select("symbol", "state").iter_rows()
        ],
        dtype=pl.Int64,
    )
    rank = pl.col("state").replace_strict({s: i for i, s in enumerate(STATES)})
    found = found.with_columns(limit_up_streak=counted).sort(
        rank, "seal_amount", "pct_change", descending=[False, True, True], nulls_last=True
    )
    precision = snapshot.receipt.precision
    receipt = replace(
        snapshot.receipt,
        kind="limit_pool",
        precision={
            **{name: by for name, by in precision.items() if name in COLUMNS},
            **({"seal_volume": precision["bid_vol1"]} if "bid_vol1" in precision else {}),
        },
        missing={
            **snapshot.receipt.missing,
            **dict.fromkeys(unknown, "the source that answered gives no price limits"),
        },
    )
    return RealtimeResult(found.select(COLUMNS), receipt)


class Streaks:
    """Limit-up sessions in a row, from the lake's bars; kept for the session."""

    def __init__(self, config):
        self.config = config
        self._day: date | None = None
        self._kept: dict[str, int | None] = {}

    def __call__(self, symbols: list[str], session: date) -> dict[str, int | None]:
        if self._day != session:
            self._day, self._kept = session, {}
        kept = self._kept
        asked = [symbol for symbol in symbols if symbol not in kept]
        if asked:
            try:
                kept.update(self._count(asked, session))
            except Exception as exc:  # noqa: BLE001 — a lake that cannot answer only loses the streak
                logger.info("realtime: the lake gave no limit-up streaks: %s", exc)
        return {symbol: kept.get(symbol) for symbol in symbols}

    def _count(self, symbols: list[str], session: date) -> dict[str, int | None]:
        from cnequity.config.trial import is_trial_lake
        from cnequity.query import load
        from cnequity.realtime.market import previous_session

        nothing: dict[str, int | None] = dict.fromkeys(symbols)
        if self.config is None or is_trial_lake(self.config):
            return nothing
        last = previous_session(session)
        bars = load(
            "daily_bars",
            symbols=symbols,
            start=last - timedelta(days=_STREAK_DAYS),
            end=last,
            config=self.config,
        ).filter((pl.col("volume") > 0) & (pl.col("close") > 0))
        if bars.is_empty() or not self._holds(last, bars):
            return nothing
        history = {
            str(symbol): rows.sort("trade_date", descending=True)
            .select("trade_date", "close")
            .rows()
            for (symbol,), rows in bars.partition_by("symbol", as_dict=True).items()
        }
        limits: dict[date, dict[str, float]] = {}
        return {symbol: self._streak(symbol, history.get(symbol, ()), limits) for symbol in symbols}

    def _holds(self, day: date, bars: pl.DataFrame) -> bool:
        """Whether the lake has *day*: a pool's stocks may all have been halted on it."""
        if (bars["trade_date"] == day).any():
            return True
        from cnequity.query.breadth import _read_bars

        return not _read_bars(self.config, day).is_empty()

    def _streak(
        self,
        symbol: str,
        history: Iterable[tuple[date, float]],
        limits: dict[date, dict[str, float]],
    ) -> int | None:
        """*history* is newest first; ``None`` when a session's limit is not known."""
        count = 0
        for day, close in history:
            if day not in limits:
                limits[day] = self._limits(day)
            limit = limits[day].get(symbol)
            if limit is None:
                return None
            if abs(close - limit) >= _SAME:
                return count
            count += 1
        return None  # no bars, or a streak as long as the window

    def _limits(self, day: date) -> dict[str, float]:
        from cnequity.query import load
        from cnequity.query.limit_prices import compute_limit_prices
        from cnequity.query.parquet_scan import has_dataset

        frame = pl.DataFrame()
        if has_dataset(self.config, "limit_prices"):
            frame = load("limit_prices", start=day, end=day, config=self.config)
        if frame.is_empty():
            frame = compute_limit_prices(self.config, day)
        if frame.is_empty():
            return {}
        return dict(frame.select("symbol", "up_limit").drop_nulls().iter_rows())
