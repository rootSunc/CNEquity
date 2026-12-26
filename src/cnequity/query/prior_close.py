"""The previous close a session's move is measured from, for sessions without a published one.

``daily_bars.pre_close`` holds only what a source gave, because factor repairs
use it as evidence; K-line history has none. Here the rest is worked out from
the bars, factors and fund distributions, and nothing is written back.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.query.calendar import list_trading_dates
from cnequity.query.reader import (
    ReaderError,
    _one_snapshot,
    _parse_date,
    _requested_symbols,
    load,
    read_scope,
    resolve_config,
)

#: A halt longer than this leaves the first session back without a previous close.
_LAST_CLOSE_DAYS = 400
#: Covers the longest holiday, so only halted securities need the longer read.
_FIRST_READ_DAYS = 20
#: Two factors closer than this are one factor from two vendors.
_SAME_FACTOR = 1e-6
_ROUNDING_NOISE = 1e-6

_SCHEMA = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "previous_close": pl.Float64,
    "basis": pl.String,
}


@_one_snapshot
def previous_close(
    *,
    start: str | date,
    end: str | date | None = None,
    symbols: str | Sequence[str] | None = None,
    config: Config | str | Path | None = None,
    data_root: str | Path | None = None,
) -> pl.DataFrame:
    """``symbol, trade_date, previous_close, basis`` of every daily bar in the window.

    ``basis`` is ``published`` where the lake stores the exchange's figure and
    ``derived`` where it is the last traded close, taken through that day's
    factor step and, for a fund, less its cash distribution. Both are null
    where neither is known: a first session, a halt of more than 400 days, a
    missing factor, and an ex-date the security did not trade right before.
    Across a halt the exchanges have used the plain last close (most share
    reforms), the adjusted one and figures in between, so none can be assumed.
    """
    first = _parse_date(start)
    if first is None:
        raise ReaderError("previous_close needs start=")
    last = _parse_date(end) or date.max
    cfg = resolve_config(config=config, data_root=data_root)
    with read_scope(config=cfg):
        wanted = _requested_symbols("daily_bars", symbols)
        bars = _bars(cfg, first - timedelta(days=_FIRST_READ_DAYS), last, wanted)
        asked = bars.filter(pl.col("trade_date") >= first)
        if asked.is_empty():
            return pl.DataFrame(schema=_SCHEMA)
        traded = bars.filter(pl.col("traded"))
        unseen = asked.join(
            traded.group_by("symbol").agg(pl.col("trade_date").min().alias("_seen")),
            on="symbol",
            how="left",
        ).filter((pl.col("_seen") >= pl.col("trade_date")).fill_null(True))
        if not unseen.is_empty():
            halted = unseen["symbol"].unique().sort().to_list()
            earlier = _bars(
                cfg,
                first - timedelta(days=_LAST_CLOSE_DAYS),
                first - timedelta(days=_FIRST_READ_DAYS + 1),
                halted,
            )
            traded = pl.concat([traded, earlier.filter(pl.col("traded"))])
        rows = _with_last_trade(asked, traded)
        return (
            _derive(cfg, rows, wanted)
            .with_columns(published=(pl.col("pre_close") > 0).fill_null(False))
            .select(
                "symbol",
                "trade_date",
                pl.when("published")
                .then(pl.col("pre_close"))
                .otherwise(pl.col("_derived"))
                .alias("previous_close"),
                pl.when("published")
                .then(pl.lit("published"))
                .when(pl.col("_derived").is_not_null())
                .then(pl.lit("derived"))
                .alias("basis"),
            )
            .sort("trade_date", "symbol")
        )


def _bars(config: Config, start: date, end: date, symbols: list[str] | None) -> pl.DataFrame:
    return load("daily_bars", start=start, end=end, symbols=symbols, config=config).select(
        "symbol",
        "trade_date",
        "close",
        "pre_close",
        # A halted day may carry a bar without volume that repeats the last close.
        traded=(pl.col("close") > 0).fill_null(False) & (pl.col("volume") > 0).fill_null(True),
    )


def _with_last_trade(asked: pl.DataFrame, traded: pl.DataFrame) -> pl.DataFrame:
    """Add ``last_day`` and ``last_close``: the last session before each with a trade."""
    return (
        asked.sort("trade_date")
        .join_asof(
            traded.select(
                "symbol",
                pl.col("trade_date").alias("last_day"),
                pl.col("close").alias("last_close"),
            ).sort("last_day"),
            left_on="trade_date",
            right_on="last_day",
            by="symbol",
            strategy="backward",
            allow_exact_matches=False,
            check_sortedness=False,
        )
        .with_columns(
            pl.when(pl.col("trade_date") - pl.col("last_day") <= timedelta(days=_LAST_CLOSE_DAYS))
            .then(pl.col(name))
            .alias(name)
            for name in ("last_day", "last_close")
        )
    )


def _derive(config: Config, rows: pl.DataFrame, symbols: list[str] | None) -> pl.DataFrame:
    """Add ``_derived``, null where the last trade does not settle it."""
    begin, end = rows["last_day"].min(), rows["trade_date"].max()
    if not isinstance(begin, date) or not isinstance(end, date):
        return rows.with_columns(_derived=pl.lit(None, pl.Float64))
    factors = (
        load("adj_factors", start=begin, end=end, symbols=symbols, config=config)
        .filter((pl.col("adjust_type") == "hfq") & (pl.col("factor") > 0))
        .select("symbol", "trade_date", "factor")
    )
    sessions = pl.Series("trade_date", list_trading_dates(config, begin, end), pl.Date).to_frame()
    before = sessions.with_columns(_session_before=pl.col("trade_date").shift())
    funds = (
        load("instruments", symbols=symbols, config=config)
        .filter(pl.col("asset_type") == "etf")
        .select(pl.col("symbol").unique(), _fund=pl.lit(True))
    )
    rows = (
        rows.join(factors, on=["symbol", "trade_date"], how="left")
        .join(
            factors.rename({"trade_date": "last_day", "factor": "last_factor"}),
            on=["symbol", "last_day"],
            how="left",
        )
        .join(before, on="trade_date", how="left")
        .join(funds, on="symbol", how="left")
        .join(
            _distributions(config, rows, funds, begin, end), on=["symbol", "trade_date"], how="left"
        )
        .with_columns(pl.col("_fund").fill_null(False), pl.col("_cash").fill_null(0.0))
    )
    step = pl.col("last_factor") / pl.col("factor")
    unchanged = ((step - 1).abs() < _SAME_FACTOR) & (pl.col("_cash") == 0)
    adjusted = (pl.col("last_close") - pl.col("_cash")) * step
    ticks = pl.when("_fund").then(1000).otherwise(100)
    # Half up, as the exchanges round. The last round only drops the division's noise.
    rounded = ((adjusted * ticks + 0.5 + _ROUNDING_NOISE).floor() / ticks).round(3)
    return rows.with_columns(
        _derived=pl.when(unchanged)
        .then(pl.col("last_close"))
        .when((pl.col("last_day") == pl.col("_session_before")) & (rounded > 0))
        .then(rounded)
    )


def _distributions(
    config: Config, rows: pl.DataFrame, funds: pl.DataFrame, begin: date, end: date
) -> pl.DataFrame:
    """``symbol, trade_date, _cash``: what a fund paid since the last trade.

    A stock's factor already steps on its dividends; a fund's moves on splits only.
    """
    held = rows.join(funds, on="symbol", how="semi").select("symbol", "trade_date", "last_day")
    empty = held.clear().select("symbol", "trade_date", _cash=pl.lit(None, pl.Float64))
    if held.is_empty():
        return empty
    try:
        actions = load(
            "corporate_actions",
            start=begin,
            end=end,
            symbols=held["symbol"].unique().sort().to_list(),
            config=config,
        )
    except ReaderError:
        return empty
    paid = (
        actions.filter((pl.col("action_type") == "cash_dividend") & (pl.col("cash_dividend") > 0))
        .group_by("symbol", "ex_date")
        .agg(pl.col("cash_dividend").max().alias("_cash"))
    )
    return (
        paid.sort("ex_date")
        .join_asof(
            held.sort("trade_date"),
            left_on="ex_date",
            right_on="trade_date",
            by="symbol",
            strategy="forward",
            check_sortedness=False,
        )
        .filter(pl.col("ex_date") > pl.col("last_day"))
        .group_by("symbol", "trade_date")
        .agg(pl.col("_cash").sum())
    )
