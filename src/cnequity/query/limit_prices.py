"""Limit-up and limit-down prices of a session, from the lake's own bars.

The rules are ``domain.price_limits``. Compared with Tushare's exchange limits
over 2020-08-24 to 2026-11-04; earlier listings and boards had other rules, so
:data:`START` is where these stop.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.domain.price_limits import (
    CHINEXT_WIDENED,
    REFORM_PENDING_BAND,
    UNLIMITED,
    limit_band_expr,
    limit_price_exprs,
    new_listing_unlimited_expr,
    reform_pending_expr,
    round_to_cent,
)
from cnequity.domain.symbols import filter_ingest_universe
from cnequity.query.breadth import _read_bars, _read_factors, _read_trading_status
from cnequity.query.calendar import list_trading_dates
from cnequity.query.parquet_scan import scan_dataset

logger = logging.getLogger(__name__)

#: The first session the rules here cover.
START = CHINEXT_WIDENED

#: How far back a halted stock's last close is looked for.
_LAST_CLOSE_DAYS = 400
_HALF_CENT = 0.005


def _last_bars(config: Config, symbols: list[str], day: date) -> pl.DataFrame:
    """Each symbol's last session with a close before *day*: ``symbol, last_day, last_close``."""
    return (
        scan_dataset(
            config,
            "daily_bars",
            partition_col="trade_date",
            start=day - timedelta(days=_LAST_CLOSE_DAYS),
            end=day - timedelta(days=1),
        )
        .filter(pl.col("symbol").is_in(symbols) & (pl.col("trade_date") < day))
        .filter(pl.col("close") > 0)
        .select(
            "symbol", pl.col("trade_date").alias("last_day"), pl.col("close").alias("last_close")
        )
        .collect()
        .sort("symbol", "last_day")
        .unique("symbol", keep="last")
    )


def _with_reference(config: Config, bars: pl.DataFrame, day: date) -> pl.DataFrame:
    """Add ``reference`` and ``published``: whether a source gave it as the previous close.

    Without one it is the last close, taken through the factor step that an
    ex-date since then left.
    """
    bars = bars.with_columns(published=(pl.col("pre_close") > 0).fill_null(False))
    asked = bars.filter(~pl.col("published"))["symbol"].to_list()
    last = _last_bars(config, asked, day) if asked else pl.DataFrame()
    if last.is_empty():
        return bars.with_columns(reference=pl.when("published").then(pl.col("pre_close")))
    since = min(last["last_day"].to_list())
    factors = _read_factors(config, since, day)
    if not factors.is_empty():
        hfq = factors.filter(
            (pl.col("adjust_type") == "hfq")
            & (pl.col("factor") > 0)
            & pl.col("symbol").is_in(asked)
        ).select("symbol", "trade_date", "factor")
        last = last.join(
            hfq.rename({"trade_date": "last_day", "factor": "last_factor"}),
            on=["symbol", "last_day"],
            how="left",
        ).join(hfq.filter(pl.col("trade_date") == day).drop("trade_date"), on="symbol", how="left")
    else:
        last = last.with_columns(
            last_factor=pl.lit(None, pl.Float64), factor=pl.lit(None, pl.Float64)
        )
    carried = pl.coalesce(
        round_to_cent(pl.col("last_close") * pl.col("last_factor") / pl.col("factor")),
        pl.col("last_close"),
    )
    return bars.join(
        last.select("symbol", carried.alias("_carried")), on="symbol", how="left"
    ).with_columns(
        reference=pl.when("published").then(pl.col("pre_close")).otherwise(pl.col("_carried"))
    )


def _listings(config: Config, day: date) -> pl.DataFrame:
    """``symbol, name, list_date, age``; ``age`` counts sessions since listing, null once old."""
    listed = (
        scan_dataset(config, "instruments")
        .select("symbol", "name", "list_date")
        .collect()
        .unique("symbol", keep="last")
    )
    recent = list_trading_dates(config, day - timedelta(days=60), day)
    ages = {session: len(recent) - 1 - i for i, session in enumerate(recent)}
    return listed.with_columns(
        age=pl.col("list_date").replace_strict(ages, default=None, return_dtype=pl.Int64)
    )


def compute_limit_prices(config: Config, day: date) -> pl.DataFrame:
    """``symbol, trade_date, up_limit, down_limit`` of every stock with a bar on *day*.

    A session without limits gets the values the exchanges publish for one.
    Known ones are a new listing's first sessions. The first day of a delisting
    period is only seen in the trades: prices beyond the band around a published
    previous close. Beyond the band around a carried close, either could be
    wrong, so the stock is left out, as is one without any previous close.
    """
    bars = _read_bars(config, day)
    if bars.is_empty():
        return pl.DataFrame()
    stocks = filter_ingest_universe(bars["symbol"].unique().to_list(), "all_a")
    if "pre_close" not in bars.columns:
        bars = bars.with_columns(pre_close=pl.lit(None, pl.Float64))
    bars = bars.filter(pl.col("symbol").is_in(stocks)).select(
        "symbol", "trade_date", "high", "low", "volume", "pre_close"
    )
    if bars.is_empty():
        return pl.DataFrame()
    # A placeholder bar can precede the listing; there is no limit to name then.
    rows = (
        _with_reference(config, bars, day)
        .join(_listings(config, day), on="symbol", how="left")
        .filter(pl.col("list_date").is_null() | (pl.col("list_date") <= day))
    )
    states = _read_trading_status(config, day)
    if states.is_empty():
        rows = rows.with_columns(risk_warning=pl.lit(None, pl.Boolean))
    else:
        rows = rows.join(states.select("symbol", "risk_warning"), on="symbol", how="left")

    main = ~pl.col("symbol").str.contains(r"^(30|68)|\.BJ$")
    band = pl.when(main & reform_pending_expr()).then(REFORM_PENDING_BAND)
    rows = rows.with_columns(band=band.otherwise(limit_band_expr(day)))
    upper, lower = limit_price_exprs(pl.col("reference"), pl.col("band"))
    rows = rows.with_columns(up=upper, down=lower, new=new_listing_unlimited_expr())
    beyond = (
        (pl.col("volume") > 0)
        & (
            (pl.col("high") > pl.col("up") + _HALF_CENT)
            | (pl.col("low") < pl.col("down") - _HALF_CENT)
        )
    ).fill_null(False)
    rows = rows.with_columns(beyond=beyond & ~pl.col("new")).with_columns(
        unlimited=pl.col("new") | (pl.col("beyond") & pl.col("published"))
    )
    known = pl.col("unlimited") | (pl.col("up").is_not_null() & ~pl.col("beyond"))
    traded_past = rows.filter(pl.col("beyond") & pl.col("published"))["symbol"].sort().to_list()
    if traded_past:
        logger.info(
            "limit_prices: %s traded beyond the band, so without limits: %s", day, traded_past
        )
    left_out = rows.filter(~known)["symbol"].sort().to_list()
    if left_out:
        logger.warning(
            "limit_prices: %s has no usable previous close for %d stock(s), left out: %s",
            day,
            len(left_out),
            ", ".join(left_out[:10]),
        )
    exchange = pl.col("symbol").str.slice(-2)
    high = {name: values[0] for name, values in UNLIMITED.items()}
    low = {name: values[1] for name, values in UNLIMITED.items()}
    return (
        rows.filter(known)
        .select(
            "symbol",
            "trade_date",
            up_limit=pl.when("unlimited")
            .then(exchange.replace_strict(high, return_dtype=pl.Float64))
            .otherwise(pl.col("up")),
            down_limit=pl.when("unlimited")
            .then(exchange.replace_strict(low, return_dtype=pl.Float64))
            .otherwise(pl.col("down")),
        )
        .sort("symbol")
    )
