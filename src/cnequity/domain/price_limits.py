"""Daily price limits of A-share stocks, by board, risk-warning state and date.

The exchanges set a day's limits from the reference price (the previous close,
adjusted on an ex-date) and round them to the cent. Checked against Tushare's
exchange limits (2009 to 2026-11): besides sessions that had no limit, only
stocks still marked "S" (share reform unfinished, 5%) differ.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.domain.market_profile import BJ

#: ChiNext moved from the main board's limits to 20%, risk-warning stocks included.
CHINEXT_WIDENED = date(2020, 8, 24)
#: Main-board risk-warning stocks moved from 5% to the ordinary 10%.
MAIN_RISK_WARNING_WIDENED = date(2026, 7, 6)

#: From these days a new listing's first five sessions have no limit, by board.
STAR_OPENED = date(2019, 7, 22)
MAIN_REGISTRATION = date(2023, 4, 10)
#: Sessions without a limit after listing in Shanghai and Shenzhen; Beijing has one.
UNLIMITED_SESSIONS = 5

#: What the exchanges publish for a session without limits: ``(upper, lower)``.
UNLIMITED = {"SH": (99999.999, 0.01), "SZ": (999999.999, 0.01), "BJ": (99999.99, None)}

#: The band of a stock whose share reform is unfinished ("S" before its name).
REFORM_PENDING_BAND = 0.05

_TICK = 0.01
#: Keeps a product such as 10.05 * 1.1 on its own side of a rounding boundary.
_NOISE = 1e-6


def limit_band_expr(
    day: date | pl.Expr, *, symbol: str = "symbol", risk_warning: str = "risk_warning"
) -> pl.Expr:
    """The limit on *day* as a fraction; null where the market had none.

    *day* is one session, or an expression such as ``pl.col("trade_date")`` for
    rows of many.
    """
    name = pl.col(symbol)
    on = day if isinstance(day, pl.Expr) else pl.lit(day)
    warned = pl.col(risk_warning).fill_null(False) & (on < MAIN_RISK_WARNING_WIDENED)
    main = pl.when(warned).then(0.05).otherwise(0.10)
    chinext = pl.when(on >= CHINEXT_WIDENED).then(0.20).otherwise(main)
    beijing = pl.coalesce(
        pl.when(on.is_between(era.start or date.min, era.end or date.max)).then(
            pl.lit(era.price_limit, dtype=pl.Float64)
        )
        for era in BJ.eras
    )
    return (
        pl.when(name.str.ends_with(f".{BJ.exchange}"))
        .then(beijing)
        .when(name.str.starts_with("68"))
        .then(0.20)
        .when(name.str.starts_with("30"))
        .then(chinext)
        .otherwise(main)
    )


def round_to_cent(price: pl.Expr) -> pl.Expr:
    """Half up, as the exchanges round; ``Expr.round`` does not promise that."""
    return (price * 100 + 0.5 + _NOISE).floor() / 100


def limit_price_exprs(
    reference: pl.Expr, band: pl.Expr, *, symbol: str = "symbol"
) -> tuple[pl.Expr, pl.Expr]:
    """``(upper, lower)`` limit prices.

    Shanghai and Shenzhen round to the nearest cent, Beijing towards the
    reference price. A limit is at least one tick away from it.
    """
    beijing = pl.col(symbol).str.ends_with(f".{BJ.exchange}")
    high, low = reference * (1 + band), reference * (1 - band)
    upper = (
        pl.when(beijing).then((high * 100 + _NOISE).floor() / 100).otherwise(round_to_cent(high))
    )
    lower = pl.when(beijing).then((low * 100 - _NOISE).ceil() / 100).otherwise(round_to_cent(low))
    # max/min_horizontal skip nulls, which would give a market without limits one.
    return (
        pl.when(band.is_not_null()).then(pl.max_horizontal(upper, reference + _TICK)),
        pl.when(band.is_not_null()).then(pl.min_horizontal(lower, reference - _TICK)),
    )


def reform_pending_expr(name: str = "name") -> pl.Expr:
    """Whether a short name carries the "S" of an unfinished share reform (S佳通, S*ST, SST)."""
    return pl.col(name).str.contains(r"^S(\*?ST|[^T])").fill_null(False)


def new_listing_unlimited_expr(
    *, symbol: str = "symbol", list_date: str = "list_date", age: str = "age"
) -> pl.Expr:
    """Whether a listing is too new for limits; *age* is 0 on its first session."""
    name, listed = pl.col(symbol), pl.col(list_date)
    registered = (
        pl.when(name.str.starts_with("68"))
        .then(listed >= STAR_OPENED)
        .when(name.str.starts_with("30"))
        .then(listed >= CHINEXT_WIDENED)
        .otherwise(listed >= MAIN_REGISTRATION)
    )
    return (
        pl.when(name.str.ends_with(f".{BJ.exchange}"))
        .then(pl.col(age) == 0)
        .otherwise(registered & pl.col(age).is_between(0, UNLIMITED_SESSIONS - 1))
        .fill_null(False)
    )
