"""Reconcile the first traded Beijing bar with the session opening price.

TDX can carry the last close through the quiet start of a session, even
into a 5m interval with trades. A 09:25 auction reported as zero whole lots
can also be missing from the first minute's prices. The opening quote is
known by the first trade. A day's eventual high, low and close are not.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import time

import polars as pl

from cnequity.query.resample import continuous_bar_slot, resample_trade_bars

_KEYS = ["symbol", "trade_date"]
_TRADE = (pl.col("amount") > 0) | (pl.col("volume") > 0)


def _first_traded(bars: pl.DataFrame, frequency: str) -> pl.DataFrame:
    """Require the opening slot and every intervening slot, including quiet ones."""
    early = bars.filter(pl.col("symbol").str.ends_with(".BJ"))
    if frequency == "1m":
        # After an untraded start the first active 1m bar already has the
        # first print. Never move a later price back into a quiet minute.
        return early.filter((pl.col("bar_time").dt.time() == time(9, 31)) & _TRADE)
    stamp = pl.col("bar_time")
    return (
        early.sort(*_KEYS, "bar_time")
        .with_columns(_slot=stamp.cum_count().over(_KEYS))
        .filter(_TRADE)
        .unique(subset=_KEYS, keep="first")
        .filter(pl.col("_slot") == continuous_bar_slot(5))
    )


def _fine_bounds(candidates: pl.DataFrame, fine: pl.DataFrame) -> pl.DataFrame:
    """Remove a carried extreme only when the five constituent minutes prove it."""
    keys = [*_KEYS, "bar_time"]
    if fine.is_empty():
        return pl.DataFrame()
    windows = candidates.select(*_KEYS, _end="bar_time", _carried="open")
    parts = (
        fine.filter(pl.col("frequency") == "1m")
        .join(windows, on=_KEYS)
        .filter(
            (pl.col("bar_time") > pl.col("_end") - pl.duration(minutes=5))
            & (pl.col("bar_time") <= pl.col("_end"))
        )
        .filter(
            (pl.len().over(_KEYS) == 5)
            & (pl.col("bar_time").n_unique().over(_KEYS) == 5)
            & (
                (pl.col("bar_time") == pl.col("_end") - pl.duration(minutes=4))
                & ~_TRADE
                & (pl.col("open") == pl.col("_carried"))
            )
            .any()
            .over(_KEYS)
        )
    )
    if parts.is_empty():
        return pl.DataFrame()
    rolled = resample_trade_bars(parts, "5m")
    return (
        candidates.join(rolled, on=keys, suffix="_fine")
        .filter(
            (pl.col("open_fine") == pl.col("_opening"))
            & (pl.col("close_fine") == pl.col("close"))
            & (pl.col("volume_fine") == pl.col("volume"))
            & ((pl.col("amount_fine") - pl.col("amount")).abs() <= 0.01 + pl.col("amount") * 1e-6)
        )
        .select(*keys, "high_fine", "low_fine")
    )


def reconcile_beijing_openings(
    bars: pl.DataFrame,
    frequency: str,
    quotes: pl.DataFrame,
    one_minute: Callable[[pl.DataFrame], pl.DataFrame],
) -> pl.DataFrame:
    """Use only dated, unadjusted opens. Keep all timestamps and quantities."""
    if frequency not in {"1m", "5m"} or quotes.is_empty() or bars.is_empty():
        return bars
    reference = (
        quotes.filter(pl.col("open").is_finite() & (pl.col("open") > 0) & _TRADE)
        .select(*_KEYS, _opening="open")
        .filter(pl.len().over(_KEYS) == 1)
    )
    first = _first_traded(bars, frequency)
    changes = first.join(reference, on=_KEYS).filter(pl.col("open") != pl.col("_opening"))
    if changes.is_empty():
        return bars
    keys = [*_KEYS, "bar_time"]
    if frequency == "5m":
        carried = changes.filter(
            (pl.col("open") == pl.col("high")) | (pl.col("open") == pl.col("low"))
        )
        if not carried.is_empty():
            verified = _fine_bounds(carried, one_minute(carried))
            if not verified.is_empty():
                changes = changes.join(verified, on=keys, how="left").with_columns(
                    pl.when(pl.col(price) == pl.col("open"))
                    .then(pl.coalesce(price + "_fine", price))
                    .otherwise(pl.col(price))
                    .alias(price)
                    for price in ("high", "low")
                )
    # Include the auction price even if its quantity rounded to zero lots.
    updates = changes.select(
        *keys,
        open="_opening",
        high=pl.max_horizontal("high", "_opening"),
        low=pl.min_horizontal("low", "_opening"),
    )
    return bars.update(updates, on=keys)
