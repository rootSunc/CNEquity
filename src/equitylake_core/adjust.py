"""Adjusted prices: the market's factors applied to its bars.

A market's :class:`~equitylake_core.market.Adjustment` answers one question,
the cumulative factor that turns each bar's stored price into a
backward-adjusted (``hfq``) one. Everything else is here: anchoring that
series on the read's last bar (``qfq``), folding in payouts for
``total_return``, flagging bars the market has no factor for, and writing
``adj_*`` columns beside the stored ones, which are never changed.

The factor frame has the bars' ``symbol`` and time column and ``factor``.
Two columns are optional. ``entity`` says whose factor it is when one
security trades under several symbols over time; ``qfq`` then anchors each
entity, not each symbol, on its last bar. ``share_factor`` is the part of the
factor that changes the share count (splits); with it the read also gets
``adj_volume``.
Any other column is the market's own, for its ``reinvested``; the read drops it.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date

import polars as pl

from equitylake_core.market import Adjustment, AdjustmentUnavailable, Read

__all__ = [
    "AdjustmentMissing",
    "MODES",
    "apply",
]

logger = logging.getLogger(__name__)

#: The modes every market offers. ``hfq`` and ``qfq`` use the market's standard
#: price factor, anchored on the first and on the last bar; ``total_return``
#: also reinvests cash payouts and is anchored like ``hfq``; ``split_only``
#: applies only split/spinoff price and share-count factors (no cash dividend
#: reinvestment), anchored backward like ``hfq``.
MODES = ("hfq", "qfq", "total_return", "split_only")


class AdjustmentMissing(ValueError):
    """A strict adjusted read found bars without a factor."""


def apply(
    bars: pl.DataFrame,
    adjustment: Adjustment,
    mode: str,
    *,
    prices: Sequence[str],
    time: str,
    start: date | None,
    end: date | None,
    read: Read,
    strict: bool = False,
) -> pl.DataFrame:
    """*bars* with ``adj_<price>`` columns and ``adj_is_exact``, rows in their order.

    *prices* names the per-share price columns to adjust; those absent from
    *bars* are skipped. *start* and *end* are the read's range: ``qfq``
    anchors on the last bar not after *end*. A bar the market gives no factor
    for keeps its stored price and ``adj_is_exact`` false; *strict* raises
    :class:`AdjustmentMissing` instead.
    """
    if mode not in MODES:
        raise ValueError(f"unsupported adjust type {mode!r}")
    if bars.is_empty():
        return bars
    present = [column for column in prices if column in bars.columns]
    factors = adjustment.factors(bars, start, end, read)
    shares = "share_factor" in factors.columns and "volume" in bars.columns
    if factors.is_empty():
        if strict:
            raise AdjustmentMissing(
                "adj_factors dataset is empty; cannot compute exact adjusted prices"
            )
        logger.warning("adj_factors missing; adj_is_exact=False for all rows")
        raw = [pl.col(column).alias(f"adj_{column}") for column in present]
        if shares:
            raw.append(pl.col("volume").cast(pl.Float64).alias("adj_volume"))
        return bars.with_columns(*raw, pl.lit(False).alias("adj_is_exact"))

    if mode == "split_only":
        if "split_factor" in factors.columns:
            factors = factors.with_columns(pl.col("split_factor").alias("factor"))
        elif "share_factor" in factors.columns:
            factors = factors.with_columns(pl.col("share_factor").alias("factor"))
        else:
            raise AdjustmentUnavailable("market adjustment does not provide split_only factors")
    if mode == "qfq":
        factors = _anchored(factors, bars, time, end)
    joined = bars.join(
        factors.with_columns(pl.col(time).cast(bars.schema[time])),
        on=["symbol", time],
        how="left",
    )
    if mode == "total_return":
        joined = adjustment.reinvested(joined, start, end, read)
    joined = joined.with_columns(pl.col("factor").is_not_null().alias("adj_is_exact"))
    inexact = joined.filter(~pl.col("adj_is_exact")).height
    if inexact:
        message = f"{inexact} bar row(s) missing adj_factors for adjust={mode!r}"
        if strict:
            raise AdjustmentMissing(message)
        logger.warning("%s; using factor=1.0 with adj_is_exact=False", message)
    joined = joined.with_columns(pl.col("factor").fill_null(1.0))
    adjusted = [(pl.col(column) * pl.col("factor")).alias(f"adj_{column}") for column in present]
    if shares:
        adjusted.append(
            (pl.col("volume") / pl.col("share_factor").fill_null(1.0)).alias("adj_volume")
        )
    working = [c for c in factors.columns if c not in ("symbol", time) and c in joined.columns]
    return joined.with_columns(adjusted).drop(working)


def _anchored(factors: pl.DataFrame, bars: pl.DataFrame, time: str, end: date | None):
    """*factors* divided by each owner's factor on its last bar not after *end*.

    The anchor is the latest factor at or before that bar, so a missing
    factor on the last bar makes only that bar inexact. The owner is the
    ``entity`` when the factors carry one, else the symbol.
    """
    anchor_bars = bars if end is None else bars.filter(pl.col(time) <= end)
    anchor_factors = factors if end is None else factors.filter(pl.col(time) <= end)
    if "entity" in factors.columns:
        owner = "entity"
        last = (
            anchor_bars.select("symbol", time)
            .join(
                anchor_factors.select("symbol", time, "entity").with_columns(
                    pl.col(time).cast(bars.schema[time])
                ),
                on=["symbol", time],
            )
            .group_by(owner)
            .agg(pl.col(time).max().alias("anchor_date"))
        )
    else:
        owner = "symbol"
        last = anchor_bars.group_by(owner).agg(pl.col(time).max().alias("anchor_date"))
    scaled = [column for column in ("factor", "share_factor") if column in factors.columns]
    anchors = (
        anchor_factors.join(last, on=owner)
        .filter(pl.col(time) <= pl.col("anchor_date"))
        .sort([owner, time])
        .group_by(owner, maintain_order=True)
        .last()
        .select(owner, *(pl.col(column).alias(f"_anchor_{column}") for column in scaled))
    )
    return (
        factors.join(anchors, on=owner, how="left")
        .with_columns(
            (pl.col(column) / pl.col(f"_anchor_{column}")).alias(column) for column in scaled
        )
        .drop(f"_anchor_{column}" for column in scaled)
    )
