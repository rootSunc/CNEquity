"""The session's minute line in coarser bars: ``intraday(..., every=5)``.

Bars never straddle the lunch break: each half-session (120 minutes) is cut
from its own start, so a 30-minute bar is 9:31-10:00, ..., 13:01-13:30, and
its label is the minute it ends, as in the lake's ``minute_bars_5m`` and up.
"""

from __future__ import annotations

import polars as pl

#: Minutes a bar may span: each divides a half-session (120).
EVERY = (1, 5, 15, 30, 60)


def check_every(every: int) -> int:
    """*every* when it is one of :data:`EVERY`; else ``ValueError``."""
    if isinstance(every, bool) or every not in EVERY:
        raise ValueError(f"every must be one of {', '.join(map(str, EVERY))}, got {every!r}")
    return every


def merge_minutes(frame: pl.DataFrame, every: int) -> pl.DataFrame:
    """*frame*'s one-minute bars merged *every* at a time within each half-session.

    A bar takes its last minute's label, price and running average and the sum
    of its volumes and amounts; an amount the source does not give (Beijing)
    stays null rather than summing to zero.
    """
    check_every(every)
    if every == 1 or not frame.height:
        return frame
    afternoon = pl.col("minute").dt.hour() >= 13
    ranked = frame.with_columns(_half=afternoon).with_columns(
        _slot=pl.int_range(pl.len()).over("_half") // every
    )
    amount = pl.col("amount")
    last = [name for name in frame.columns if name not in ("volume", "amount")]
    return (
        ranked.group_by("_half", "_slot", maintain_order=True)
        .agg(
            *(pl.col(name).last() for name in last),
            pl.col("volume").sum(),
            pl.when(amount.is_not_null().any()).then(amount.sum()).alias("amount"),
        )
        .drop("_half", "_slot")
        .select(frame.columns)
    )
