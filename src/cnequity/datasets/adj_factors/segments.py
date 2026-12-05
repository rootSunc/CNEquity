"""Adjustment factors as segments: one row per run of sessions sharing a factor.

A symbol's hfq factor changes only on an ex-date, so the per-session table
repeats the same value for years. A segment holds a factor from ``valid_from``
through ``valid_through``; the last segment's ``valid_through`` is the session
the factor was last confirmed for, so "no factor for this bar" still means
what it meant per session.

Both functions are pure. ``expand_segments`` needs the sessions to expand
onto: a segment knows its date span, not which days in it were sessions.
"""

from __future__ import annotations

import polars as pl

#: The columns a run of sessions must share to be one segment. ``fetched_at``
#: is left out: it moves every day, and a segment keeps its latest value.
SEGMENT_KEY = ("symbol", "adjust_type", "factor", "source", "data_version")

SEGMENT_SCHEMA = {
    "symbol": pl.Utf8,
    "adjust_type": pl.Utf8,
    "valid_from": pl.Date,
    "valid_through": pl.Date,
    "factor": pl.Float64,
    "source": pl.Utf8,
    "data_version": pl.Utf8,
    "fetched_at": pl.Datetime("us", "UTC"),
}


def to_segments(rows: pl.DataFrame) -> pl.DataFrame:
    """Collapse per-session factor rows into segments.

    A new segment starts wherever a symbol's factor, source or data version
    differs from its previous session's. Values are compared exactly; no
    tolerance merges two factors a reader would see as different.
    """
    if rows.is_empty():
        return pl.DataFrame(schema=SEGMENT_SCHEMA)
    by = ["symbol", "adjust_type"]
    changed = (
        pl.any_horizontal(
            [pl.col(c).ne_missing(pl.col(c).shift(1).over(by)) for c in SEGMENT_KEY[2:]]
        )
        | pl.col("symbol").shift(1).over(by).is_null()
    )
    return (
        rows.sort([*by, "trade_date"])
        .with_columns(changed.cum_sum().over(by).alias("_segment"))
        .group_by([*by, "_segment"], maintain_order=True)
        .agg(
            pl.col("trade_date").min().alias("valid_from"),
            pl.col("trade_date").max().alias("valid_through"),
            *(pl.col(c).first() for c in SEGMENT_KEY[2:]),
            pl.col("fetched_at").max(),
        )
        .select(list(SEGMENT_SCHEMA))
        .cast(SEGMENT_SCHEMA)
    )


def expand_segments(segments: pl.DataFrame, sessions: pl.DataFrame) -> pl.DataFrame:
    """Per-session rows: each ``(symbol, trade_date)`` in *sessions* inside a segment.

    A session outside every segment of its symbol gets no row, as a session
    without a factor row had none before.
    """
    if segments.is_empty() or sessions.is_empty():
        return pl.DataFrame(
            schema={"symbol": pl.Utf8, "trade_date": pl.Date, **_ROW_TAIL},
        )
    keys = sessions.select("symbol", pl.col("trade_date").cast(pl.Date)).unique()
    starts = segments.sort("valid_from").with_columns(pl.col("valid_from").alias("trade_date"))
    return (
        keys.sort("trade_date")
        # Both sides are sorted on the date just above; polars cannot verify
        # that within ``by`` groups and would warn on every call.
        .join_asof(
            starts, on="trade_date", by="symbol", strategy="backward", check_sortedness=False
        )
        .filter(pl.col("valid_through").is_not_null())
        .filter(pl.col("trade_date") <= pl.col("valid_through"))
        .select("symbol", "trade_date", *_ROW_TAIL)
        .sort(["symbol", "trade_date"])
    )


_ROW_TAIL = {
    "adjust_type": pl.Utf8,
    "factor": pl.Float64,
    "source": pl.Utf8,
    "data_version": pl.Utf8,
    "fetched_at": pl.Datetime("us", "UTC"),
}
