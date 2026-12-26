"""Back-adjusted factors computed from the lake's own corporate actions.

For a market no vendor adjusts completely (Beijing: Sina's factor misses
half the cash dividends and every one before 2020), the factor is derived
from first-hand facts instead — the recorded actions and the previous close
— by the exchange's own ex-rights rule:

    reference = (prev_close - cash + allotment_ratio * allotment_price)
                / (1 + bonus + transfer + allotment_ratio)
    step      = prev_close / reference

A restructuring conversion publishes its reference price, and that price is
used as given. Each action takes effect on the security's first traded
session on or after its ex-date. The series is 1.0 at the first bar, the
level convention of the stored hfq factor.
"""

from __future__ import annotations

import polars as pl

from cnequity.domain.action_sessions import effective_session

SOURCE = "derived_actions"


def action_factor_series(
    bars: pl.DataFrame, terms: pl.DataFrame
) -> tuple[pl.DataFrame, list[dict]]:
    """``(symbol, trade_date, factor)`` rows per security, and the events skipped.

    ``bars`` needs ``symbol, trade_date, close`` for each security's traded
    sessions. ``terms`` is one row per symbol and ex-date as ``_action_terms``
    builds it (``ex_date, _dividend, _bonus, _transfer, _allotment,
    _allot_cash, _split`` and optionally ``_reference``). A reference price at
    or below zero cannot be priced; that event is skipped and reported, not
    guessed.
    """
    sessions = (
        bars.select("symbol", "trade_date", "close")
        .drop_nulls()
        .sort("symbol", "trade_date")
        .with_columns(pl.col("close").shift(1).over("symbol").alias("_prev_close"))
    )
    firsts = sessions.group_by("symbol").agg(pl.col("trade_date").min().alias("_first"))
    base = firsts.select(
        "symbol", pl.col("_first").alias("trade_date"), pl.lit(1.0).alias("factor")
    )
    if terms.is_empty():
        return base, []
    if "_reference" not in terms.columns:
        terms = terms.with_columns(pl.lit(None, dtype=pl.Float64).alias("_reference"))
    session = ["symbol", "effective_session"]
    events = (
        effective_session(terms, sessions.select("symbol", "trade_date"))
        .join(firsts, on="symbol")
        # An action on the first bar has no close before it to step from.
        .filter(pl.col("effective_session") > pl.col("_first"))
        .group_by(session)
        .agg(
            *[
                pl.col(c).fill_null(0.0).sum()
                for c in ("_dividend", "_bonus", "_transfer", "_allotment", "_allot_cash")
            ],
            pl.col("_split").fill_null(1.0).product(),
            pl.col("_reference").max(),
            pl.col("ex_date").min().alias("ex_date"),
        )
        .join(
            sessions.select(
                "symbol", pl.col("trade_date").alias("effective_session"), "_prev_close"
            ),
            on=session,
        )
        .with_columns(
            pl.when(pl.col("_reference").is_not_null())
            .then(pl.col("_reference"))
            .otherwise(
                (pl.col("_prev_close") - pl.col("_dividend") + pl.col("_allot_cash"))
                / (
                    (1.0 + pl.col("_bonus") + pl.col("_transfer") + pl.col("_allotment"))
                    * pl.col("_split")
                )
            )
            .alias("_ref_price")
        )
        .sort(session)
    )
    unpriced = events.filter(~(pl.col("_ref_price") > 0) | ~(pl.col("_prev_close") > 0))
    skipped = [
        {
            "symbol": r["symbol"],
            "ex_date": str(r["ex_date"]),
            "effective_session": str(r["effective_session"]),
        }
        for r in unpriced.iter_rows(named=True)
    ]
    steps = events.join(unpriced.select(session), on=session, how="anti").sort(session)
    return pl.concat(
        [
            base,
            steps.select(
                "symbol",
                pl.col("effective_session").alias("trade_date"),
                (pl.col("_prev_close") / pl.col("_ref_price"))
                .cum_prod()
                .over("symbol")
                .alias("factor"),
            ),
        ],
        how="vertical_relaxed",
    ), skipped
