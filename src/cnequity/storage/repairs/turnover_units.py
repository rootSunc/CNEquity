"""Reconcile legacy Shanghai volume reported on a different price scale."""

from __future__ import annotations

import polars as pl

from cnequity.domain.units import turnover_defect_expr

_KEY = ["symbol", "trade_date"]
_PRICES = ["open", "high", "low", "close"]
SOURCE = "tencent_sohu_turnover"


def split_turnover_repairs(
    stored: pl.DataFrame,
    exchange: pl.DataFrame,
    tencent: pl.DataFrame,
    sohu: pl.DataFrame,
) -> pl.DataFrame:
    """Return only uniquely corroborated corrections, keeping quoted prices.

    Inputs use shares and yuan. Tencent's daily feed retains fractional lots
    and three price decimals. Sohu reports whole lots, prices in cents and
    amounts to 0.01 ten-thousand yuan. Require all four prices to identify the
    same scale, then check volume and cash independently of that inference.
    """
    for frame in (stored, exchange, tencent, sohu):
        if frame.n_unique(_KEY) != frame.height:
            raise ValueError("ambiguous daily turnover evidence")
    rows = stored.filter(
        (turnover_defect_expr() == "unit_mismatch") & pl.col("symbol").str.ends_with(".SH")
    )
    for source, peer in (("exchange", exchange), ("tencent", tencent), ("sohu", sohu)):
        columns = [*_PRICES, "volume"]
        if source != "tencent":
            columns.append("amount")
        rows = rows.join(peer.select(*_KEY, *columns), on=_KEY, how="inner", suffix=f"_{source}")

    c = pl.col
    scale = (c("close") / c("close_tencent")).round(0)
    quantity = c("volume_tencent") / scale
    cash = c("amount_sohu").round(2)
    # Some early quotations use a second volume scale, rounded to whole
    # lots. Only accept that scale when the cash interval and price bounds
    # independently imply a single integer quantity, matching Tencent.
    lots = c("volume_exchange")
    coarse = c("amount_exchange")
    unique_quantity = (
        (scale == 10)
        & (lots > 0)
        & (lots % 100 == 0)
        & (coarse > 0)
        & (coarse % 1000 == 0)
        & (cash % 100 == 0)
        & ((cash - coarse).is_between(0, 1000))
        & (((cash - 50.01) / c("high")).ceil() == quantity)
        & (((cash + 50.01) / c("low")).floor() == quantity)
        & (((lots - quantity * 50).abs() <= 50) | ((lots - quantity * 100).abs() <= 50))
        & (quantity * c("high") >= coarse)
        & (quantity * c("low") < coarse + 1000)
    )
    rows = rows.filter(
        scale.is_in([10.0, 100.0])
        & pl.all_horizontal(
            [
                (c(field) > 0)
                & (c(field) == c(f"{field}_exchange"))
                & ((c(field) / scale - c(f"{field}_tencent")).abs() <= 0.00050001)
                & ((c(f"{field}_tencent") - c(f"{field}_sohu")).abs() <= 0.00500001)
                for field in _PRICES
            ]
        )
        & (quantity > 0)
        & (quantity == quantity.floor())
        & ((c("volume_tencent") - c("volume_sohu")).abs() <= 50)
        & (((c("volume_tencent") - lots).abs() <= 50) | unique_quantity)
        & (cash > 0)
        # Some archives truncate amounts to thousands, others retain yuan.
        & (cash - c("amount_exchange")).is_between(-50.01, 1050.01)
        & cash.is_between(c("low") * quantity - 50.01, c("high") * quantity + 50.01)
    )
    # A single execution price determines the amount exactly. Otherwise
    # retain the observed amount at the published precision.
    fixed = rows.with_columns(
        quantity.cast(pl.Int64).alias("volume"),
        pl.when(c("low") == c("high"))
        .then((quantity * c("low")).round(2))
        .otherwise(cash)
        .alias("amount"),
        pl.lit(SOURCE).alias("source"),
    ).select(stored.columns)
    return fixed.filter(turnover_defect_expr().is_null()).sort(_KEY)
