"""Implied volatility and Greeks of a frame of option prices, whatever they are.

The lake's daily table (:mod:`cnequity.derive.option_greeks`, whose docstring
says how the forward, the expiry and the rate are chosen) passes settlements;
a live option chain passes the prices quoted now. One method, so the two can
be compared.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import polars as pl

from cnequity.domain.option_pricing import greeks, implied_vol

FALLBACK_RATE = 0.02
RATE_INDICATOR = "shibor_3m"
PARITY_STRIKES = 3

__all__ = ["FALLBACK_RATE", "PARITY_STRIKES", "RATE_INDICATOR", "compute_option_greeks"]


#: Index and ETF options settle on no traded future; their forward comes from
#: put-call parity (CFFEX index options, SSE/SZSE ETF options).
_PARITY_EXCHANGES = ["CFE", "SH", "SZ"]


def _parity_forwards(frame: pl.DataFrame) -> dict[tuple[str, date], float]:
    """Forward per (series, session) from put-call parity on settlements."""
    calls = frame.filter(pl.col("option_type") == "C").select(
        "series", "trade_date", "strike", pl.col("settle").alias("c"), "rate", "t"
    )
    puts = frame.filter(pl.col("option_type") == "P").select(
        "series", "trade_date", "strike", pl.col("settle").alias("p")
    )
    pairs = calls.join(puts, on=["series", "trade_date", "strike"], how="inner").drop_nulls(
        ["c", "p"]
    )
    if pairs.is_empty():
        return {}
    agg = (
        pairs.with_columns(
            (pl.col("c") - pl.col("p")).abs().alias("_gap"),
            (
                pl.col("strike")
                + (pl.col("rate") * pl.col("t")).exp() * (pl.col("c") - pl.col("p"))
            ).alias("_fwd"),
        )
        .sort(["series", "trade_date", "_gap"], maintain_order=True)
        .group_by(["series", "trade_date"], maintain_order=True)
        .agg(pl.col("_fwd").head(PARITY_STRIKES).median().alias("_forward"))
    )
    return {(series, day): float(fwd) for series, day, fwd in agg.iter_rows()}


def compute_option_greeks(
    options: pl.DataFrame,
    *,
    contracts: pl.DataFrame,
    futures: pl.DataFrame,
    rates: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """One row per option row with a settlement: IV and Greeks, or a status."""
    if options.is_empty():
        return pl.DataFrame()
    frame = options.select(
        "symbol", "trade_date", "exchange", "underlying_symbol", "option_type", "strike", "settle"
    ).join(
        contracts.with_columns(
            pl.when(pl.col("dates_basis") == "exchange")
            .then(pl.col("expiry_date"))
            .otherwise(None)
            .alias("expiry_date")
        ).select("symbol", "expiry_date", "exercise_style", "expiry_month")
        if "dates_basis" in contracts.columns
        else contracts.select("symbol", "expiry_date", "exercise_style", "expiry_month"),
        on="symbol",
        how="left",
    )
    frame = frame.with_columns(
        # Use the actual expiry, not the underlying delivery month, for parity.
        (pl.col("underlying_symbol") + "@" + pl.col("expiry_date").cast(pl.Utf8)).alias("series"),
        (pl.col("expiry_date") - pl.col("trade_date")).dt.total_days().alias("_days"),
        ((pl.col("expiry_date") - pl.col("trade_date")).dt.total_days())
        .clip(lower_bound=1)
        .truediv(365.0)
        .alias("t"),
    )
    if rates is not None and not rates.is_empty():
        frame = (
            frame.sort("trade_date")
            .join_asof(
                rates.select(
                    pl.col("obs_date").alias("trade_date"), (pl.col("value") / 100).alias("rate")
                ).sort("trade_date"),
                on="trade_date",
                strategy="backward",
            )
            .with_columns(
                pl.when(pl.col("rate").is_null())
                .then(pl.lit("fallback_constant"))
                .otherwise(pl.lit(RATE_INDICATOR))
                .alias("rate_source"),
                pl.col("rate").fill_null(FALLBACK_RATE),
            )
        )
    else:
        frame = frame.with_columns(
            pl.lit(FALLBACK_RATE).alias("rate"), pl.lit("fallback_constant").alias("rate_source")
        )
    settles = futures.select(
        pl.col("symbol").alias("underlying_symbol"), "trade_date", pl.col("settle").alias("_fut")
    )
    frame = frame.join(settles, on=["underlying_symbol", "trade_date"], how="left")
    forwards = _parity_forwards(
        frame.filter(pl.col("exchange").is_in(_PARITY_EXCHANGES) & pl.col("t").is_not_null())
    )
    if forwards:
        frame = frame.join(
            pl.DataFrame(
                {
                    "series": [key[0] for key in forwards],
                    "trade_date": [key[1] for key in forwards],
                    "_parity": list(forwards.values()),
                }
            ),
            on=["series", "trade_date"],
            how="left",
        )
    else:
        frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias("_parity"))
    frame = frame.with_columns(
        pl.when(pl.col("exchange").is_in(_PARITY_EXCHANGES))
        .then(pl.col("_parity"))
        .otherwise(pl.col("_fut"))
        .alias("underlying_price"),
        pl.when(pl.col("exchange").is_in(_PARITY_EXCHANGES))
        .then(pl.lit("parity"))
        .otherwise(pl.lit("future_settle"))
        .alias("forward_source"),
        pl.when(pl.col("exercise_style") == "european")
        .then(pl.lit("black76"))
        .when(pl.col("exercise_style") == "american")
        .then(pl.lit("baw"))
        .otherwise(pl.lit("unknown"))
        .alias("model"),
    )
    parts = []
    for (model,), group in frame.group_by(["model"]):
        parts.append(_solve(group, model))
    return pl.concat(parts, how="diagonal_relaxed").sort("trade_date", "symbol")


def _solve(group: pl.DataFrame, model: str) -> pl.DataFrame:
    n = group.height
    status = np.full(n, "ok", dtype=object)
    price = group["settle"].to_numpy(allow_copy=True).astype(float)
    f = group["underlying_price"].to_numpy(allow_copy=True).astype(float)
    k = group["strike"].to_numpy(allow_copy=True).astype(float)
    t = group["t"].to_numpy(allow_copy=True).astype(float)
    r = group["rate"].to_numpy(allow_copy=True).astype(float)
    is_call = (group["option_type"] == "C").to_numpy()
    days = group["_days"].to_numpy(allow_copy=True).astype(float)
    status[np.isnan(t)] = "no_expiry"
    # The expiry session prices exercise, not time: settlements sit at
    # intrinsic value (zero out of the money), so there is no IV to solve for.
    status[(days <= 0) & (status == "ok")] = "expiry_day"
    status[np.isnan(f) & (status == "ok")] = "no_underlying"
    status[(np.isnan(price) | (price <= 0)) & (status == "ok")] = "no_price"
    if model == "unknown":
        status[status == "ok"] = "no_exercise_style"
    usable = status == "ok"
    iv = np.full(n, np.nan)
    out = {name: np.full(n, np.nan) for name in ("delta", "gamma", "vega", "theta", "rho")}
    if usable.any():
        sigma, solved = implied_vol(
            model, price[usable], f[usable], k[usable], t[usable], r[usable], is_call[usable]
        )
        status[usable] = solved
        iv[usable] = sigma
        ok = usable.copy()
        ok[usable] = solved == "ok"
        if ok.any():
            values = greeks(model, f[ok], k[ok], t[ok], r[ok], iv[ok], is_call[ok])
            for name, array in values.items():
                out[name][ok] = array
    return group.select(
        "symbol", "trade_date", "underlying_symbol", "underlying_price", "forward_source",
        pl.col("t").alias("time_to_expiry"), "rate", "rate_source", "model",
    ).with_columns(
        # NaN is "no answer"; the lake stores that as null, never as NaN.
        pl.Series("iv", iv, nan_to_null=True),
        *[pl.Series(name, array, nan_to_null=True) for name, array in out.items()],
        pl.Series("status", status.astype(str)),
    )  # fmt: skip
