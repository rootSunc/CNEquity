"""Read-only market breadth for a lake session or a fixed set of input rows."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_by_primary_key
from cnequity.domain.market_profile import BJ
from cnequity.domain.symbols import filter_ingest_universe, is_cdr_symbol
from cnequity.domain.trading_status import risk_warning_expr
from cnequity.query.parquet_scan import scan_dataset

MARKET_BREADTH_METRICS = (
    "advance_count",
    "decline_count",
    "flat_count",
    "limit_up_count",
    "limit_down_count",
    "advance_ratio",
    "total_count",
)


def _read_bars(config: Config, trade_date: date) -> pl.DataFrame:
    try:
        df = scan_dataset(
            config, "daily_bars", partition_col="trade_date", start=trade_date, end=trade_date
        ).collect()
    except FileNotFoundError:
        return pl.DataFrame()
    if all(col in df.columns for col in ("symbol", "trade_date")):
        df = dedupe_by_primary_key(df, "daily_bars")
    return df.filter(pl.col("trade_date") == trade_date)


def _prev_trading_date(config: Config, trade_date: date) -> date | None:
    try:
        cal = scan_dataset(
            config, "trading_calendar", partition_col="trade_date", end=trade_date
        ).collect()
    except FileNotFoundError:
        return None
    if cal.is_empty() or not {"trade_date", "is_trading"}.issubset(cal.columns):
        return None
    cal = dedupe_by_primary_key(cal, "trading_calendar")
    prior = cal.filter((pl.col("trade_date") < trade_date) & pl.col("is_trading")).sort(
        "trade_date", descending=True
    )
    if prior.is_empty():
        return None
    return prior["trade_date"][0]


def _read_trading_status(config: Config, trade_date: date) -> pl.DataFrame:
    """Read optional same-day status evidence without scanning all history."""
    try:
        df = scan_dataset(
            config, "trading_status", partition_col="trade_date", start=trade_date, end=trade_date
        ).collect()
    except FileNotFoundError:
        return pl.DataFrame()
    required = {"symbol", "trade_date", "status"}
    if not required.issubset(df.columns):
        return pl.DataFrame()
    df = dedupe_by_primary_key(df, "trading_status")
    # The ±5% band follows the *risk-warning* designation, which is why this
    # reads `risk_warning` rather than `status`: an ST name that halted used to
    # be stored as merely "suspended", and every one of its sessions was then
    # measured against the ±10% band.
    return df.select(
        ["symbol", "trade_date", "status", risk_warning_expr(df.columns).alias("risk_warning")]
    )


def _limit_threshold(symbol: str, risk_warning: bool | None) -> float:
    """Return a conservative daily limit threshold for a symbol."""
    if risk_warning:
        return 0.045
    code, _, exchange = str(symbol).partition(".")
    if exchange == BJ.exchange:
        limit = BJ.era("bse").price_limit
        assert limit is not None  # the BSE era sets one
        # Half a percent under the current limit: a close at the limit rounds to it.
        return limit - 0.005
    if code.startswith("30") or code.startswith("688"):
        return 0.195
    return 0.095


def market_breadth_symbols(symbols: Iterable[str]) -> list[str]:
    """Keep A-share stocks in input order, excluding depositary receipts."""
    stocks = filter_ingest_universe(symbols, "all_a")
    return [s for s in stocks if not is_cdr_symbol(*s.rsplit(".", 1))]


def _traded_stocks(today: pl.DataFrame) -> pl.DataFrame:
    if today.is_empty():
        return today
    stocks = market_breadth_symbols(today["symbol"].unique().to_list())
    today = today.filter(pl.col("symbol").is_in(stocks))
    # A suspended security still has an OHLC placeholder in daily_bars, but
    # the lake contract marks it with volume=0 and amount=0.  Counting that
    # carried-forward close as flat would dilute every breadth ratio and make
    # ``total_count`` depend on the day's suspension population.  Breadth is
    # about names that actually traded, so remove no-trade rows before joining
    # against the prior close.  Keep this volume-based guard independent of
    # trading_status: historical status is intentionally sparse and may not
    # exist yet for an otherwise valid daily-bars window.
    if "volume" in today.columns:
        today = today.filter((pl.col("volume") > 0) | pl.col("volume").is_null())
    return today


def compute_market_breadth(config: Config, trade_date: date) -> pl.DataFrame:
    """Read the publisher's inputs and compute one session without publishing it."""
    today = _traded_stocks(_read_bars(config, trade_date))
    if today.is_empty():
        return pl.DataFrame()
    prev_date = _prev_trading_date(config, trade_date)
    if prev_date is None:
        return pl.DataFrame()
    prev = _read_bars(config, prev_date)
    if prev.is_empty():
        return pl.DataFrame()
    return _calculate(today, prev, _read_trading_status(config, trade_date), trade_date)


def market_breadth_from_frames(
    bars: pl.DataFrame, status: pl.DataFrame, *, previous_date: date, trade_date: date
) -> pl.DataFrame:
    """Compute breadth from an already selected snapshot without reading a lake.

    Supply unadjusted daily bars and trading status at the same cutoff. The caller
    selects the preceding trading session and checks coverage. Other dates are ignored.
    Each symbol may have only one observation per dataset and session.
    """
    if previous_date >= trade_date:
        raise ValueError("previous_date must precede trade_date")
    today = bars.filter(pl.col("trade_date") == trade_date)
    prev = bars.filter(pl.col("trade_date") == previous_date)
    states = status.filter(pl.col("trade_date") == trade_date)
    for frame in (today, prev, states):
        if frame["symbol"].n_unique() != frame.height:
            raise ValueError("duplicate market breadth input for a symbol and session")
    today = _traded_stocks(today)
    if today.is_empty() or prev.is_empty():
        return pl.DataFrame()
    if not states.is_empty():
        states = states.select("symbol", risk_warning_expr(states.columns).alias("risk_warning"))
    return _calculate(today, prev, states, trade_date)


def _calculate(
    today: pl.DataFrame, prev: pl.DataFrame, status: pl.DataFrame, trade_date: date
) -> pl.DataFrame:
    joined = today.select(["symbol", "close", "trade_date"]).join(
        prev.select(["symbol", pl.col("close").alias("prev_close")]),
        on="symbol",
        how="inner",
    )
    if status.is_empty():
        joined = joined.with_columns(pl.lit(None, dtype=pl.Boolean).alias("risk_warning"))
    else:
        joined = joined.join(status.select(["symbol", "risk_warning"]), on="symbol", how="left")
    joined = joined.with_columns(
        ((pl.col("close") - pl.col("prev_close")) / pl.col("prev_close")).alias("pct"),
        pl.struct(["symbol", "risk_warning"])
        .map_elements(
            lambda row: _limit_threshold(row["symbol"], row["risk_warning"]),
            return_dtype=pl.Float64,
        )
        .alias("limit_threshold"),
    )
    joined = joined.filter(pl.col("prev_close") > 0)

    total = joined.height
    advance = joined.filter(pl.col("pct") > 0).height
    decline = joined.filter(pl.col("pct") < 0).height
    flat = joined.filter(pl.col("pct") == 0).height
    limit_up = joined.filter(pl.col("pct") >= pl.col("limit_threshold")).height
    limit_down = joined.filter(pl.col("pct") <= -pl.col("limit_threshold")).height
    ratio = advance / total if total else 0.0

    values = {
        "advance_count": float(advance),
        "decline_count": float(decline),
        "flat_count": float(flat),
        "limit_up_count": float(limit_up),
        "limit_down_count": float(limit_down),
        "advance_ratio": ratio,
        "total_count": float(total),
    }
    rows = [
        {"trade_date": trade_date, "metric_id": metric_id, "value": val}
        for metric_id, val in values.items()
    ]
    return pl.DataFrame(rows)
