"""Read-only market breadth for a lake session or a fixed set of input rows."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Iterator
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_by_primary_key
from cnequity.domain.market_profile import BJ
from cnequity.domain.price_limits import (
    CHINEXT_WIDENED,
    MAIN_RISK_WARNING_WIDENED,
    limit_band_expr,
    limit_price_exprs,
    round_to_cent,
)
from cnequity.domain.security_identifiers import drop_former_code_twins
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

_HALF_CENT = 0.005
#: Closes are cents held as floats; the reference is one computed.
_SAME_PRICE = 1e-6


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


def _read_factors(config: Config, start: date, end: date) -> pl.DataFrame:
    """The back-adjusted factors of the two sessions, empty when there are none."""
    try:
        df = scan_dataset(
            config, "adj_factors", partition_col="trade_date", start=start, end=end
        ).collect()
    except FileNotFoundError:
        return pl.DataFrame()
    if not {"symbol", "trade_date", "adjust_type", "factor"}.issubset(df.columns):
        return pl.DataFrame()
    return dedupe_by_primary_key(df, "adj_factors")


def market_breadth_symbols(symbols: Iterable[str]) -> list[str]:
    """Keep A-share stocks in input order, excluding depositary receipts."""
    stocks = filter_ingest_universe(symbols, "all_a")
    return [s for s in stocks if not is_cdr_symbol(*s.rsplit(".", 1))]


def _stocks(bars: pl.DataFrame) -> pl.DataFrame:
    if bars.is_empty():
        return bars
    stocks = bars.filter(
        pl.col("symbol").is_in(market_breadth_symbols(bars["symbol"].unique().to_list()))
    )
    return drop_former_code_twins(stocks)


def _traded(today: pl.DataFrame) -> pl.DataFrame:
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
    today = _traded(_stocks(_read_bars(config, trade_date)))
    if today.is_empty():
        return pl.DataFrame()
    prev_date = _prev_trading_date(config, trade_date)
    if prev_date is None:
        return pl.DataFrame()
    prev = _read_bars(config, prev_date)
    if prev.is_empty():
        return pl.DataFrame()
    status = _read_trading_status(config, trade_date)
    factors = _read_factors(config, prev_date, trade_date)
    return _calculate(today, prev, status, factors, prev_date, trade_date)


def market_breadth_from_frames(
    bars: pl.DataFrame,
    status: pl.DataFrame,
    *,
    previous_date: date,
    trade_date: date,
    factors: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Compute breadth from an already selected snapshot without reading a lake.

    Supply unadjusted daily bars and trading status at the same cutoff. The caller
    selects the preceding trading session and checks coverage. Other dates are ignored.
    Each symbol may have only one observation per dataset and session.

    Moves and limits are measured from ``pre_close``. Where the bars lack it, pass
    ``adj_factors`` rows of both sessions as *factors*; without them an ex-date is
    measured from the unadjusted previous close.
    """
    if previous_date >= trade_date:
        raise ValueError("previous_date must precede trade_date")
    today = bars.filter(pl.col("trade_date") == trade_date)
    prev = bars.filter(pl.col("trade_date") == previous_date)
    states = status.filter(pl.col("trade_date") == trade_date)
    if factors is None:
        factors = pl.DataFrame()
    else:
        factors = factors.filter(
            pl.col("trade_date").is_in([previous_date, trade_date])
            & (pl.col("adjust_type") == "hfq")
        )
        if factors.select("symbol", "trade_date").is_duplicated().any():
            raise ValueError("duplicate market breadth input for a symbol and session")
    for frame in (today, prev, states):
        if frame["symbol"].n_unique() != frame.height:
            raise ValueError("duplicate market breadth input for a symbol and session")
    today = _traded(_stocks(today))
    if today.is_empty() or prev.is_empty():
        return pl.DataFrame()
    if not states.is_empty():
        states = states.select("symbol", risk_warning_expr(states.columns).alias("risk_warning"))
    return _calculate(today, prev, states, factors, previous_date, trade_date)


def _with_reference(
    today: pl.DataFrame,
    prev: pl.DataFrame,
    factors: pl.DataFrame,
    prev_date: date,
    trade_date: date,
) -> pl.DataFrame:
    """Add ``reference``: the price the exchange measures the day's move from.

    ``pre_close`` where a source gave it. K-line history has none, so there the
    previous close is taken through the day's factor step, which is 1 except on
    an ex-date.
    """
    if "pre_close" not in today.columns:
        today = today.with_columns(pl.lit(None, dtype=pl.Float64).alias("pre_close"))
    joined = today.select("symbol", "close", "trade_date", "pre_close").join(
        prev.select("symbol", pl.col("close").alias("prev_close")), on="symbol", how="inner"
    )
    step = pl.lit(1.0)
    if not factors.is_empty():
        factors = factors.filter((pl.col("adjust_type") == "hfq") & (pl.col("factor") > 0))
        for day, name in ((prev_date, "prev_factor"), (trade_date, "factor")):
            of_day = factors.filter(pl.col("trade_date") == day)
            joined = joined.join(
                of_day.select("symbol", pl.col("factor").alias(name)), on="symbol", how="left"
            )
        step = pl.col("prev_factor") / pl.col("factor")
    return joined.with_columns(
        pl.coalesce(
            pl.when(pl.col("pre_close") > 0).then(pl.col("pre_close")),
            round_to_cent(pl.col("prev_close") * step),
            pl.col("prev_close"),
        ).alias("reference")
    ).filter(pl.col("prev_close") > 0)


def _between(config: Config, dataset: str, start: date, end: date) -> pl.DataFrame:
    try:
        df = (
            scan_dataset(config, dataset, partition_col="trade_date", start=start, end=end)
            .filter(pl.col("trade_date").is_between(start, end))
            .collect()
        )
    except FileNotFoundError:
        return pl.DataFrame()
    return df if df.is_empty() else dedupe_by_primary_key(df, dataset)


def _by_day(frame: pl.DataFrame, required: Iterable[str]) -> dict[date, pl.DataFrame]:
    if frame.is_empty() or not set(required).issubset(frame.columns):
        return {}
    return {key[0]: rows for key, rows in frame.partition_by("trade_date", as_dict=True).items()}


def _breadth_frame(
    trade_date: date,
    total: int,
    advance: int,
    decline: int,
    flat: int,
    limit_up: int,
    limit_down: int,
) -> pl.DataFrame:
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
    return pl.DataFrame(
        [
            {"trade_date": trade_date, "metric_id": metric_id, "value": val}
            for metric_id, val in values.items()
        ]
    )


def compute_market_breadth_days(
    config: Config, days: Iterable[date]
) -> Iterator[tuple[date, pl.DataFrame]]:
    """:func:`compute_market_breadth` for many sessions, reading the inputs a year at a time.

    Yields every day asked for, in order, with an empty frame where that
    function returns one.
    """
    wanted = sorted(set(days))
    if not wanted:
        return
    calendar = _between(config, "trading_calendar", date.min, wanted[-1])
    if {"trade_date", "is_trading"}.issubset(calendar.columns):
        sessions = calendar.filter("is_trading")["trade_date"].unique().sort().to_list()
    else:
        sessions = []

    def session_before(day: date) -> date | None:
        at = bisect_left(sessions, day)
        return sessions[at - 1] if at else None

    empty = pl.DataFrame()
    for year in sorted({day.year for day in wanted}):
        of_year = [day for day in wanted if day.year == year]
        first, last = session_before(of_year[0]) or of_year[0], of_year[-1]
        every = _between(config, "daily_bars", first, last)
        if not {"symbol", "trade_date"}.issubset(every.columns):
            yield from ((day, empty) for day in of_year)
            continue
        with_bars = set(every["trade_date"].unique().to_list())
        stocks = _stocks(every)
        traded_days = (
            set(_traded(stocks)["trade_date"].unique().to_list())
            if not stocks.is_empty()
            else set()
        )
        day_pairs: list[tuple[date, date, float | None]] = []
        for day in of_year:
            prior = session_before(day)
            if prior is not None and day in traded_days and prior in with_bars:
                day_pairs.append((day, prior, BJ.era_on(day).price_limit))
        if not day_pairs:
            yield from ((day, empty) for day in of_year)
            continue

        day_map = pl.DataFrame(
            {
                "trade_date": [d for d, _, _ in day_pairs],
                "_prev_date": [p for _, p, _ in day_pairs],
                "_bj_limit": [lim for _, _, lim in day_pairs],
            },
            schema={"trade_date": pl.Date, "_prev_date": pl.Date, "_bj_limit": pl.Float64},
        )
        today_all = _traded(stocks)
        if "pre_close" not in today_all.columns:
            today_all = today_all.with_columns(pl.lit(None, dtype=pl.Float64).alias("pre_close"))
        joined = (
            today_all.select("symbol", "close", "trade_date", "pre_close")
            .join(day_map, on="trade_date", how="inner")
            .join(
                stocks.select(
                    "symbol",
                    pl.col("trade_date").alias("_prev_date"),
                    pl.col("close").alias("prev_close"),
                ),
                on=["symbol", "_prev_date"],
                how="inner",
            )
        )
        factors_raw = _between(config, "adj_factors", first, last)
        step = pl.lit(1.0)
        if not factors_raw.is_empty() and {
            "symbol",
            "trade_date",
            "adjust_type",
            "factor",
        }.issubset(factors_raw.columns):
            hfq = factors_raw.filter(
                (pl.col("adjust_type") == "hfq") & (pl.col("factor") > 0)
            ).select("symbol", "trade_date", "factor")
            if not hfq.is_empty():
                joined = joined.join(
                    hfq.rename({"trade_date": "_prev_date", "factor": "prev_factor"}),
                    on=["symbol", "_prev_date"],
                    how="left",
                ).join(
                    hfq,
                    on=["symbol", "trade_date"],
                    how="left",
                )
                step = pl.col("prev_factor") / pl.col("factor")
        joined = joined.with_columns(
            pl.coalesce(
                pl.when(pl.col("pre_close") > 0).then(pl.col("pre_close")),
                round_to_cent(pl.col("prev_close") * step),
                pl.col("prev_close"),
            ).alias("reference")
        ).filter(pl.col("prev_close") > 0)

        states = _between(config, "trading_status", of_year[0], last)
        if not states.is_empty() and {"symbol", "trade_date", "status"}.issubset(states.columns):
            states = states.select(
                "symbol", "trade_date", risk_warning_expr(states.columns).alias("risk_warning")
            )
            joined = joined.join(states, on=["symbol", "trade_date"], how="left")
        else:
            joined = joined.with_columns(pl.lit(None, dtype=pl.Boolean).alias("risk_warning"))

        name = pl.col("symbol")
        main = (
            pl.when(
                (pl.col("trade_date") < MAIN_RISK_WARNING_WIDENED)
                & pl.col("risk_warning").fill_null(False)
            )
            .then(0.05)
            .otherwise(0.10)
        )
        chinext = pl.when(pl.col("trade_date") >= CHINEXT_WIDENED).then(0.20).otherwise(main)
        band = (
            pl.when(name.str.ends_with(f".{BJ.exchange}"))
            .then(pl.col("_bj_limit"))
            .when(name.str.starts_with("68"))
            .then(0.20)
            .when(name.str.starts_with("30"))
            .then(chinext)
            .otherwise(main)
        )
        upper, lower = limit_price_exprs(pl.col("reference"), band)
        at = pl.col("close")
        move = at - pl.col("reference")
        agg = (
            joined.group_by("trade_date")
            .agg(
                pl.len().alias("total"),
                (move > _SAME_PRICE).sum().alias("advance"),
                (move < -_SAME_PRICE).sum().alias("decline"),
                (move.abs() <= _SAME_PRICE).sum().alias("flat"),
                ((at - upper).abs() < _HALF_CENT).fill_null(False).sum().alias("limit_up"),
                ((at - lower).abs() < _HALF_CENT).fill_null(False).sum().alias("limit_down"),
            )
            .iter_rows(named=True)
        )
        by_day = {
            row["trade_date"]: _breadth_frame(
                row["trade_date"],
                int(row["total"]),
                int(row["advance"]),
                int(row["decline"]),
                int(row["flat"]),
                int(row["limit_up"]),
                int(row["limit_down"]),
            )
            for row in agg
        }
        valid_days = {d for d, _, _ in day_pairs}
        for day in of_year:
            if day not in valid_days:
                yield day, empty
            else:
                yield day, by_day.get(day, _breadth_frame(day, 0, 0, 0, 0, 0, 0))


def _calculate(
    today: pl.DataFrame,
    prev: pl.DataFrame,
    status: pl.DataFrame,
    factors: pl.DataFrame,
    prev_date: date,
    trade_date: date,
) -> pl.DataFrame:
    joined = _with_reference(today, prev, factors, prev_date, trade_date)
    if status.is_empty():
        joined = joined.with_columns(pl.lit(None, dtype=pl.Boolean).alias("risk_warning"))
    else:
        joined = joined.join(status.select(["symbol", "risk_warning"]), on="symbol", how="left")
    upper, lower = limit_price_exprs(pl.col("reference"), limit_band_expr(trade_date))
    # A close beyond a limit proves the session had none (a new listing's first
    # days, the first day of a delisting period), so only a close *at* it counts.
    at = pl.col("close")
    move = at - pl.col("reference")
    stats = joined.select(
        pl.len().alias("total"),
        (move > _SAME_PRICE).sum().alias("advance"),
        (move < -_SAME_PRICE).sum().alias("decline"),
        (move.abs() <= _SAME_PRICE).sum().alias("flat"),
        ((at - upper).abs() < _HALF_CENT).fill_null(False).sum().alias("limit_up"),
        ((at - lower).abs() < _HALF_CENT).fill_null(False).sum().alias("limit_down"),
    ).row(0, named=True)
    return _breadth_frame(
        trade_date,
        int(stats["total"]),
        int(stats["advance"] or 0),
        int(stats["decline"] or 0),
        int(stats["flat"] or 0),
        int(stats["limit_up"] or 0),
        int(stats["limit_down"] or 0),
    )
