"""Instrument list dates from baostock's ``query_stock_basic``.

One request answers every SH/SZ stock and ETF listing date. EastMoney's push2
clist used to fill what baostock left null (mostly Beijing names and listings
too new for it); it was removed with push2 (2026-11-29), so those stay null
until another source carries them.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.source_routes import source_enabled

logger = logging.getLogger(__name__)


def _baostock_list_dates(
    config: Config, basics_source: Callable[[], pl.DataFrame] | None = None
) -> dict[str, date]:
    """SH/SZ stock and ETF listing dates from one baostock query; {} on failure."""
    if not source_enabled(config, "baostock"):
        return {}
    try:
        if basics_source is None:
            from cnequity.datasets.instruments.baostock import fetch_instrument_basics

            basics = fetch_instrument_basics(config=config)
        else:
            basics = basics_source()
    except Exception as exc:  # noqa: BLE001 — enrichment is best-effort
        logger.warning("baostock instrument list_date lookup failed: %s", exc)
        return {}
    if basics.is_empty():
        return {}
    # A future ipoDate is an announced IPO, not a listing; leave it null so the
    # not-yet-listed placeholder logic still sees it as unlisted.
    known = basics.filter(pl.col("list_date").is_not_null() & (pl.col("list_date") <= date.today()))
    return dict(zip(known["symbol"].to_list(), known["list_date"].to_list(), strict=True))


def _fill_list_dates(df: pl.DataFrame, date_map: dict[str, date]) -> pl.DataFrame:
    if not date_map:
        return df
    enrich = pl.DataFrame(
        {"symbol": list(date_map.keys()), "_list_date_fill": list(date_map.values())},
        schema={"symbol": pl.Utf8, "_list_date_fill": pl.Date},
    )
    merged = df.join(enrich, on="symbol", how="left")
    return merged.with_columns(
        pl.coalesce(pl.col("list_date"), pl.col("_list_date_fill")).alias("list_date")
    ).drop("_list_date_fill")


def enrich_instrument_list_dates(
    config: Config,
    df: pl.DataFrame,
    *,
    basics_source: Callable[[], pl.DataFrame] | None = None,
) -> pl.DataFrame:
    """Fill null list_date on *df* from baostock.

    *basics_source* lets a caller that also needs baostock's instrument basics
    share one query instead of making the ~90s request twice.
    """
    if df.is_empty() or df.filter(pl.col("list_date").is_null()).is_empty():
        return df
    return _fill_list_dates(df, _baostock_list_dates(config, basics_source))
