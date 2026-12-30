"""Datasets once kept by Tushare alone, now read from EastMoney reports.

``earnings_forecasts``, ``pledge_stats``, ``share_repurchases`` and
``convertible_bonds``. A backfill still reads Tushare when a token is set, and
the rows it stored are kept: EastMoney adds days outside their span, and for
bonds only the terms that change and the bonds listed since.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.domain.source_routes import require_source
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of
from cnequity.sources.tushare import SOURCE as TUSHARE
from cnequity.sources.tushare import tushare_enabled
from cnequity.steps.common import load_symbols, walk_day_backfill
from cnequity.steps.http_common import run_incremental_fetched, write_fetched

SOURCE = eastmoney_reports.SOURCE


@dataclass(frozen=True)
class _Feed:
    group: str
    description: str
    date_col: str
    #: Days read per request window; ``None`` for a report read whole.
    window: int | None
    calendar_days: bool = True


FEEDS = {
    "earnings_forecasts": _Feed(
        "fundamentals",
        "Company earnings forecasts (业绩预告) by announcement date",
        "ann_date",
        window=90,
    ),
    # A plan's progress shows only until its next notice, so this one runs daily.
    "share_repurchases": _Feed(
        "capital", "Share buyback proposals and progress announcements", "ann_date", window=None
    ),
    "pledge_stats": _Feed(
        "macro_risk",
        "Weekly share-pledge totals per stock",
        "end_date",
        window=14,
        calendar_days=False,
    ),
}


def _tushare_span(config: Config, dataset: str, column: str) -> tuple[date, date] | None:
    """The first and last day *dataset* holds Tushare rows for."""
    if not has_dataset(config, dataset):
        return None
    first, last = (
        scan_dataset(config, dataset)
        .filter(pl.col("source") == TUSHARE)
        .select(pl.col(column).min().alias("first"), pl.col(column).max().alias("last"))
        .collect()
        .row(0)
    )
    return None if first is None else (first, last)


def _by_day(
    config: Config, dataset: str, feed: _Feed, until: date, run_id: str
) -> Callable[[date], pl.DataFrame]:
    """One day of *dataset*, cut from a window read once; a failed window fails all its days."""
    listed = sorted(set(load_symbols(config)))
    stored = _tushare_span(config, dataset, feed.date_col)
    reach = (date.min, date.min)
    rows = pl.DataFrame()
    failure: Exception | None = None

    def day_rows(day: date) -> pl.DataFrame:
        nonlocal reach, rows, failure
        if not reach[0] <= day <= reach[1]:
            whole = feed.window is None
            last = until if whole else min(day + timedelta(days=(feed.window or 1) - 1), until)
            reach, failure = (date.min if whole else day, max(day, last)), None
            try:
                rows = eastmoney_reports.fetch(
                    dataset, day, None if whole else reach[1], config=config, run_id=run_id
                ).filter(pl.col("symbol").is_in(listed))
            except Exception as exc:
                failure = exc
                raise
            if stored is not None:
                rows = rows.filter(~pl.col(feed.date_col).is_between(*stored))
        if failure is not None:
            raise failure
        return rows.filter(pl.col(feed.date_col) == day)

    return day_rows


def _tushare_day(config: Config, dataset: str) -> Callable[[date], pl.DataFrame]:
    from cnequity.datasets.tushare import tables

    listed = sorted(set(load_symbols(config)))
    return lambda day: tables.fetch(dataset, day, config=config).filter(
        pl.col("symbol").is_in(listed)
    )


def _run_feed(dataset: str, config: Config, trade_date: date, run_id: str) -> dict:
    feed = FEEDS[dataset]
    window = backfill_of(config)
    fetch_day: Callable[[date], pl.DataFrame]
    if window.active and tushare_enabled(config):
        source, fetch_day = TUSHARE, _tushare_day(config, dataset)
    else:
        require_source(config, SOURCE, dataset=dataset)
        until = min(window.end or trade_date, trade_date) if window.active else trade_date
        source, fetch_day = SOURCE, _by_day(config, dataset, feed, until, run_id)
    if not window.active:
        return run_incremental_fetched(
            config,
            trade_date,
            run_id,
            dataset,
            fetch_day,
            source=source,
            date_col=feed.date_col,
            allow_empty=True,
        )
    return walk_day_backfill(
        config,
        trade_date,
        run_id,
        dataset,
        fetch_day,
        source=source,
        date_col=feed.date_col,
        floor=None,
        calendar_days=feed.calendar_days,
        allow_empty_days=True,
    )


def _register(dataset: str) -> None:
    feed = FEEDS[dataset]

    def step(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
        return _run_feed(dataset, config, trade_date, run_id)

    step.__name__ = step.__qualname__ = f"step_{dataset}"
    register_step(
        dataset, group=feed.group, depends_on=["instruments"], description=feed.description
    )(step)


for _name in FEEDS:
    _register(_name)


#: Terms that move during a bond's life: the report's value wins when it gives one.
_MOVING = ("list_date", "delist_date", "coupon_rate", "conversion_price")


def merge_bonds(stored: pl.DataFrame, current: pl.DataFrame) -> pl.DataFrame:
    """The rows to write: bonds not stored yet, and stored ones whose terms moved.

    The report rewrites a redeemed bond's term, maturity and coupon with its
    last days, so a stored value stays except for the terms in ``_MOVING``,
    and a delisted bond's coupon stays too.
    """
    terms = [name for name in current.columns if name != "symbol"]
    old = stored.select("symbol", *terms)
    both = current.join(old, on="symbol", how="left", suffix="_old")
    both = both.join(old.select("symbol", held=pl.lit(True)), on="symbol", how="left")
    live = pl.col("delist_date").is_null()

    def merged(name: str) -> pl.Expr:
        new, kept = pl.col(name), pl.col(f"{name}_old")
        if name == "coupon_rate":
            new = pl.when(live | kept.is_null()).then(new)
        return pl.coalesce(new, kept) if name in _MOVING else pl.coalesce(kept, new)

    out = both.with_columns(merged(name).alias(name) for name in terms)
    moved = pl.any_horizontal(pl.col(name).ne_missing(pl.col(f"{name}_old")) for name in terms)
    return out.filter(pl.col("held").is_null() | moved).select("symbol", *terms)


@register_step(
    "convertible_bonds", group="research", description="Convertible bond terms, one row per bond"
)
def step_convertible_bonds(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    dataset = "convertible_bonds"
    if backfill_of(config).active and tushare_enabled(config):
        from cnequity.datasets.tushare.convertible_bonds import fetch_bonds

        bonds = fetch_bonds(config)
        if bonds.is_empty():
            raise SourceUnavailableError(f"{dataset}: tushare returned no rows")
        return write_fetched(config, run_id, dataset, bonds, source=TUSHARE)
    require_source(config, SOURCE, dataset=dataset)
    bonds = eastmoney_reports.fetch(dataset, trade_date, config=config, run_id=run_id)
    if bonds.is_empty():
        raise SourceUnavailableError(f"{dataset}: eastmoney returned no rows")
    stored = (
        scan_dataset(config, dataset).collect()
        if has_dataset(config, dataset)
        else pl.DataFrame(schema=DATASET_SCHEMAS[dataset])
    )
    changed = merge_bonds(stored, bonds)
    if changed.is_empty():
        return {"rows_read": bonds.height, "rows_written": 0, "status": "success"}
    return write_fetched(config, run_id, dataset, changed, source=SOURCE)
