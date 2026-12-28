"""Date old financial statements by their own report instead of the next year's.

EastMoney's results table and F10 statements carry the date a period was last
republished. For most reports before 2010 that is the following year's, so an
``as_of`` read saw FY2008 only once FY2009 was out. ``filing_dates`` knows the
real day for nearly all of them, and new rows are dated by it as they are
fetched; this moves the rows already stored.

A row moves only when it is the fact's earliest, carries a vendor's date for an
old period, and is later than the report itself. A restatement or correction
stays where it is, and a period whose filing day nothing records keeps its late
date: late hides a figure for a while, an invented date would leak it.
"""

from __future__ import annotations

import logging

import polars as pl

from cnequity.config import Config
from cnequity.domain.financial_statements import (
    DATASET,
    dated_after_filing,
    filing_dates,
    redate_to_filing,
)
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import publish_repair
from cnequity.storage.revisions import RevisionStore

logger = logging.getLogger(__name__)

_COLUMNS = (
    "symbol",
    "report_period",
    "statement_type",
    "item_code",
    "announce_date",
    "source",
    "evidence",
    "fetched_at",
)


SCHEDULE = "earnings_disclosure_schedule"


def known_filings(
    config: Config,
    *,
    periods: list[str] | None = None,
    facts: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """``filing_dates`` for *periods* (every one when ``None``), read offline.

    *facts* are F10 facts just fetched (``f10.FACT_SCHEMA``): on a first
    backfill they date each other before the lake holds any.
    """
    wanted = pl.lit(True) if periods is None else pl.col("report_period").is_in(periods)
    schedule = None
    if has_dataset(config, SCHEDULE):
        schedule = (
            scan_dataset(config, SCHEDULE)
            .filter(wanted)
            .select("symbol", "report_period", "actual_date")
            .collect()
        )
    dated = []
    if has_dataset(config, DATASET):
        lake = scan_dataset(config, DATASET)
        if "vintage_kind" in lake.collect_schema().names():
            dated.append(
                lake.filter(
                    wanted
                    & (pl.col("source") == "eastmoney_f10")
                    & (pl.col("vintage_kind") == "reconstructed")
                )
                .group_by("symbol", "report_period", "announce_date")
                .agg()
                .rename({"announce_date": "notice_date"})
                .collect(engine="streaming")
            )
    if facts is not None and not facts.is_empty():
        dated.append(facts.select("symbol", "report_period", "notice_date").unique())
    listed = None
    if has_dataset(config, "instruments"):
        listed = (
            scan_dataset(config, "instruments", canonical="instruments")
            .select("symbol", "list_date")
            .drop_nulls()
            .collect()
        )
    return filing_dates(schedule, pl.concat(dated) if dated else None, listed)


def _plan(config: Config, filings: pl.DataFrame) -> pl.DataFrame:
    """Per report period: the facts to move, their reports and the median days late."""
    rows = scan_dataset(config, DATASET)
    if "evidence" not in rows.collect_schema().names():
        rows = rows.with_columns(pl.lit(None, dtype=pl.Int8).alias("evidence"))
    return (
        dated_after_filing(rows.select(_COLUMNS), filings)
        .group_by("report_period")
        .agg(
            pl.len().alias("facts"),
            pl.col("symbol").n_unique().alias("reports"),
            (pl.col("announce_date") - pl.col("filing_date"))
            .dt.total_days()
            .median()
            .alias("median_days_late"),
        )
        .sort("report_period")
        .collect(engine="streaming")
    )


def repair_statement_dates(config: Config, *, apply: bool = False) -> dict:
    """Preview (default) or publish the re-dated rows; offline, one revision.

    Every row keeps its value, source and observation time, none is added or
    dropped, and the rows as they were are archived under ``meta/repairs``.
    """
    with planned_on(config):
        report: dict = {"applied": False, "rows": 0, "periods": []}
        if not has_dataset(config, DATASET):
            return report
        filings = known_filings(config)
        if filings.is_empty():
            return report
        plan = _plan(config, filings)
        report |= {"rows": int(plan["facts"].sum()), "periods": plan.to_dicts()}
        if not apply or plan.is_empty():
            return report
        labels = {f"report_period={period}" for period in plan["report_period"]}
        store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
        published = publish_repair(
            config,
            store,
            DATASET,
            keep=lambda frame: redate_to_filing(frame, filings),
            reason="statement-dates",
            metadata={"facts": report["rows"], "filing_dates": [SCHEDULE, "eastmoney_f10"]},
            partitions=labels,
        )
        return report | published | {"applied": True}
