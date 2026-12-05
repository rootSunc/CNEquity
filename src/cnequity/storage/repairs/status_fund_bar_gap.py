"""Remove the ``derived_bar_gap`` halts the derive once stamped on funds.

The derive read every session without a print as a halt. A thin LOF/ETF
simply does not trade on some days: 409 of 772 exchange-proven no-print fund
sessions were stored as suspended (2026-12). The derive no longer writes fund
rows; this drops the ones already published. Nothing is added: a dropped key
has another source's row already, or has no status.
"""

from __future__ import annotations

import polars as pl

from cnequity.config import Config
from cnequity.domain.trading_status import DERIVED_BAR_GAP_SOURCE
from cnequity.query.parquet_scan import scan_parquet_root
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import publish_repair, repair_root, scan_published
from cnequity.storage.revisions import RevisionStore

DATASET = "trading_status"
_KEY = ["symbol", "trade_date", "source"]


def fund_symbols(config: Config) -> set[str]:
    """Symbols the committed instruments list as funds."""
    scan = scan_published(config, "instruments")
    if scan is None or "asset_type" not in scan.collect_schema().names():
        return set()
    frame = scan.filter(pl.col("asset_type") == "etf").select("symbol").unique().collect()
    return set(frame["symbol"].to_list())


def repair_status_fund_bar_gap(config: Config, *, apply: bool = False) -> dict:
    """Plan (default) or publish the removal of fund ``derived_bar_gap`` rows."""
    with planned_on(config):
        return _repair_planned(config, apply=apply)


def _repair_planned(config: Config, *, apply: bool) -> dict:
    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
    base = repair_root(config, store, DATASET, register=apply)
    report: dict = {"applied": False, "rows": 0}
    if base is None:
        report["note"] = "no trading_status data; nothing to repair"
        return report
    funds = sorted(fund_symbols(config))
    plan = (
        scan_parquet_root(base, partition_col="trade_date")
        .filter((pl.col("source") == DERIVED_BAR_GAP_SOURCE) & pl.col("symbol").is_in(funds))
        .select(_KEY)
        .unique()
        .collect()
    )
    report["rows"] = plan.height
    report["symbols"] = plan["symbol"].n_unique()
    report["by_year"] = {
        str(year): count
        for year, count in plan.group_by(pl.col("trade_date").dt.year())
        .len()
        .sort("trade_date")
        .iter_rows()
    }
    if not apply or plan.is_empty():
        return report
    marked = plan.with_columns(pl.lit(True).alias("_fund_gap"))

    def rebuild(frame: pl.DataFrame) -> pl.DataFrame:
        flagged = frame.join(marked, on=_KEY, how="left")
        hit = pl.col("_fund_gap").fill_null(False)
        if flagged.filter(hit).is_empty():
            return frame
        return flagged.filter(~hit).drop("_fund_gap")

    report.update(
        publish_repair(
            config,
            store,
            DATASET,
            keep=rebuild,
            reason="status_fund_bar_gap",
            metadata={"rows": plan.height, "symbols": report["symbols"]},
        )
    )
    report["applied"] = True
    return report
