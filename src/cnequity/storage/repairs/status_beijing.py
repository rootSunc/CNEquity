"""Replace a withdrawn Beijing delisting inference only where the stock traded."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.market_profile import exchange_start
from cnequity.domain.schemas import with_provenance
from cnequity.domain.trading_status import (
    DELISTED_SOURCE,
    DERIVED_TRADED_SOURCE,
    STATUS_DELISTED,
    STATUS_NORMAL,
)
from cnequity.quality.trading_status_coverage import KEY
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.instruments import beijing_trade_evidence
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext, revision_store
from cnequity.storage.repairs.publish import publish_repair

_INPUTS = ("trading_status", "instruments", "daily_bars")


def _proven_keys(config: Config, start: date, end: date, context: ReadContext) -> pl.DataFrame:
    empty = pl.DataFrame(schema={"symbol": pl.String, "trade_date": pl.Date})
    if not all(has_dataset(config, name, context=context) for name in _INPUTS):
        return empty

    # Inspect all sources for the key before filtering to the inference. Never
    # overwrite an independent status, including a suspension or ST reading.
    status = scan_dataset(
        config, "trading_status", context=context, partition_col="trade_date", start=start, end=end
    )
    candidates = (
        status.filter(pl.col("symbol").str.ends_with(".BJ"))
        .filter(pl.len().over(KEY) == 1)
        .filter(
            (pl.col("source") == DELISTED_SOURCE)
            & (pl.col("status") == STATUS_DELISTED)
            & ~pl.col("is_trading")
        )
        .select(KEY)
        .collect()
    )
    if candidates.is_empty():
        return empty

    instruments = scan_dataset(
        config, "instruments", context=context, hive=False, canonical="instruments"
    )
    if not {"source", "asset_type", "list_date", "delist_date"} <= set(
        instruments.collect_schema()
    ):
        return empty
    live = instruments.filter(
        (pl.col("source") == "bse")
        & (pl.col("asset_type") == "stock")
        & pl.col("list_date").is_not_null()
        & pl.col("delist_date").is_null()
    ).select("symbol", exchange_start(pl.col("list_date")).alias("listed"))
    bars = scan_dataset(
        config,
        "daily_bars",
        context=context,
        partition_col="trade_date",
        start=start,
        end=end,
        symbols=candidates["symbol"].unique().to_list(),
        canonical="daily_bars",
    )
    if not {"volume", "close", "source"} <= set(bars.collect_schema()):
        return empty
    return (
        candidates.lazy()
        .join(live, on="symbol")
        .filter(pl.col("trade_date") >= pl.col("listed"))
        .join(bars.filter(beijing_trade_evidence()), on=KEY, how="semi")
        .select(KEY)
        .sort(KEY)
        .collect()
    )


def repair_beijing_delisted_status(
    config: Config, *, start: date, end: date, apply: bool = False
) -> dict:
    """Preview or atomically replace inferred delistings backed by a same-day print.

    The corrected master alone is insufficient. A print proves trading but
    says nothing about ST. Archive the old rows and pin all three inputs at
    publication so a newer correction cannot be overwritten by this plan.
    """
    if end < start:
        raise ValueError("end must not be before start")
    with planned_on(config):
        context = ReadContext.capture(config, _INPUTS, {})
        keys = _proven_keys(config, start, end, context)
        report = {
            "applied": False,
            "rows": keys.height,
            "symbols": keys["symbol"].n_unique(),
            "by_date": {
                str(day): n
                for day, n in keys.group_by("trade_date").len().sort("trade_date").iter_rows()
            },
            "input_revisions": dict(context.revisions),
        }
        if not apply or keys.is_empty():
            return report
        rows = with_provenance(
            keys.with_columns(
                pl.lit(True).alias("is_trading"),
                pl.lit(STATUS_NORMAL).alias("status"),
                pl.lit(None, dtype=pl.Boolean).alias("risk_warning"),
            ),
            source=DERIVED_TRADED_SOURCE,
            data_version="v1",
        )

        def replace(frame: pl.DataFrame) -> pl.DataFrame:
            if not frame["trade_date"].is_between(start, end).any():
                return frame
            return frame.update(rows, on=KEY, include_nulls=True)

        report.update(
            publish_repair(
                config,
                revision_store(config),
                "trading_status",
                keep=replace,
                reason="status_beijing_delisted",
                metadata={"rows": keys.height, "by_date": report["by_date"]},
                input_revisions=dict(context.revisions),
            )
        )
        report["applied"] = True
        return report
