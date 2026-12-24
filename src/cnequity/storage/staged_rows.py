"""This market's cleaning of staged rows before they are merged into the lake."""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

import polars as pl

from cnequity.domain.action_evidence import clear_invalid_payment_evidence
from cnequity.domain.canonical import dedupe_by_primary_key
from cnequity.storage.cell_decisions import decided_rows
from cnequity.storage.parquet import StagedRows

logger = logging.getLogger(__name__)


def _lake(curated_root: Path):
    """The lake whose ``curated/`` is *curated_root*, to read its datasets by name."""
    from cnequity.config import Config

    return Config(data_root=Path(curated_root).parent)


def _guard_staged_status(curated_root: Path, rows: pl.DataFrame) -> pl.DataFrame:
    """Keep an old successful staging batch from resurrecting invalid statuses."""
    from cnequity.domain.trading_status import (
        DELISTED_SOURCE,
        impossible_delistings,
        split_before_listing,
    )
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    lake = _lake(curated_root)
    if rows.is_empty() or not has_dataset(lake, "instruments"):
        return rows
    spans = scan_dataset(lake, "instruments", hive=False).collect()
    for column in ("list_date", "delist_date"):
        if column not in spans.columns:
            spans = spans.with_columns(pl.lit(None, dtype=pl.Date).alias(column))
    spans = dedupe_by_primary_key(spans, "instruments").select("symbol", "list_date", "delist_date")
    impossible = impossible_delistings(spans)
    flagged = rows.join(spans.select("symbol", "delist_date"), on="symbol", how="left")
    invalid = (pl.col("source") == DELISTED_SOURCE) & (
        pl.col("delist_date").is_null()
        | (pl.col("trade_date") < pl.col("delist_date"))
        | pl.col("symbol").is_in(sorted(impossible))
    )
    kept = flagged.filter(~invalid).drop("delist_date")
    candidates = kept.join(spans.select("symbol", "list_date"), on="symbol").filter(
        pl.col("trade_date") < pl.col("list_date")
    )
    late = kept.join(spans.select("symbol", "delist_date"), on="symbol").filter(
        pl.col("is_trading") & (pl.col("trade_date") > pl.col("delist_date"))
    )
    if not candidates.is_empty() or not late.is_empty():
        affected = sorted(set(candidates["symbol"]) | set(late["symbol"]))
        if has_dataset(lake, "daily_bars"):
            first = (
                scan_dataset(
                    lake,
                    "daily_bars",
                    partition_col="trade_date",
                    traded_only=True,
                    symbols=affected,
                )
                .group_by("symbol")
                .agg(
                    pl.col("trade_date").min().alias("first_traded"),
                    pl.col("trade_date").max().alias("last_traded"),
                )
                .collect()
            )
            spans = spans.join(first, on="symbol", how="left")
        else:
            spans = spans.with_columns(
                pl.lit(None, dtype=pl.Date).alias("first_traded"),
                pl.lit(None, dtype=pl.Date).alias("last_traded"),
            )
        kept, _ = split_before_listing(kept, spans)
        retired = spans.filter(
            pl.col("delist_date").is_not_null()
            & ~pl.col("symbol").is_in(sorted(impossible))
            & (pl.col("last_traded").is_null() | (pl.col("last_traded") <= pl.col("delist_date")))
        ).select("symbol", pl.col("delist_date").alias("_delist"))
        kept = (
            kept.join(retired, on="symbol", how="left")
            .filter(
                ~(
                    pl.col("is_trading").fill_null(False)
                    & pl.col("_delist").is_not_null()
                    & (pl.col("trade_date") > pl.col("_delist"))
                )
            )
            .drop("_delist")
        )
    if kept.height < rows.height:
        logger.warning(
            "trading_status: dropped %d staged row(s) outside the listed life",
            rows.height - kept.height,
        )
    return kept


def _keep_decided(dataset: str) -> Callable[[Path, pl.DataFrame], pl.DataFrame]:
    """Put the decided row in place of a fetched one.

    A fetch is one source's word; the decision weighed several, so a later
    fetch does not take it back. Only an undo, or a new decision, does.
    """

    def clean(curated_root: Path, rows: pl.DataFrame) -> pl.DataFrame:
        if rows.is_empty():
            return rows
        key = ["symbol", "trade_date"]
        days = rows.select(first=pl.col("trade_date").min(), last=pl.col("trade_date").max())
        first, last = days.row(0)
        decided = decided_rows(_lake(curated_root), dataset, start=first, end=last)
        decided = decided.join(rows.select(key).unique(), on=key, how="semi")
        if decided.is_empty():
            return rows
        logger.info("%s: %d fetched row(s) kept as decided", dataset, decided.height)
        return pl.concat([rows.join(decided, on=key, how="anti"), decided], how="diagonal_relaxed")

    return clean


def _clean_status(curated_root: Path, rows: pl.DataFrame) -> pl.DataFrame:
    return _keep_decided("trading_status")(curated_root, _guard_staged_status(curated_root, rows))


def _clear_invalid_payments(curated_root: Path, frame: pl.DataFrame) -> pl.DataFrame:
    # A payment before the ex-date is a source typo, not a fact, so a new row
    # never stores one.  Only staged rows are cleaned: rewriting the committed
    # side here would hide the change from the diff below and a stored typo
    # would never be republished without it.
    return clear_invalid_payment_evidence(frame)


#: This market's cleaning of a run's staged rows (see ``StagedRows``).
STAGED_ROWS: dict[str, StagedRows] = {
    # The guard reloads ``instruments`` on every call: applied once per run.
    "trading_status": StagedRows(_clean_status, whole_run=True),
    "daily_bars": StagedRows(_keep_decided("daily_bars")),
    "corporate_actions": StagedRows(_clear_invalid_payments),
}


def staged_rows_for(dataset: str) -> StagedRows | None:
    """*dataset*'s cleaning of staged rows, for ``compact_dataset(staged_rows=...)``."""
    return STAGED_ROWS.get(dataset)
