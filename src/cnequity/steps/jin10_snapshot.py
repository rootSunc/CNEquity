"""What the Jin10 datasets' steps share: rolling live windows and withdrawn rows.

``economic_calendar``, ``economic_events`` and ``market_holidays`` each read a
rolling live window of 金十数据's calendar (``sources.jin10``) and publish it
as that day's snapshot.
"""

from __future__ import annotations

from datetime import date, timedelta

from cnequity.config import Config
from cnequity.domain.source_routes import require_source
from cnequity.run_scope import backfill_of
from cnequity.sources.jin10 import SOURCE
from cnequity.steps.common import SnapshotBackfillError
from cnequity.steps.http_common import (
    call_with_run_id,
    empty_ok,
    verify_raw_archive,
    write_fetched,
)


def window(trade_date: date) -> tuple[date, date]:
    """The days one rolling read covers."""
    return trade_date - timedelta(days=2), trade_date + timedelta(days=14)


def rolling_scope(trade_date: date) -> str:
    start, end = window(trade_date)
    return f"rolling:{start.isoformat()}:{end.isoformat()}"


def scan_stored(config: Config, dataset: str):
    """Scan *dataset*'s published rows, or None when it has none.

    Year files differ in columns (a backfilled year predates `withdrawn`); the
    scanner fills a column a file lacks with nulls.
    """
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return None
    return scan_dataset(config, dataset)


def with_withdrawn(config: Config, dataset: str, df, start: date, end: date):
    """Mark the window's stored events this capture no longer lists.

    Jin10 reissues a rescheduled release under a new data_id and drops the old
    one (Japan's October manufacturing PMI final: jin10:1178833 on 11-05, then
    jin10:1189668 on 11-02). The old row stays, flagged, so a reader can drop
    it without losing what was announced.
    """
    import polars as pl

    df = df.with_columns(pl.lit(False).alias("withdrawn"))
    scan = scan_stored(config, dataset)
    if scan is None:
        return df
    names = scan.collect_schema().names()
    # Columns no stored file has yet (rows from before they existed).
    scan = scan.with_columns(
        pl.lit(None, dtype=df.schema[c]).alias(c) for c in df.columns if c not in names
    )
    stored = (
        scan.filter(pl.col("event_date").is_between(start, end))
        .filter(~pl.col("withdrawn").fill_null(False))
        .filter(~pl.col("event_id").is_in(df["event_id"].implode()))
        .select(df.columns[:-1])
        .collect()
    )
    if stored.is_empty():
        return df
    gone = stored.with_columns(pl.lit(True).alias("withdrawn"))
    return pl.concat([df, gone.select(df.columns)], how="vertical_relaxed")


def jin10_snapshot(
    config: Config, trade_date: date, run_id: str, dataset: str, fetch, scope: str
) -> dict:
    """Publish *fetch*'s rolling live window as the day's snapshot; it has no history."""
    require_source(config, SOURCE, dataset=dataset)
    # Future dates are the point of the window, so there is nothing to
    # backfill by date through this step.
    if backfill_of(config).active:
        raise SnapshotBackfillError(
            f"{dataset}: backfill not supported — fetch semantics are snapshot "
            "(rolling live window)"
        )
    df = call_with_run_id(
        fetch,
        trade_date,
        pipeline_config=config,
        dataset=dataset,
        run_id=run_id,
        config=config,
    )
    empty_ok(df, dataset, trade_date)
    if dataset in {"economic_events", "economic_calendar"}:
        start, end = window(trade_date)
        df = with_withdrawn(config, dataset, df, start, end)
    return write_fetched(
        config,
        run_id,
        dataset,
        df,
        source=SOURCE,
        raw_archive_evidence=(
            verify_raw_archive(config, dataset, run_id, source=SOURCE, request_scope=scope)
            if config.should_archive_raw(dataset)
            else None
        ),
        snapshot_date=trade_date,
    )
