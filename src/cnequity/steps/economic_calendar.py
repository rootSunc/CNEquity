"""The ``economic_calendar`` step: a rolling live window daily, month walks on backfill."""

from __future__ import annotations

from datetime import date, timedelta

from cnequity.config import Config
from cnequity.datasets.economic_calendar.jin10 import (
    fetch_economic_calendar,
    fetch_economic_calendar_window,
)
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of
from cnequity.sources.jin10 import SOURCE
from cnequity.steps import jin10_snapshot as shared
from cnequity.steps.http_common import (
    call_with_run_id,
    empty_ok,
    verify_raw_archive,
    write_fetched,
)


@register_step("economic_calendar", group="macro_risk")
def step_economic_calendar(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not config.sources.get(SOURCE, True):
        raise SourceUnavailableError("economic_calendar: jin10 source disabled in config")
    # The daily run is a rolling live window with future dates; a backfill
    # walks past days of the same endpoint instead.
    if backfill_of(config).active:
        return _backfill_economic_calendar(config, trade_date, run_id)
    df = call_with_run_id(
        fetch_economic_calendar,
        trade_date,
        pipeline_config=config,
        dataset="economic_calendar",
        run_id=run_id,
        config=config,
    )
    empty_ok(df, "economic_calendar", trade_date)
    window_start = trade_date - timedelta(days=2)
    window_end = trade_date + timedelta(days=14)
    df = shared.with_withdrawn(config, "economic_calendar", df, window_start, window_end)
    return write_fetched(
        config,
        run_id,
        "economic_calendar",
        df,
        source=SOURCE,
        raw_archive_evidence=(
            verify_raw_archive(
                config,
                "economic_calendar",
                run_id,
                source=SOURCE,
                request_scope=f"rolling:{window_start.isoformat()}:{window_end.isoformat()}",
            )
            if config.should_archive_raw("economic_calendar")
            else None
        ),
        snapshot_date=trade_date,
    )


CALENDAR_HISTORY_START = date(2008, 1, 1)


def _calendar_days_present(config: Config) -> set[date]:
    import polars as pl

    stored = shared.scan_stored(config, "economic_calendar")
    if stored is None:
        return set()
    # A day written before indicator_code existed is not "present": the
    # backfill refetches it so every row names its series.
    days = (
        stored.group_by("event_date")
        .agg(pl.col("indicator_code").null_count().alias("uncoded"))
        .filter(pl.col("uncoded") == 0)
        .collect()
    )
    return set(days["event_date"])


def _backfill_economic_calendar(config: Config, trade_date: date, run_id: str) -> dict:
    """Walk [start, end] month by month, fetching the days curated lacks.

    One request per day under the jin10 limiter. Each month is staged as its
    own part, so a killed walk resumes after the last compacted month. A day
    with no events is never "present", so a rerun asks for it again (cheap).
    """
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage import StagingWriter

    start = max(backfill_of(config).start or CALENDAR_HISTORY_START, CALENDAR_HISTORY_START)
    end = min(backfill_of(config).end or trade_date, trade_date)
    present = _calendar_days_present(config)
    writer = StagingWriter(config.staging_root)
    rows = months = skipped = 0
    month_start = start.replace(day=1)
    while month_start <= end:
        next_month = (month_start + timedelta(days=32)).replace(day=1)
        day, last = max(month_start, start), min(next_month - timedelta(days=1), end)
        missing = []
        while day <= last:
            if day not in present:
                missing.append(day)
            day += timedelta(days=1)
        if not missing:
            skipped += 1
        else:
            df = fetch_economic_calendar_window(
                missing[0], missing[-1], config=config, run_id=run_id
            )
            if not df.is_empty():
                part = with_provenance(
                    df, source=SOURCE, data_version=data_version_for("economic_calendar")
                )
                writer.write_batch("economic_calendar", run_id, f"bf-{month_start:%Y%m}", part)
                rows += part.height
            months += 1
        month_start = next_month
    return {
        "rows_read": rows,
        "rows_written": rows,
        "months_fetched": months,
        "months_skipped": skipped,
    }
