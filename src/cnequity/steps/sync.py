"""The shapes most fetching steps have, so a step states only what is its own.

:func:`run_daily` reads a dataset one day at a time and :func:`run_quarters`
one report period at a time: the source switch, the run's archive capture, the
missed days or quarters it owes, and what an empty or partial answer means are
the same for every dataset of that shape. A step passes its reader, how a
thin answer is recognised (*accept*), and nothing else.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports
from cnequity.domain.quarters import quarter_end, quarter_label
from cnequity.domain.source_routes import require_source
from cnequity.orchestrator.outcomes import SourcePayloadError
from cnequity.orchestrator.source_gaps import record_source_gap
from cnequity.run_scope import backfill_of
from cnequity.steps.common import add_findings
from cnequity.steps.http_common import (
    call_with_run_id,
    empty_ok,
    owed_quarters,
    run_incremental_fetched,
    verify_raw_archive,
    with_empty_quarters,
    write_fetched,
)

#: Checks one answer; records a gap for a thin one and returns what may be written.
Accept = Callable[[pl.DataFrame], pl.DataFrame]


def run_daily(
    config: Config,
    trade_date: date,
    run_id: str,
    dataset: str,
    fetch: Callable[..., pl.DataFrame],
    *,
    source: str = "eastmoney",
    scope: str = "daily",
    accept: Accept = lambda frame: frame,
    **options,
) -> dict:
    """The run day and the days owed before it, each through ``fetch(day, config=…)``.

    *scope* begins the name of the run's archive capture; *options* are
    ``run_incremental_fetched``'s.
    """
    require_source(config, source, dataset=dataset)
    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        dataset,
        lambda day: accept(
            call_with_run_id(
                fetch,
                day,
                pipeline_config=config,
                dataset=dataset,
                run_id=run_id,
                config=config,
            )
        ),
        source=source,
        raw_archive_evidence_factory=lambda: verify_raw_archive(
            config,
            dataset,
            run_id,
            source=source,
            request_scope=f"{scope}:{trade_date.isoformat()}",
        ),
        **options,
    )


def run_quarters(
    config: Config,
    trade_date: date,
    run_id: str,
    dataset: str,
    fetch: Callable[..., pl.DataFrame],
    *,
    accept: Accept,
    period_col: str = "report_period",
    label: Callable[[date], str] = quarter_label,
    asks_owed: bool = True,
    allow_empty: bool = False,
    check: str = "backfill_missing_quarters",
    periods_are: str = "quarter(s)",
) -> dict:
    """The open report periods and those owed; a backfill walks every period.

    A period a backfill asked for and got no rows for is reported, and the
    rest is written. *asks_owed* is off for a report that serves only its
    latest periods.
    """
    require_source(config, "eastmoney", dataset=dataset)
    backfill = backfill_of(config).active
    owed = owed_quarters(config, dataset, trade_date) if asks_owed and not backfill else []
    asked = {"owed": [quarter_end(quarter) for quarter in owed]} if asks_owed else {}
    df = accept(fetch(trade_date, backfill=backfill, config=config, **asked))
    missing: list[str] = []
    if backfill:
        periods = eastmoney_reports.quarters(dataset, trade_date, backfill=True, config=config)
        seen = (
            {label(v) if isinstance(v, date) else v for v in df[period_col].drop_nulls()}
            if period_col in df.columns
            else set()
        )
        missing = sorted({label(period) for period in periods} - seen)
    elif not allow_empty:
        empty_ok(df, dataset, trade_date)
    if df.is_empty():
        result: dict = {"rows_read": 0, "rows_written": 0}
    else:
        result = write_fetched(config, run_id, dataset, df, source="eastmoney")
    if missing:
        result["status"] = "warning"
        result["missing_periods"] = len(missing)
        finding = {
            "dataset": dataset,
            "severity": "warning",
            "check": check,
            "message": (
                f"{dataset.replace('_', ' ')} missing {len(missing)} requested "
                f"{periods_are}: {', '.join(missing[:8])}"
            ),
            "missing_periods": missing,
        }
        return add_findings(result, finding)
    return with_empty_quarters(result, dataset, owed, df)


def require_columns(df: pl.DataFrame, dataset: str, columns: set[str]) -> None:
    missing = sorted(columns - set(df.columns))
    if missing:
        raise SourcePayloadError(
            f"{dataset}: response is missing required column(s): " + ", ".join(missing)
        )


def thin_periods(
    dataset: str, key: tuple[str, ...], floor: int, *, whole: str, rows: str
) -> Accept:
    """Record a gap when a report period holds fewer than *floor* distinct *key* rows.

    *whole* and *rows* are what the message calls the answer and its rows.
    """

    def accept(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return df
        require_columns(df, dataset, {*key, "report_period"})
        thin = (
            df.unique(subset=[*key, "report_period"])
            .group_by("report_period")
            .len()
            .filter(pl.col("len") < floor)
            .sort("report_period")
        )
        if not thin.is_empty():
            details = ", ".join(f"{period}={count}" for period, count in thin.iter_rows())
            record_source_gap(
                dataset,
                f"{dataset}: incomplete {whole}; each observed period needs at least "
                f"{floor} unique {rows} ({details})",
                frame=df,
            )
        return df

    return accept
