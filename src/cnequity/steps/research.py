"""L3/L4/L7 research steps: institutional holdings, broker forecasts, analyst consensus, sentiment."""

from __future__ import annotations

from datetime import date, timedelta

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports
from cnequity.datasets.tushare.broker_forecasts import (
    BROKER_FORECASTS_FLOOR,
    fetch_broker_forecasts,
)
from cnequity.derive.sentiment_scores import compute_sentiment_scores
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of
from cnequity.sources.tushare import SOURCE as TUSHARE_SOURCE
from cnequity.sources.tushare import tushare_enabled
from cnequity.steps.http_common import (
    empty_ok,
    run_incremental_fetched,
    write_fetched,
)
from cnequity.steps.sync import run_daily, run_quarters, thin_periods

fetch_analyst_consensus = eastmoney_reports.reader("analyst_consensus")
fetch_institutional_holdings = eastmoney_reports.reader("institutional_holdings")

_accept_holdings = thin_periods(
    "institutional_holdings",
    ("symbol", "holder_type"),
    100,
    whole="quarterly snapshot",
    rows="holding row(s)",
)


@register_step("institutional_holdings", group="research", depends_on=["instruments"])
def step_institutional_holdings(
    config: Config, trade_date: date, run_id: str, context: dict
) -> dict:
    return run_quarters(
        config,
        trade_date,
        run_id,
        "institutional_holdings",
        fetch_institutional_holdings,
        accept=_accept_holdings,
    )


# A daily run re-reads this many calendar days: reports land on weekends and
# the provider adds late rows; forecast_id makes the overlap idempotent.
_BROKER_FORECAST_LOOKBACK_DAYS = 7


@register_step("broker_forecasts", group="research", depends_on=["instruments"])
def step_broker_forecasts(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not tushare_enabled(config):
        raise SourceUnavailableError(
            "broker_forecasts: needs [sources.tushare] enabled with a token"
        )
    if backfill_of(config).active:
        from cnequity.steps.common import walk_day_backfill

        # Calendar days, not sessions: brokers publish on weekends too.
        return walk_day_backfill(
            config,
            trade_date,
            run_id,
            "broker_forecasts",
            lambda d: fetch_broker_forecasts(d, d, config=config),
            source=TUSHARE_SOURCE,
            date_col="report_date",
            floor=BROKER_FORECASTS_FLOOR,
            calendar_days=True,
            allow_empty_days=True,
        )
    start = trade_date - timedelta(days=_BROKER_FORECAST_LOOKBACK_DAYS - 1)
    df = fetch_broker_forecasts(start, trade_date, config=config)
    empty_ok(df, "broker_forecasts", trade_date)
    return write_fetched(config, run_id, "broker_forecasts", df, source=TUSHARE_SOURCE)


@register_step("analyst_consensus", group="research", depends_on=["instruments"])
def step_analyst_consensus(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    # A live snapshot stamped with trade_date (no dated EastMoney report), so a
    # backfill is refused and a missed day stays a coverage finding.
    return run_daily(
        config,
        trade_date,
        run_id,
        "analyst_consensus",
        fetch_analyst_consensus,
        scope="snapshot",
        date_col="forecast_date",
    )


@register_step(
    "sentiment_scores",
    group="research",
    depends_on=["announcement_index", "news_headlines", "hot_rank"],
)
def step_sentiment_scores(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "sentiment_scores",
        lambda d: compute_sentiment_scores(config, d),
        source="derived",
        allow_empty=True,
    )
