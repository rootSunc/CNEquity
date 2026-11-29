"""L7 rotation steps: hot rank, sector bars/flows, market news headlines."""

from __future__ import annotations

from datetime import date

from cnequity.adapters.eastmoney.rotation import fetch_hot_rank
from cnequity.config import Config
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of
from cnequity.steps.http_common import (
    call_with_run_id,
    run_incremental_fetched,
    verify_raw_archive,
)


def _run_rotation_step(
    config: Config,
    trade_date: date,
    run_id: str,
    dataset: str,
    fetch_fn,
    *,
    allow_empty: bool = False,
    date_col: str | None = None,
) -> dict:
    if not config.sources.get("eastmoney", True):
        raise SourceUnavailableError(f"{dataset}: eastmoney source disabled in config")

    def _bound(d: date):
        return call_with_run_id(
            fetch_fn,
            d,
            pipeline_config=config,
            dataset=dataset,
            run_id=run_id,
            config=config,
        )

    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        dataset,
        _bound,
        source="eastmoney",
        allow_empty=allow_empty,
        date_col=date_col,
        raw_archive_evidence_factory=lambda: verify_raw_archive(
            config,
            dataset,
            run_id,
            source="eastmoney",
            request_scope=f"snapshot:{trade_date.isoformat()}",
        ),
    )


@register_step("hot_rank", group="research", depends_on=["instruments"])
def step_hot_rank(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    def _fetch(d: date, *, config: Config, run_id: str):
        return call_with_run_id(
            fetch_hot_rank,
            d,
            pipeline_config=config,
            dataset="hot_rank",
            run_id=run_id,
            config=config,
            require_top_n=True,
        )

    # The vendor endpoint is a live snapshot and can legally return its last
    # published session when the requested session has not been refreshed yet.
    # Validate the response date before staging it; otherwise a stale payload
    # is recorded as a successful update for the requested day.
    return _run_rotation_step(
        config,
        trade_date,
        run_id,
        "hot_rank",
        _fetch,
        date_col="trade_date",
    )


@register_step("sector_fund_flow", group="research", depends_on=["instruments"])
def step_sector_fund_flow(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    from cnequity.adapters.tushare.client import tushare_enabled

    # The daily source was push2's board clist, removed with push2
    # (2026-11-29). Tushare still fills history on request (`cne backfill
    # sector_fund_flow`); 同花顺's board money flow is `sector_fund_flow_ths`.
    if tushare_enabled(config) and backfill_of(config).active:
        return _backfill_sector_fund_flow_tushare(config, trade_date, run_id)
    raise SourceUnavailableError(
        "sector_fund_flow: no daily source since push2 was removed; "
        "schedule sector_fund_flow_ths instead"
    )


def _backfill_sector_fund_flow_tushare(config: Config, trade_date: date, run_id: str) -> dict:
    """Fill ``sector_fund_flow`` history from Tushare (see ``tushare_fill``).

    Older sessions are thinner than today's (86 industry boards before 2025-02-26)
    and would fail the daily completeness check, so history is not validated
    against it; each board is stored as published.
    """
    from cnequity.adapters.tushare.sector_fund_flow import (
        MONEYFLOW_IND_DC_FLOOR,
        fetch_sector_fund_flow,
    )
    from cnequity.steps.tushare_fill import backfill_missing_keys

    return backfill_missing_keys(
        config,
        trade_date,
        run_id,
        "sector_fund_flow",
        lambda d: fetch_sector_fund_flow(d, config=config),
        key="sector_code",
        floor=MONEYFLOW_IND_DC_FLOOR,
    )


@register_step("news_headlines", group="research")
def step_news_headlines(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    # One incremental fetch shared with flash_news_wire (steps/news_feed.py).
    from cnequity.steps.news_feed import stage_news

    return stage_news(config, trade_date, run_id, "news_headlines")
