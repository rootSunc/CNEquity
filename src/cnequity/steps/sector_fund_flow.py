"""The ``sector_fund_flow`` step: Tushare history on request; no daily source."""

from __future__ import annotations

from datetime import date

from cnequity.config import Config
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of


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
