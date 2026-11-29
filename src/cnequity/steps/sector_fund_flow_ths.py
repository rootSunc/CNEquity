"""The ``sector_fund_flow_ths`` step: one sweep of 同花顺's board money-flow rankings."""

from __future__ import annotations

from datetime import date

from cnequity.config import Config
from cnequity.orchestrator.registry import register_step
from cnequity.steps import fund_flow_ths as money_flow


@register_step("sector_fund_flow_ths", group="research")
def step_sector_fund_flow_ths(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    return money_flow._fetch_and_write(config, trade_date, run_id, "sector_fund_flow_ths")
