"""The ``market_holidays`` step: a rolling live window, published as the day's snapshot."""

from __future__ import annotations

from datetime import date

from cnequity.config import Config
from cnequity.datasets.market_holidays.jin10 import fetch_market_holidays
from cnequity.orchestrator.registry import register_step
from cnequity.steps import jin10_snapshot as shared


@register_step("market_holidays", group="macro_risk")
def step_market_holidays(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    return shared.jin10_snapshot(
        config, trade_date, run_id, "market_holidays", fetch_market_holidays,
        f"from:{trade_date.isoformat()}",
    )  # fmt: skip
