"""The ``economic_events`` step: a rolling live window, published as the day's snapshot."""

from __future__ import annotations

from datetime import date, timedelta

from cnequity.config import Config
from cnequity.datasets.economic_events.jin10 import fetch_economic_events
from cnequity.orchestrator.registry import register_step
from cnequity.steps import jin10_snapshot as shared


@register_step("economic_events", group="macro_risk")
def step_economic_events(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    start = trade_date - timedelta(days=2)
    end = trade_date + timedelta(days=14)
    return shared.jin10_snapshot(
        config, trade_date, run_id, "economic_events", fetch_economic_events,
        f"rolling:{start.isoformat()}:{end.isoformat()}",
    )  # fmt: skip
