"""The ``hot_rank`` step: EastMoney's popularity ranking, validated against the session."""

from __future__ import annotations

from datetime import date
from functools import partial

from cnequity.config import Config
from cnequity.datasets.hot_rank.eastmoney import fetch_hot_rank
from cnequity.orchestrator.registry import register_step
from cnequity.steps.sync import run_daily


@register_step("hot_rank", group="research", depends_on=["instruments"])
def step_hot_rank(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    # The endpoint is a live snapshot and can return its last published session
    # when the requested one is not out yet, so the rows' own date is checked
    # (``date_col``); a stale answer would otherwise count as the day's update.
    fetch = partial(fetch_hot_rank, require_top_n=True)
    return run_daily(
        config, trade_date, run_id, "hot_rank", fetch, scope="snapshot", date_col="trade_date"
    )
