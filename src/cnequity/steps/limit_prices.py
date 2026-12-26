"""``limit_prices``: derived from the day's bars; a token's backfill reads Tushare instead."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.derive.limit_prices import START, compute_limit_prices
from cnequity.orchestrator.registry import register_step
from cnequity.run_scope import backfill_of, backfill_override
from cnequity.sources.tushare import SOURCE, tushare_enabled
from cnequity.steps.common import load_symbols, walk_day_backfill
from cnequity.steps.http_common import run_incremental_fetched

_DATASET = "limit_prices"


@register_step(
    _DATASET,
    group="capital",
    depends_on=["daily_bars", "trading_status"],
    optional_inputs=("adj_factors", "instruments"),
    description="Limit-up / limit-down prices per stock, computed from the day's bars",
)
def step_limit_prices(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not backfill_of(config).active:
        return run_incremental_fetched(
            config,
            trade_date,
            run_id,
            _DATASET,
            lambda day: compute_limit_prices(config, day),
            source="derived",
            allow_empty=True,
        )
    if tushare_enabled(config):
        from cnequity.datasets.tushare import tables

        listed = sorted(set(load_symbols(config)))
        return walk_day_backfill(
            config,
            trade_date,
            run_id,
            _DATASET,
            lambda day: tables.fetch(_DATASET, day, config=config).filter(
                pl.col("symbol").is_in(listed)
            ),
            source=SOURCE,
            floor=None,
        )
    # Earlier days are not walked: recorded as empty, a later token would skip them.
    with backfill_override(config, start=max(backfill_of(config).start or START, START)):
        return walk_day_backfill(
            config,
            trade_date,
            run_id,
            _DATASET,
            lambda day: compute_limit_prices(config, day),
            source="derived",
            floor=START,
            allow_empty_days=True,
        )
