"""``etf_shares``: the exchanges' daily ETF share totals, stored the next session."""

from __future__ import annotations

from datetime import date

import httpx
import polars as pl

from cnequity.config import Config
from cnequity.datasets.etf_shares.exchange import EtfShares
from cnequity.domain.market_time import shanghai_today
from cnequity.domain.source_routes import require_source
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.orchestrator.source_gaps import record_source_gap
from cnequity.run_scope import backfill_of
from cnequity.steps.common import walk_day_backfill
from cnequity.steps.http_common import run_incremental_fetched

DATASET = "etf_shares"


@register_step("etf_shares", group="capital", requires_workers=False)
def step_etf_shares(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    require_source(config, "exchange", dataset=DATASET)
    with httpx.Client(timeout=60.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
        return _run(config, trade_date, run_id, client)


def _run(config: Config, trade_date: date, run_id: str, client: httpx.Client) -> dict:
    backfill = backfill_of(config).active
    reader = EtfShares(config, shanghai_today(), client, by_month=backfill)

    def fetch(day: date) -> pl.DataFrame:
        frame, missing = reader.day(day)
        if missing:
            message = f"{DATASET}: {day.isoformat()} has no rows from {', '.join(missing)}"
            if frame.is_empty():
                raise SourceUnavailableError(message)
            record_source_gap(DATASET, message, frame=frame, dates=[day])
        return frame

    if backfill:
        return walk_day_backfill(
            config, trade_date, run_id, DATASET, fetch, source="exchange", floor=None
        )
    return run_incremental_fetched(
        config, trade_date, run_id, DATASET, fetch, source="exchange", allow_empty=True
    )
