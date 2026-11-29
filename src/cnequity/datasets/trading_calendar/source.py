"""``trading_calendar``: the exchange calendar seed, checked against stored bars."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from cnequity.datasets.trading_calendar.exchange_calendar import build_trading_calendar
from cnequity.domain.rate_limit import (
    RateLimitSpec,
    wait_spec,
)
from cnequity.sources.tdx_protocol.client import (
    _fail_or_mock,
    _mark_mock,
)

logger = logging.getLogger(__name__)


def _mock_calendar(start: date, end: date) -> pl.DataFrame:
    rows = []
    d = start
    while d <= end:
        is_trading = d.weekday() < 5
        rows.append({"trade_date": d, "is_trading": is_trading})
        d += timedelta(days=1)
    return _mark_mock(pl.DataFrame(rows))


def fetch_trading_calendar(
    start: date,
    end: date,
    *,
    rate_limit: RateLimitSpec | None = None,
    allow_mock: bool = False,
    curated_root: Path | None = None,
    seed_path: Path | None = None,
    known: pl.DataFrame | None = None,
) -> pl.DataFrame:
    wait_spec(rate_limit)
    try:
        return build_trading_calendar(
            start,
            end,
            seed_path=seed_path,
            curated_root=curated_root,
            known=known,
        )
    except Exception as exc:
        reason = f"calendar seed load failed: {exc}"
        return _fail_or_mock("trading_calendar", reason, allow_mock, _mock_calendar(start, end))
