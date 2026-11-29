"""``trading_status`` from EastMoney's suspension list (the fallback read)."""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets.trading_status.eastmoney import fetch_trading_status_eastmoney
from cnequity.domain.rate_limit import (
    RateLimitSpec,
    wait_spec,
)
from cnequity.sources.tdx_protocol.client import (
    _MOCK_SHORT_CIRCUIT,
    _fail_or_mock,
    _mark_mock,
)

logger = logging.getLogger(__name__)


def fetch_trading_status(
    symbols: list[str],
    trade_date: date,
    *,
    rate_limit: RateLimitSpec | None = None,
    allow_mock: bool = False,
    config: Config | None = None,
) -> pl.DataFrame:
    def _mock_status() -> pl.DataFrame:
        rows = [
            {
                "symbol": sym,
                "trade_date": trade_date,
                "is_trading": True,
                "status": "normal",
            }
            for sym in symbols
        ]
        return _mark_mock(pl.DataFrame(rows))

    if allow_mock:
        return _fail_or_mock("trading_status", _MOCK_SHORT_CIRCUIT, True, _mock_status())

    wait_spec(rate_limit)
    try:
        df = fetch_trading_status_eastmoney(symbols, trade_date, config=config)
        if df.height:
            return df
        reason = "EastMoney returned no trading status rows"
    except Exception as exc:
        reason = f"EastMoney trading_status failed: {exc}"

    return _fail_or_mock(
        "trading_status",
        reason,
        allow_mock,
        _mock_status(),
    )
