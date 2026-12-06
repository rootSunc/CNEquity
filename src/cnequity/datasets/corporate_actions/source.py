"""``corporate_actions``: TDX xdxr first, EastMoney's datacenter as backup."""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets.corporate_actions.eastmoney import fetch_corporate_actions_eastmoney
from cnequity.run_scope import backfill_of
from cnequity.sources.tdx_protocol.client import (
    _MOCK_SHORT_CIRCUIT,
    _fail_or_mock,
)
from cnequity.storage.raw_archive import RawArchiveError
from equitylake_core.rate_limit import (
    RateLimitSpec,
)

logger = logging.getLogger(__name__)


# Corporate actions are joined to the 2001 research bars and adjustment
# factors.  Keeping the adapter's implicit floor at the generic 2016 default
# silently discarded pre-2016 events before the step-level window validation
# could see them.
CORPORATE_ACTIONS_BACKFILL_START = date(2001, 1, 1)


def fetch_corporate_actions(
    trade_date: date,
    *,
    symbols: list[str] | None = None,
    backfill: bool = False,
    rate_limit: RateLimitSpec | None = None,
    allow_mock: bool = False,
    primary_only: bool = False,
    config: Config | None = None,
    on_progress=None,
    fail_loud: bool = False,
    allow_empty: bool = False,
    run_id: str | None = None,
    request_scope: str | None = None,
    progress_report=None,
    progress_offset: int = 0,
    should_stop=None,
    share_events: list[dict] | None = None,
) -> pl.DataFrame:
    if rate_limit is None and config is not None:
        rate_limit = config.tdx_rate_limit_spec()
    empty = pl.DataFrame(
        schema={
            "symbol": pl.Utf8,
            "ex_date": pl.Date,
            "action_type": pl.Utf8,
            "cash_dividend": pl.Float64,
            "bonus_ratio": pl.Float64,
            "transfer_ratio": pl.Float64,
            "allotment_ratio": pl.Float64,
            "allotment_price": pl.Float64,
        }
    )
    if allow_mock and config is not None and config.should_archive_raw("corporate_actions"):
        raise RawArchiveError(
            "corporate_actions: mock rows cannot satisfy the required exact-wire archive"
        )
    if allow_mock:
        return _fail_or_mock("corporate_actions", _MOCK_SHORT_CIRCUIT, True, empty)
    frames: list[pl.DataFrame] = []
    try:
        if symbols:
            from cnequity.datasets.corporate_actions.xdxr import fetch_corporate_actions_tdx

            tdx_df = fetch_corporate_actions_tdx(
                symbols,
                trade_date=trade_date,
                backfill=backfill,
                rate_limit=rate_limit,
                strict=backfill and primary_only,
                on_progress=on_progress,
                config=config,
                run_id=run_id,
                request_scope=request_scope,
                progress_report=progress_report,
                progress_offset=progress_offset,
                should_stop=should_stop,
                share_events=share_events,
            )
            if tdx_df.height:
                frames.append(tdx_df.with_columns(pl.lit("tdx_protocol").alias("source")))
    except ImportError:
        if fail_loud:
            raise
        logger.debug("TDX wire client unavailable for corporate_actions")
    except Exception as exc:
        if fail_loud:
            raise
        logger.warning("TDX corporate_actions failed: %s", exc)

    try:
        if not primary_only:
            em_df = fetch_corporate_actions_eastmoney(
                trade_date,
                backfill=backfill,
                config=config,
                run_id=run_id,
                request_scope=request_scope,
            )
            if em_df.height:
                frames.append(em_df.with_columns(pl.lit("eastmoney").alias("source")))
    except Exception as exc:
        logger.warning("EastMoney corporate_actions backup failed: %s", exc)

    if frames:
        out = pl.concat(frames, how="diagonal_relaxed")
        if "source" not in out.columns:
            out = out.with_columns(pl.lit("tdx_protocol").alias("source"))
        else:
            out = out.with_columns(
                pl.when(pl.col("source").is_null())
                .then(pl.lit("tdx_protocol"))
                .otherwise(pl.col("source"))
                .alias("source")
            )
        if not backfill:
            out = out.filter(pl.col("ex_date") == trade_date)
        else:
            backfill_start = backfill_of(config).start or CORPORATE_ACTIONS_BACKFILL_START
            backfill_end = backfill_of(config).end or trade_date
            out = out.filter(
                (pl.col("ex_date") >= backfill_start) & (pl.col("ex_date") <= backfill_end)
            )
        return out.unique(subset=["symbol", "ex_date", "action_type"], keep="last")

    if allow_empty:
        return empty
    return _fail_or_mock(
        "corporate_actions", "no corporate actions from TDX or EastMoney", allow_mock, empty
    )
