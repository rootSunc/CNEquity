"""The ``daily_bars`` tip from the official Beijing Stock Exchange board (``sources.bse``).

The board is a current snapshot with no date parameter, so a caller passes the
session it expects and rows stamped for another are dropped instead of being
stamped onto an older partition.
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any

import polars as pl

from cnequity.domain.numeric import finite_int64
from cnequity.sources.bse import BseMarketDataError, read_board
from cnequity.sources.bse import parse_date as _parse_date


def _float(value: object, *, minimum: float = 0.0) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed) or parsed < minimum:
        return None
    return parsed


def _row_to_quote(row: dict[str, Any], expected_date: date) -> dict[str, Any] | None:
    code = str(row.get("hqzqdm") or "").strip().zfill(6)
    if len(code) != 6 or not code.isdigit():
        return None
    trade_date = _parse_date(row.get("hqjsrq"))
    if trade_date != expected_date:
        return None
    open_ = _float(row.get("hqjrkp"), minimum=0.0)
    high = _float(row.get("hqzgcj"), minimum=0.0)
    low = _float(row.get("hqzdcj"), minimum=0.0)
    close = _float(row.get("hqzjcj"), minimum=0.0)
    amount = _float(row.get("hqcjje"), minimum=0.0)
    # 昨收: the exchange's previous close, the ex-rights reference on an ex-date.
    pre_close = _float(row.get("hqzrsp"), minimum=0.0) or None
    if None in (open_, high, low, close, amount):
        return None
    try:
        volume = finite_int64(row.get("hqcjsl"), minimum=0)
    except (TypeError, ValueError, OverflowError):
        return None
    return {
        "symbol": f"{code}.BJ",
        "trade_date": trade_date,
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "pre_close": pre_close,
        "volume": volume,
        "amount": amount,
    }


def fetch_daily_quotes(
    trade_date: date,
    *,
    symbols: list[str] | set[str] | None = None,
    client=None,
    config=None,
    replay: bool = False,
) -> pl.DataFrame:
    """Fetch the BSE end-of-day quote snapshot for *trade_date*.

    The endpoint is a current snapshot.  If its session date differs from
    *trade_date*, an empty frame is returned; this makes accidental historical
    backfill stamping impossible.  ``symbols`` limits the returned rows after
    the board-wide pagination, while the response remains board-authoritative.
    With *replay* the board kept for *trade_date* is read and nothing is asked;
    ``BseBoardNotKept`` when there is none.
    """
    wanted = set(symbols) if symbols is not None else None
    raw_rows, total = read_board(
        client=client, config=config, expected_date=trade_date, replay=replay
    )
    if total and len(raw_rows) != total:
        raise BseMarketDataError(
            f"BSE quotation pagination returned {len(raw_rows)}/{total} advertised rows"
        )
    rows: list[dict[str, Any]] = []
    for raw in raw_rows:
        quote = _row_to_quote(raw, trade_date)
        if quote is not None and (wanted is None or quote["symbol"] in wanted):
            rows.append(quote)

    if not rows:
        return pl.DataFrame(
            schema={
                "symbol": pl.Utf8,
                "trade_date": pl.Date,
                "open": pl.Float64,
                "high": pl.Float64,
                "low": pl.Float64,
                "close": pl.Float64,
                "pre_close": pl.Float64,
                "volume": pl.Int64,
                "amount": pl.Float64,
            }
        )
    return (
        pl.DataFrame(rows, schema_overrides={"pre_close": pl.Float64})
        .unique(subset=["symbol", "trade_date"], keep="last")
        .sort(["trade_date", "symbol"])
    )


__all__ = ["BseMarketDataError", "fetch_daily_quotes", "read_board"]
