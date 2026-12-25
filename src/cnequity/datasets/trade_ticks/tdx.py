"""``trade_ticks`` from TDX transaction records, one session at a time."""

from __future__ import annotations

import logging
import struct
from collections.abc import Callable
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.sources import tdx
from cnequity.sources.tdx_protocol._wire.parser.std.get_history_transaction_data import (
    GetHistoryTransactionDataCmd,
)
from cnequity.sources.tdx_protocol.client import TdxSourceError, reset_tdx_server_cache
from equitylake_core.rate_limit import RateLimitSpec
from equitylake_core.source import Fetcher, FetchError, Request

logger = logging.getLogger(__name__)

_TRADE_TICKS_FETCH_SCHEMA = {
    "symbol": pl.Utf8,
    "trade_date": pl.Date,
    "tick_seq": pl.Int32,
    "trade_time": pl.Datetime(time_unit="us"),
    "price": pl.Float64,
    "volume": pl.Int64,
    "direction": pl.Utf8,
}


class SessionPages:
    """``ticks_history`` pages through a core fetcher: paced, retried, never silently empty."""

    def __init__(self, fetcher: Fetcher):
        self._fetcher = fetcher

    def ticks_history(
        self, code: str, on_date: date, market: int, start: int, offset: int
    ) -> list[dict]:
        command = GetHistoryTransactionDataCmd(None)
        command.setParams(market, code, start, offset, int(on_date.strftime("%Y%m%d")))
        request = Request(
            tdx.SOURCE,
            f"ticks:{market}:{code}:{on_date.isoformat()}:{start}",
            f"tdx://ticks/{market}/{code}",
            body=bytes(command.send_pkg),
        )
        body = tdx.body_of(request, self._fetcher.fetch(request))
        try:
            return command.parseResponse(body)
        except (struct.error, IndexError, ValueError) as exc:
            raise FetchError(request, f"unreadable transaction body: {exc}") from None


def fetch_trade_ticks_batch(
    symbols: list[str],
    sessions: list[date],
    *,
    rate_limit: RateLimitSpec | None = None,
    config: Config | None = None,
    on_heartbeat: Callable[[], None] | None = None,
    workers: int | None = None,
) -> tuple[pl.DataFrame, list[str]]:
    """Transaction records for every (symbol, session) pair, one TDX session.

    Returns ``(frame, failed)`` where a failure is a ``"symbol@date"`` label —
    the unit of failure is a symbol-*day*, not a symbol, because a session is
    fetched whole or not at all and one bad day must not discard the rest of a
    symbol's history.

    One :class:`~cnequity.sources.tdx.Session` carries the symbol-days several
    at once; *workers* narrows its share of the TDX in-flight cap.

    No mock path. The dataset is opt-in and empty by default, so fabricated
    ticks would buy nothing and could be mistaken for a real session.
    """
    from cnequity.datasets.trade_ticks.tdx_records import fetch_trade_ticks

    rows: list[dict] = []
    failed: list[str] = []
    asked = [(symbol, session_date) for symbol in symbols for session_date in sessions]
    with tdx.Session(config, rate_limit=rate_limit) as session:
        try:
            session.open()
        except Exception as exc:
            reset_tdx_server_cache()
            raise TdxSourceError(f"trade_ticks: TDX connection failed: {exc}") from exc
        pages = SessionPages(Fetcher({tdx.SOURCE: session.policy()}))
        walks = session.in_order(
            lambda pair: fetch_trade_ticks(pages, *pair), asked, concurrency=workers
        )
        for (symbol, session_date), answer in walks:
            if on_heartbeat is not None:
                on_heartbeat()
            try:
                rows.extend(answer.result())
            except Exception as exc:  # noqa: BLE001 — recorded, sweep continues
                logger.warning("trade_ticks failed for %s on %s: %s", symbol, session_date, exc)
                failed.append(f"{symbol}@{session_date}")

    df = pl.DataFrame(rows) if rows else pl.DataFrame(schema=_TRADE_TICKS_FETCH_SCHEMA)
    return df, failed
