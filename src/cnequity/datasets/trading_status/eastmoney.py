"""EastMoney suspension status for the trading_status dataset.

The ST board came from push2's clist, removed with push2 (2026-11-29): rows
from here carry ``risk_warning`` null (unknown), never a claim of "clean".
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.domain.symbols import format_symbol, infer_exchange_from_code, is_all_a_symbol
from cnequity.domain.trading_status import STATUS_NORMAL, STATUS_SUSPENDED

# The old datacenter report now rejects otherwise valid requests with a
# server-side 9501 contract requiring undocumented MARKET/DATETIME values.
# This is the same feed used by EastMoney's public suspension page and keeps
# the market/date selector explicit instead of guessing the retired report's
# enum values.
_SUSPEND_LIST_URL = "https://datapc.eastmoney.com/emdatacenter/tfg/list2"
_SUSPEND_MARKET = 1  # all mainland markets; non-A rows are filtered below


def _exchange_from_code(code: str) -> str:
    return infer_exchange_from_code(code)


def _em_date(value: object) -> date | None:
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _suspension_covers(item: dict, trade_date: date) -> bool:
    stop_date = _em_date(
        item.get("STOP_DATE") or item.get("SUSPEND_START_DATE") or item.get("SUSPEND_START_TIME")
    )
    if stop_date is None or stop_date > trade_date:
        return False

    resume_raw = str(item.get("RESUME_DATE") or item.get("SUSPEND_END_TIME") or "").strip().lower()
    if not resume_raw or resume_raw == "null":
        return True
    resume_date = _em_date(resume_raw)
    return resume_date is not None and resume_date >= trade_date


def _fetch_suspended_symbols(client: EastMoneyClient, trade_date: date) -> set[str]:
    from urllib.parse import urlencode

    from cnequity.sources import eastmoney_app
    from equitylake_core.source import Fetcher

    params = {"mkt": _SUSPEND_MARKET, "st": "SUSPEND_START_DATE", "sr": -1, "fd": trade_date}
    request = eastmoney_app.get(
        f"{_SUSPEND_LIST_URL}?{urlencode(params)}", key=f"suspensions:{trade_date.isoformat()}"
    )
    fetcher = Fetcher({eastmoney_app.SOURCE: eastmoney_app.policy(client)})
    payload = eastmoney_app.json_object(request, fetcher.fetch(request))
    if payload.get("success") is False:
        raise RuntimeError(
            "EastMoney suspension list failed: "
            f"{payload.get('message') or 'unknown response error'}"
        )
    result = payload.get("result")
    if not isinstance(result, dict):
        raise RuntimeError("EastMoney suspension response without a result object")
    raw_rows = result.get("data")
    if raw_rows is None:
        rows: list[dict] = []
    elif isinstance(raw_rows, list):
        if any(not isinstance(item, dict) for item in raw_rows):
            raise RuntimeError("EastMoney suspension response contains a non-object row")
        rows = raw_rows
    else:
        raise RuntimeError("EastMoney suspension response data is not a list")

    matching_rows = [item for item in rows if _suspension_covers(item, trade_date)]
    if rows and not matching_rows:
        raise RuntimeError(
            f"EastMoney suspension response contains no row covering {trade_date.isoformat()}"
        )
    symbols: set[str] = set()
    for item in matching_rows:
        code = str(item.get("SECURITY_CODE", "")).zfill(6)
        exch = _exchange_from_code(code)
        if is_all_a_symbol(code, exch):
            symbols.add(format_symbol(code, exch))
    return symbols


def fetch_trading_status_eastmoney(
    symbols: list[str],
    trade_date: date,
    *,
    client: EastMoneyClient | None = None,
    config=None,
) -> pl.DataFrame:
    owns = client is None
    if client is None:
        client = EastMoneyClient(min_interval=0.3, config=config)

    try:
        suspended = _fetch_suspended_symbols(client, trade_date)

        # Halting and risk warning are independent (domain/trading_status.py);
        # this source knows only halting. Delisting is added by the step from
        # `instruments`.
        rows = [
            {
                "symbol": sym,
                "trade_date": trade_date,
                "is_trading": sym not in suspended,
                "status": STATUS_SUSPENDED if sym in suspended else STATUS_NORMAL,
                "risk_warning": None,
            }
            for sym in symbols
        ]
        return pl.DataFrame(rows, schema_overrides={"risk_warning": pl.Boolean}).unique(
            subset=["symbol", "trade_date"], keep="last"
        )
    finally:
        if owns:
            client.close()
