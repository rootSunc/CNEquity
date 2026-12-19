"""Baostock instrument basics — the delisted-symbol source for ``instruments``.

The live sources (TDX snapshot, EastMoney clist) only ever return names that are
*currently* listed, so a lake built from them holds survivors only: a symbol that
delisted in 2019 was never fetched, and no amount of universe filtering can put
it back. That is the survivorship bias ``universe_survivorship_absent`` reports.

``query_stock_basic`` is the one free source that answers the other question —
which codes *used* to exist. Called with no arguments it returns every code
baostock knows, listed and delisted alike, with ``status`` (1=listed, 0=delisted)
and ``outDate`` (the delisting date). It is a single query rather than a
per-symbol sweep, so unlike the ST/valuation backfills it costs one round-trip.

Coverage caveat: baostock's own history starts in 2015 and it does not carry BJ
(北交所) names, so this widens the universe without closing it completely. Rows
are emitted for SH/SZ only; ``fetch_instrument_basics`` reports what it skipped.
"""

from __future__ import annotations

import logging
import time
from datetime import date

import polars as pl

from cnequity.domain.symbols import (
    from_baostock_symbol,
    is_cdr_symbol,
    is_etf_symbol,
)
from cnequity.sources.baostock.access import hold_baostock_connection
from cnequity.sources.baostock.session import (
    _fetch_with_deadline,
    _FetchDeadline,
    _finish_session,
    _force_close_baostock_socket,
    _login,
    check_result,
    clear_socket_failure,
    import_baostock,
    raise_if_socket_failed,
)
from equitylake_core.http_policy import SourceCoolingDown
from equitylake_core.rate_limit import source_request

logger = logging.getLogger(__name__)

__all__ = ["fetch_instrument_basics"]

#: The whole listing, every page. A full market takes about 90 seconds; past
#: this the connection is closed and the query fails instead of waiting on.
_BASICS_DEADLINE_SECONDS = 300.0

# query_stock_basic response columns, in order.
_FIELDS = "code,code_name,ipoDate,outDate,type,status"

# baostock `type`: 1=stock, 2=index, 3=other, 4=convertible bond, 5=ETF.
_TYPE_STOCK = "1"
_TYPE_ETF = "5"

# instruments columns minus provenance (added by the caller).
_OUTPUT_SCHEMA = {
    "symbol": pl.Utf8,
    "name": pl.Utf8,
    "exchange": pl.Utf8,
    "asset_type": pl.Utf8,
    "list_date": pl.Date,
    "delist_date": pl.Date,
    "prev_symbol": pl.Utf8,
}


def _parse_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _asset_type(code: str, exchange: str, bs_type: str) -> str | None:
    """Map a baostock row onto the lake's ``asset_type``. None = not modelled."""
    if bs_type == _TYPE_ETF or is_etf_symbol(code, exchange):
        return "etf"
    if bs_type != _TYPE_STOCK:
        return None
    if is_cdr_symbol(code, exchange):
        return "cdr"
    return "stock"


def fetch_instrument_basics(*, bs=None, sleep=time.sleep, config=None) -> pl.DataFrame:
    """Every code baostock knows — listed *and* delisted — as instruments rows.

    ``delist_date`` is baostock's ``outDate`` and is set only for ``status='0'``
    rows; a listed name keeps it null. Fail-loud: a login failure or a non-zero
    ``error_code`` raises rather than returning an empty frame, so a broken
    session can never be mistaken for "no delisted names exist".

    ``bs`` / ``sleep`` are injectable for offline tests.
    """
    if bs is None:
        bs = import_baostock()

    rows: list[dict] = []
    skipped_market = 0
    skipped_type = 0
    blacklisted = False
    with hold_baostock_connection(config):
        _login(bs, sleep=sleep, config=config)

        def query_all() -> None:
            nonlocal skipped_market, skipped_type
            clear_socket_failure()
            with source_request(config, "baostock"):
                rs = check_result(bs.query_stock_basic(), config=config)
            error_code = getattr(rs, "error_code", "0")
            if error_code != "0":
                raise RuntimeError(
                    f"baostock query_stock_basic failed: {error_code} "
                    f"{getattr(rs, 'error_msg', '')}".strip()
                )
            while rs.next():
                code, name, ipo_raw, out_raw, bs_type, status = (rs.get_row_data() + [""] * 6)[:6]
                symbol = from_baostock_symbol(code)
                if symbol is None:
                    skipped_market += 1
                    continue
                num, exchange = symbol.split(".")
                asset_type = _asset_type(num, exchange, str(bs_type))
                if asset_type is None:
                    skipped_type += 1
                    continue
                delisted = str(status) == "0"
                rows.append(
                    {
                        "symbol": symbol,
                        "name": name or None,
                        "exchange": exchange,
                        "asset_type": asset_type,
                        "list_date": _parse_date(ipo_raw),
                        # Only trust outDate on rows baostock calls delisted; listed
                        # names sometimes carry a filler date in that column.
                        "delist_date": _parse_date(out_raw) if delisted else None,
                        "prev_symbol": None,
                    }
                )
            # A timeout while paging ends the SDK's loop as if the list were
            # complete; a short instruments list must fail, not publish.
            raise_if_socket_failed()

        try:
            try:
                _fetch_with_deadline(
                    query_all, _BASICS_DEADLINE_SECONDS, _force_close_baostock_socket
                )
            except _FetchDeadline as exc:
                raise ConnectionError(f"baostock query_stock_basic: {exc}") from exc
        except SourceCoolingDown:
            blacklisted = True
            raise
        finally:
            _finish_session(bs, config=config, blacklisted=blacklisted)

    df = pl.DataFrame(rows, schema=_OUTPUT_SCHEMA) if rows else pl.DataFrame(schema=_OUTPUT_SCHEMA)
    logger.info(
        "baostock instrument basics: %d rows (%d delisted); skipped %d non-SH/SZ/BJ, %d non-equity",
        df.height,
        0 if df.is_empty() else df.filter(pl.col("delist_date").is_not_null()).height,
        skipped_market,
        skipped_type,
    )
    return df
