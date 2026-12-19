"""``instruments`` from the TDX security lists."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.domain.symbols import (
    ETF_PREFIXES,
    PREFIX_WHITELIST,
    format_symbol,
    is_all_a_symbol,
    is_cdr_symbol,
    is_etf_symbol,
    unflag_names,
)
from cnequity.sources.tdx_protocol.client import (
    _CONNECT_RETRY_ATTEMPTS,
    _CONNECT_RETRY_BACKOFF_SEC,
    _MOCK_SHORT_CIRCUIT,
    _TDX_MIN_LISTED_PRE_CLOSE,
    _connect_with_retry,
    _fail_or_mock,
    _mark_mock,
    reset_tdx_server_cache,
)
from equitylake_core.rate_limit import (
    RateLimitSpec,
)

logger = logging.getLogger(__name__)


# TDX market ids: 0=Shenzhen, 1=Shanghai (not "SH"/"SZ" strings).
_TDX_STOCK_MARKETS = ((1, "SH"), (0, "SZ"))


def _asset_type_for(code: str, exch: str) -> str:
    if is_cdr_symbol(code, exch):
        return "cdr"
    if is_etf_symbol(code, exch):
        return "etf"
    return "stock"


def _filter_instrument_frame(pdf: pl.DataFrame, exch: str) -> pl.DataFrame:
    from cnequity.domain.symbols import is_subscription_placeholder

    code_col = "code" if "code" in pdf.columns else pdf.columns[0]
    name_col = "name" if "name" in pdf.columns else pdf.columns[1]
    codes = pdf[code_col].cast(pl.Utf8).str.strip_chars().str.zfill(6)
    valid_codes = codes.str.contains(r"^\d{6}$")
    prefixes = PREFIX_WHITELIST.get(exch.upper(), ()) + ETF_PREFIXES.get(exch.upper(), ())
    mask = pl.lit(False)
    for prefix in prefixes:
        mask = mask | codes.str.starts_with(prefix)
    mask = mask & valid_codes
    for blocked in range(81, 90):
        mask = mask & ~codes.str.starts_with(str(blocked))
    if "pre_close" in pdf.columns:
        pre_close = pdf["pre_close"].cast(pl.Float64, strict=False)
        # Keep nulls for alternate clients/fixtures that do not populate this
        # optional field. TDX's explicit sub-tick sentinel means the security
        # is advertised but not listed/tradable.
        mask = mask & (
            pre_close.is_null() | (pre_close.is_finite() & (pre_close >= _TDX_MIN_LISTED_PRE_CLOSE))
        )
    filtered = pdf.filter(mask)
    if filtered.is_empty():
        return pl.DataFrame(
            schema={
                "symbol": pl.Utf8,
                "name": pl.Utf8,
                "exchange": pl.Utf8,
                "asset_type": pl.Utf8,
                "list_date": pl.Date,
                "delist_date": pl.Date,
                "prev_symbol": pl.Utf8,
            }
        )
    rows = []
    for row in filtered.iter_rows(named=True):
        code = str(row[code_col]).strip().zfill(6)
        if not (is_all_a_symbol(code, exch) or is_etf_symbol(code, exch)):
            continue
        # TDX serves the name in a fixed-width field padded with NULs, which
        # survive the decode and reach curated as "C格林\x00\x00\x00". Substring
        # matching (ST detection) happens to be unaffected, but equality, joins
        # and display are all silently wrong, so clean it at the boundary the
        # code column is already cleaned at.
        name = str(row[name_col]).replace("\x00", "").strip()
        if is_subscription_placeholder(name):
            continue
        rows.append(
            {
                "symbol": format_symbol(code, exch),
                "name": name,
                "exchange": exch,
                "asset_type": _asset_type_for(code, exch),
                "list_date": None,
                "delist_date": None,
                "prev_symbol": None,
            }
        )
    if not rows:
        return pl.DataFrame(
            schema={
                "symbol": pl.Utf8,
                "name": pl.Utf8,
                "exchange": pl.Utf8,
                "asset_type": pl.Utf8,
                "list_date": pl.Date,
                "delist_date": pl.Date,
                "prev_symbol": pl.Utf8,
            }
        )
    return pl.DataFrame(rows)


def _mock_instruments() -> pl.DataFrame:
    rows = []
    for code, exch in [("600519", "SH"), ("000001", "SZ"), ("300750", "SZ"), ("920000", "BJ")]:
        rows.append(
            {
                "symbol": format_symbol(code, exch),
                "name": f"Mock-{code}",
                "exchange": exch,
                "asset_type": "stock",
                "list_date": date(2010, 1, 1),
                "delist_date": None,
                "prev_symbol": None,
            }
        )
    return _mark_mock(pl.DataFrame(rows))


class SecurityListError(RuntimeError):
    """A TDX security list could not be read in full."""


def security_lists(
    *, rate_limit: RateLimitSpec | None = None, config: Config | None = None
) -> dict[str, pl.DataFrame]:
    """Every code TDX lists, raw, by exchange (``SH``, ``SZ``): stocks, funds, bonds, indexes.

    Raises :class:`SecurityListError` when a market cannot be read in full.
    """
    if rate_limit is None and config is not None:
        rate_limit = config.tdx_rate_limit_spec()
    from cnequity.sources import tdx, tdx_lists
    from equitylake_core.source import Fetcher

    # The session (``sources.tdx``) is owned by this invocation and paces
    # each packet on the shared TDX lease; its connect is retried like every
    # other TDX connect, since this is the first request of a `cne init`.
    client = tdx.Session(config, rate_limit=rate_limit, connect=lambda: _connect_with_retry(config))
    try:
        fetcher = Fetcher({tdx.SOURCE: client.policy()})
        lists: dict[str, pl.DataFrame] = {}
        market_errors: list[str] = []
        for market, exch in _TDX_STOCK_MARKETS:
            raw = None
            failure: Exception | None = None
            for attempt in range(_CONNECT_RETRY_ATTEMPTS):
                try:
                    raw = tdx_lists.securities(market, fetcher=fetcher)
                    failure = None
                    break
                except Exception as exc:  # noqa: BLE001 — retried once, then reported
                    failure = exc
                    if attempt + 1 < _CONNECT_RETRY_ATTEMPTS:
                        time.sleep(_CONNECT_RETRY_BACKOFF_SEC)
            if failure is not None:
                market_errors.append(f"{exch}: {failure}")
            elif raw is None or len(raw) == 0:
                market_errors.append(f"{exch}: empty response")
            else:
                lists[exch] = pl.from_pandas(raw) if hasattr(raw, "columns") else pl.DataFrame(raw)
        if market_errors:
            raise SecurityListError("market fetch failed: " + "; ".join(market_errors))
        return lists
    finally:
        client.close()


def fetch_instruments(
    *,
    rate_limit: RateLimitSpec | None = None,
    allow_mock: bool = False,
    config: Config | None = None,
    known_names: Mapping[str, str] | None = None,
    lists: Mapping[str, pl.DataFrame] | None = None,
) -> pl.DataFrame:
    """The SH and SZ listing; names come without the exchange's day markers.

    A marker can push a name's last character out of the eight-byte field
    (``XD贵州茅``); *known_names* (symbol to name, e.g. the lake's) completes
    those, and without it they stay short until the marker goes. *lists* is
    a :func:`security_lists` already read, to share one walk.
    """
    if allow_mock:
        return _fail_or_mock("instruments", _MOCK_SHORT_CIRCUIT, True, _mock_instruments())
    try:
        if lists is None:
            lists = security_lists(rate_limit=rate_limit, config=config)
        frames = []
        market_errors: list[str] = []
        for _market, exch in _TDX_STOCK_MARKETS:
            part = _filter_instrument_frame(lists[exch], exch)
            if part.height:
                frames.append(part)
            else:
                market_errors.append(f"{exch}: no qualifying instruments")
        if market_errors:
            reason = "market fetch failed: " + "; ".join(market_errors)
            return _fail_or_mock("instruments", reason, allow_mock, _mock_instruments())
        listing = pl.concat(frames, how="diagonal_relaxed").unique(subset=["symbol"], keep="last")
        return listing.with_columns(
            name=pl.Series(
                unflag_names(
                    listing["name"].to_list(), listing["symbol"].to_list(), known_names or {}
                ),
                dtype=pl.Utf8,
            )
        )
    except ImportError:
        reason = "TDX wire client unavailable"
    except SecurityListError as exc:
        reset_tdx_server_cache()
        reason = str(exc)
    except Exception as exc:
        # Drop the cached server so the next attempt (batch retry) re-probes
        # for a live one instead of hammering the same dead host.
        reset_tdx_server_cache()
        reason = f"TDX fetch failed: {exc}"
    return _fail_or_mock("instruments", reason, allow_mock, _mock_instruments())
