"""``hot_rank`` from EastMoney's popularity ranking (``emappdata``), on the core protocol.

One JSON POST a page (``sources.eastmoney_app``); the endpoint caps the answer
at the top 100 and pages no further. Each answer goes into the run capture.
"""

from __future__ import annotations

import json
import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.common import _to_int
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.adapters.eastmoney.raw import configured_archive
from cnequity.domain.symbols import format_symbol, is_all_a_symbol
from cnequity.sources import eastmoney_app
from cnequity.sources.archive import PayloadArchive
from equitylake_core.source import Fetcher

logger = logging.getLogger(__name__)

_HOT_RANK_URL = "https://emappdata.eastmoney.com/stockrank/getAllCurrentList"
# The public endpoint currently caps the response at 100 rows and returns an
# empty page for pageNo>1 or pageSize>100. Keep the default honest; requesting
# 500 must remain an explicit contract check for callers that need more.
_HOT_SOURCE_LIMIT = 100
_HOT_MAX_PAGES = 100


def _object_rows(raw: object, *, source: str) -> list[dict]:
    """Validate an optional feed's row container and isolate bad members."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise RuntimeError(f"EastMoney {source} response rows are not a list")
    rows: list[dict] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            logger.warning("EastMoney %s: skipping non-object row %s", source, index)
            continue
        rows.append(item)
    return rows


def _hot_symbol(sc: str) -> str | None:
    text = str(sc or "").strip().upper()
    if len(text) < 8:
        return None
    mkt, code = text[:2], text[2:].zfill(6)
    if mkt not in {"SH", "SZ", "BJ"} or len(code) != 6 or not code.isdigit():
        return None
    # This endpoint labels Beijing entries as SZ (e.g. SZ920578). Keep the
    # code's Beijing identity rather than dropping a member of the top 100.
    if mkt == "SZ" and is_all_a_symbol(code, "BJ"):
        mkt = "BJ"
    if not is_all_a_symbol(code, mkt):
        return None
    return format_symbol(code, mkt)


def _rank_value(value: object) -> int | None:
    return _to_int(value)


def fetch_hot_rank(
    trade_date: date,
    *,
    top_n: int = _HOT_SOURCE_LIMIT,
    config=None,
    require_top_n: bool = False,
    run_id: str | None = None,
) -> pl.DataFrame:
    if top_n < 0:
        raise ValueError("hot rank top_n must be non-negative")
    # Count unique symbols, not wire rows. The endpoint can repeat a symbol at
    # a page boundary; stopping on raw row count would return fewer than
    # ``top_n`` names while claiming the requested rank window was complete.
    rows_by_symbol: dict[str, dict] = {}
    page_size = 100
    page = 1
    seen_pages: set[str] = set()
    scope = f"snapshot:{trade_date.isoformat()}"
    kept = configured_archive(config, "hot_rank", run_id=run_id, request_scope=scope)
    archive = (
        None
        if kept is None
        else PayloadArchive(
            kept, "hot_rank", source="eastmoney", run_id=run_id, request_scope=scope
        )
    )
    client_kwargs = {"config": config} if config is not None else {}
    with EastMoneyClient(**client_kwargs) as client:
        fetcher = Fetcher({eastmoney_app.SOURCE: eastmoney_app.policy(client)}, archive=archive)
        while len(rows_by_symbol) < top_n:
            if page > _HOT_MAX_PAGES:
                raise RuntimeError(
                    f"EastMoney hot rank pagination exceeded {_HOT_MAX_PAGES} pages "
                    f"with {len(rows_by_symbol)} unique A-share symbols"
                )
            request = eastmoney_app.post(
                _HOT_RANK_URL,
                {
                    "appId": "appId01",
                    "globalId": "786e4c21-70dc-435a-93bb-b",
                    "pageNo": page,
                    "pageSize": page_size,
                },
                key=f"hot_rank:p{page}:size{page_size}",
            )
            payload = eastmoney_app.json_object(request, fetcher.fetch(request))
            batch = _object_rows(payload.get("data"), source="hot rank")
            if not batch:
                break
            fingerprint = json.dumps(batch, sort_keys=True, default=str, separators=(",", ":"))
            if fingerprint in seen_pages:
                raise RuntimeError(
                    f"EastMoney hot rank pagination repeated page {page}; "
                    "refusing a potentially incomplete result"
                )
            seen_pages.add(fingerprint)
            for item in batch:
                sym = _hot_symbol(item.get("sc", ""))
                if not sym:
                    continue
                rows_by_symbol[sym] = {
                    "symbol": sym,
                    "trade_date": trade_date,
                    "rank": _rank_value(item.get("rk")),
                    "rank_change": _rank_value(item.get("rc")),
                    "hist_rank": _rank_value(item.get("hisRc")),
                }
                if len(rows_by_symbol) >= top_n:
                    break
            if len(batch) < page_size:
                break
            page += 1
    if require_top_n and len(rows_by_symbol) < top_n:
        from cnequity.orchestrator.outcomes import SourcePayloadError

        raise SourcePayloadError(
            f"EastMoney hot rank returned only {len(rows_by_symbol)} unique A-share "
            f"symbols; expected {top_n}"
        )
    rows = list(rows_by_symbol.values())
    return (
        pl.DataFrame(rows).unique(subset=["symbol", "trade_date"], keep="last")
        if rows
        else pl.DataFrame()
    )
