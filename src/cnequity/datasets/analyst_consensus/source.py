"""EastMoney analyst consensus / earnings forecast (current-snapshot).

EastMoney retired the dated ``RPTA_WEB_RES_PROFIT`` report. ``RPT_WEB_RESPREDICT``
is a live per-stock consensus snapshot (no date filter), so this dataset is
snapshot semantics: stamped with ``forecast_date=trade_date``, no history.

Read whole on the core source protocol (``eastmoney_windows.read_window``):
sorted by ``SECUCODE``, which is unique here (2,785 rows, 2,785 codes, live
2026-11-28), so no tiebreak. The legacy read asked for no order at all.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.common import _to_float, _to_int, symbol_from_secucode
from cnequity.adapters.eastmoney.em_auth import EastMoneyClient
from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import ShareholderCapture, read_window

logger = logging.getLogger(__name__)

DATASET = "analyst_consensus"
SOURCE = "eastmoney"

_CONSENSUS_REPORT = "RPT_WEB_RESPREDICT"
_CONSENSUS_COLUMNS = (
    "SECUCODE,SECURITY_CODE,RATING_ORG_NUM,RATING_BUY_NUM,RATING_ADD_NUM,"
    "RATING_NEUTRAL_NUM,RATING_REDUCE_NUM,RATING_SALE_NUM,YEAR1,EPS1,"
    "DEC_AIMPRICEMAX,DEC_AIMPRICEMIN"
)

# rating bucket -> canonical label, in preference order for ties
_RATING_BUCKETS = (
    ("RATING_BUY_NUM", "buy"),
    ("RATING_ADD_NUM", "overweight"),
    ("RATING_NEUTRAL_NUM", "neutral"),
    ("RATING_REDUCE_NUM", "underweight"),
    ("RATING_SALE_NUM", "sell"),
)


def _num(value: object, default: float = 0.0) -> float:
    parsed = _to_float(value)
    return parsed if parsed is not None else default


def _dominant_rating(item: dict) -> str:
    best_label = ""
    best_count = -1.0
    for field, label in _RATING_BUCKETS:
        count = _num(item.get(field), 0.0)
        if count > best_count:
            best_count = count
            best_label = label
    return best_label if best_count > 0 else ""


def fetch_analyst_consensus(
    trade_date: date,
    *,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
    run_id: str | None = None,
) -> pl.DataFrame:
    """Fetch the current analyst consensus snapshot, stamped with *trade_date*."""
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    scope = f"snapshot:{trade_date.isoformat()}"
    capture = None
    if config is not None and run_id is not None and config.should_archive_raw(DATASET):
        from cnequity.storage.raw_archive import begin_capture

        capture = ShareholderCapture(
            dataset=DATASET,
            run_id=run_id,
            source=SOURCE,
            request_scope=scope,
            nonce=begin_capture(config, DATASET, run_id, source=SOURCE, request_scope=scope),
        )
    try:
        raw = read_window(
            _CONSENSUS_REPORT,
            _CONSENSUS_COLUMNS,
            "",
            key=f"{DATASET}:{scope}",
            client=client,
            config=config,
            archive_context=capture,
        )
    finally:
        if owns:
            client.close()

    rows: list[dict] = []
    for item in raw:
        sym = symbol_from_secucode(item.get("SECUCODE"))
        if not sym:
            continue
        year = _to_float(item.get("YEAR1"))
        pmax = _to_float(item.get("DEC_AIMPRICEMAX"))
        pmin = _to_float(item.get("DEC_AIMPRICEMIN"))
        if pmax is not None and pmin is not None:
            target = (_num(pmax) + _num(pmin)) / 2.0
        else:
            target = pmax if pmax is not None else pmin
        analyst_count = _to_float(item.get("RATING_ORG_NUM"))
        rows.append(
            {
                "symbol": sym,
                "forecast_date": trade_date,
                "forecast_year": _to_int(year, minimum=1900, maximum=3000),
                "eps_forecast": _to_float(item.get("EPS1")),
                # RPT_WEB_RESPREDICT does not expose forward PE. Keep it
                # unknown instead of writing a fake zero valuation.
                "pe_forecast": None,
                "target_price": target,
                "rating": _dominant_rating(item),
                "analyst_count": _to_int(analyst_count, minimum=0),
            }
        )

    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "forecast_date"], keep="last")
