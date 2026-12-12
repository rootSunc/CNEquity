"""EastMoney sector / concept board membership (``RPT_BOARD_CONSTITUENT``).

One market-wide snapshot read whole on the core source protocol
(``eastmoney_windows.read_window``), sorted by ``SECUCODE`` and then
``BOARD_CODE``. A security sits on many boards, so the code alone leaves the
order inside its rows to the server: the legacy read, which asked for no order
at all, returned 107,115 rows of which 107,014 were distinct (101 repeated, as
many missed); sorted by both it read all 107,115 (2026-11-28, live, back to
back). ``(SECUCODE, BOARD_CODE)`` is unique in the report.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.datasets.eastmoney_windows import ShareholderCapture, read_window, replay_window
from cnequity.sources.eastmoney_client import EastMoneyClient
from cnequity.sources.eastmoney_common import exchange_from_datacenter, symbol_from_em

DATASET = "sector_members"
SOURCE = "eastmoney"
_BOARD_REPORT = "RPT_BOARD_CONSTITUENT"
_BOARD_COLUMNS = "SECUCODE,SECURITY_CODE,BOARD_CODE,BOARD_NAME,BOARD_TYPE_NEW"
TIEBREAK = "BOARD_CODE"
#: Every board type is ~107k rows: 215 pages at the usual 500, 22 at 5000.
#: This report honours a full 5000-row page (measured 2026-08-11, again
#: 2026-11-28); one that quietly served less would fail on its short pages.
PAGE_SIZE = 5000
# BOARD_TYPE_NEW: 1=地域, 2=行业, 3=概念/主题, 4=指数成分与风格标签.
# Industry (2) is included because rotation joins board bars to their members by
# name, and the bars now come from 同花顺 whose universe is 90 行业 + 361 概念 —
# without type 2 every industry board would carry a signal but no tradable names.
_CONCEPT_BOARD_TYPES = {"2", "3", "4"}


def parse(raw: list[dict], as_of_date: date) -> pl.DataFrame:
    rows = []
    for item in raw:
        if str(item.get("BOARD_TYPE_NEW") or "") not in _CONCEPT_BOARD_TYPES:
            continue
        code = str(item.get("SECURITY_CODE", "")).zfill(6)
        exch = exchange_from_datacenter(item)
        sym = symbol_from_em(code, 1 if exch == "SH" else (2 if exch == "BJ" else 0))
        if not sym:
            continue
        sector_code = str(item.get("BOARD_CODE") or "").strip()
        sector_name = str(item.get("BOARD_NAME") or "").strip()
        if not sector_code or not sector_name:
            continue
        rows.append(
            {
                "symbol": sym,
                "sector_code": sector_code,
                "sector_name": sector_name,
                "as_of_date": as_of_date,
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(
        subset=["symbol", "sector_code", "as_of_date"], keep="last", maintain_order=True
    )


def fetch_sector_members(
    as_of_date: date,
    *,
    client: EastMoneyClient | None = None,
    config=None,
    run_id: str | None = None,
) -> pl.DataFrame:
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    scope = f"snapshot:{as_of_date.isoformat()}"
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
            _BOARD_REPORT,
            _BOARD_COLUMNS,
            "",
            key=f"{DATASET}:{scope}",
            client=client,
            config=config,
            archive_context=capture,
            tiebreak=TIEBREAK,
            page_size=PAGE_SIZE,
        )
    finally:
        if owns:
            client.close()
    return parse(raw, as_of_date)


def replay(as_of_date: date, answers) -> pl.DataFrame:
    """*as_of_date*'s snapshot from saved answers (request key → bodies), offline."""
    key = f"{DATASET}:snapshot:{as_of_date.isoformat()}"
    raw = replay_window(
        answers, _BOARD_REPORT, _BOARD_COLUMNS, "", key=key, tiebreak=TIEBREAK, page_size=PAGE_SIZE
    )
    return parse(raw, as_of_date)
