"""EastMoney industry classification membership (``RPT_BOARD_CONSTITUENT``, type 2).

The board report lists each stock under its level 1, 2 and 3 industry boards.
One row per stock is kept: ``industry_code``/``industry_name`` is the level-3
leaf and ``l1_*``..``l3_*`` carry the whole chain (see ``domain.industry_levels``).

The industry slice is read whole on the core source protocol
(``eastmoney_windows.read_window``), sorted by ``SECUCODE`` and then
``BOARD_CODE`` like ``sector_members``, the same report: a stock sits on three
industry boards, and the code alone leaves their order to the server.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.datasets.eastmoney_windows import ShareholderCapture, read_window, replay_window
from cnequity.datasets.sector_members.source import PAGE_SIZE, TIEBREAK
from cnequity.domain.industry_levels import em_member_levels
from cnequity.sources.eastmoney_client import EastMoneyClient
from cnequity.sources.eastmoney_common import exchange_from_datacenter, symbol_from_em

_BOARD_REPORT = "RPT_BOARD_CONSTITUENT"
_BOARD_COLUMNS = "SECUCODE,SECURITY_CODE,BOARD_CODE,BOARD_NAME,BOARD_TYPE_NEW"
_INDUSTRY_BOARD_TYPE = "2"


DATASET = "industry_members"
SOURCE = "eastmoney"
_FILTER = f'(BOARD_TYPE_NEW="{_INDUSTRY_BOARD_TYPE}")'


def _key(as_of_date: date) -> str:
    return f"{DATASET}:snapshot:{as_of_date.isoformat()}"


def fetch_industry_members(
    as_of_date: date,
    *,
    client: EastMoneyClient | None = None,
    config=None,
    run_id: str | None = None,
) -> pl.DataFrame:
    """The day's snapshot; its pages are archived when the config keeps this dataset's raw.

    EastMoney shows only today's membership, so the archived pages are the
    only record of what it said on a past day.
    """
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
            _FILTER,
            key=_key(as_of_date),
            client=client,
            config=config,
            archive_context=capture,
            tiebreak=TIEBREAK,
            # Same report as sector_members, same measured 5000-row page: the
            # industry slice is ~17k rows, four pages instead of 34.
            page_size=PAGE_SIZE,
        )
    finally:
        if owns:
            client.close()
    return parse(raw, as_of_date)


def replay(as_of_date: date, answers) -> pl.DataFrame:
    """*as_of_date*'s snapshot from saved answers (request key → bodies), offline."""
    raw = replay_window(
        answers,
        _BOARD_REPORT,
        _BOARD_COLUMNS,
        _FILTER,
        key=_key(as_of_date),
        tiebreak=TIEBREAK,
        page_size=PAGE_SIZE,
    )
    return parse(raw, as_of_date)


def parse(raw: list[dict], as_of_date: date) -> pl.DataFrame:
    """One row per stock from the report's raw rows: the leaf industry and its chain."""
    rows: list[dict] = []
    for item in raw:
        code = str(item.get("SECURITY_CODE", "")).zfill(6)
        exch = exchange_from_datacenter(item)
        sym = symbol_from_em(code, 1 if exch == "SH" else (2 if exch == "BJ" else 0))
        if not sym:
            continue
        industry_code = str(item.get("BOARD_CODE") or "").strip()
        industry_name = str(item.get("BOARD_NAME") or "").strip()
        if not industry_code or not industry_name:
            continue
        rows.append({"symbol": sym, "board_code": industry_code, "board_name": industry_name})
    if not rows:
        return pl.DataFrame()
    # Keeping one board per stock used to keep whichever level the page order
    # put last, so a stock's industry changed level from one day to the next.
    members = em_member_levels(pl.DataFrame(rows))
    leaf_code = pl.coalesce("l3_code", "l2_code", "l1_code")
    leaf_name = pl.coalesce("l3_name", "l2_name", "l1_name")
    return members.select(
        "symbol",
        pl.lit("eastmoney").alias("classification_system"),
        leaf_code.alias("industry_code"),
        leaf_name.alias("industry_name"),
        "l1_code",
        "l1_name",
        "l2_code",
        "l2_name",
        "l3_code",
        "l3_name",
        pl.lit(as_of_date).alias("as_of_date"),
    )
