"""股本结构变动 (``RPT_F10_EH_EQUITY``) from the EastMoney datacenter, on the core source protocol.

``END_DATE`` on this report is the date the share count *changed*, not a report
period: 600519 has 16 rows in its entire history, dated things like 2015-07-17
(送股上市) and 2025-09-01 (回购). Sweeping quarter-ends therefore collects only
the changes that happen to fall on one — 2,446 rows on 2025-06-30 against ~50
a day for ordinary dates, which looks plausible right up until you notice the
rest is missing. So the report is swept by date window, market-wide with a
filter, never per symbol.

One window is one paged query (``sources.eastmoney_dc``), sorted by
``SECUCODE`` so pages are stable. The largest backfill window, a calendar
year, measured 66 pages (2016: 32,730 rows; 2017: 32,582) against the
datacenter's 100-page cap, so no re-anchoring is needed here; a window that
grows past it fails loudly. A page that gets no usable answer ends the
window: without *progress* that raises ``EastMoneyDatacenterError``; with it,
the rows of the pages before are returned and the failure is recorded on
*progress*, so the step publishes them while the window stays owed.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.adapters.eastmoney.common import symbol_from_secucode
from cnequity.adapters.eastmoney.shareholders import (
    CHANGE_DATE,
    ShareholderCapture,
    ShareholderProgress,
    _em_date,
    _num,
    _range_filter,
    _rows_in_date_window,
)
from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher, FetchError

logger = logging.getLogger(__name__)

DATASET = "share_structure"
REPORT = "RPT_F10_EH_EQUITY"
COLUMNS = (
    "SECUCODE,END_DATE,TOTAL_SHARES,LIMITED_SHARES,UNLIMITED_SHARES,"
    "LISTED_A_SHARES,FREELIQCI_SHARES,CHANGE_REASON,NOTICE_DATE"
)
#: A busy answer costs the pages before it; a little more patience than the
#: default three attempts is cheap on a sweep this long.
ATTEMPTS = 5


def window_request(column: str, start: date, end: date, symbols: list[str] | None = None):
    """Page 1 of the changes whose *column* falls in [*start*, *end*]."""
    filter_expr = _range_filter(column, start, end)
    label = f"{column.lower()}:{start.isoformat()}..{end.isoformat()}"
    if symbols:
        # A targeted refresh after the audit names a stale share count.
        named = sorted(set(symbols))
        quoted = ",".join(f'"{symbol}"' for symbol in named)
        filter_expr += f"(SECUCODE in ({quoted}))"
        label += ":symbols=" + ",".join(named)
    return eastmoney_dc.report_request(
        REPORT,
        COLUMNS,
        key=f"{DATASET}:{label}",
        filter_expr=filter_expr,
        sort_columns="SECUCODE",
        sort_types="1",
    )


def _archive(config, capture: ShareholderCapture | None):
    """The step's run capture of this window's answers (its scope and nonce), or none."""
    if capture is None:
        return None
    if config is None:
        raise ValueError("shareholder archive capture requires config")
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[capture.dataset],
        compression=config.raw_archive_compression,
        max_payload_bytes=config.raw_archive_max_payload_bytes,
        capture_owner=config,
        capture_run_id=capture.run_id,
        capture_source=capture.source,
        capture_scope=capture.request_scope,
        capture_nonce=capture.nonce,
    )
    return PayloadArchive(
        kept,
        capture.dataset,
        source=capture.source,
        run_id=capture.run_id,
        request_scope=capture.request_scope,
    )


def parse(raw: list[dict]) -> pl.DataFrame:
    """``share_structure`` rows from the report's raw rows."""
    rows: list[dict] = []
    for item in raw:
        symbol = symbol_from_secucode(item.get("SECUCODE"))
        change_date = _em_date(item.get("END_DATE"))
        if not symbol or change_date is None:
            continue
        rows.append(
            {
                "symbol": symbol,
                "change_date": change_date,
                "total_shares": _num(item.get("TOTAL_SHARES")),
                "float_shares": _num(item.get("UNLIMITED_SHARES")),
                "restricted_shares": _num(item.get("LIMITED_SHARES")),
                "float_a_shares": _num(item.get("LISTED_A_SHARES")),
                "free_float_shares": _num(item.get("FREELIQCI_SHARES")),
                "change_reason": str(item.get("CHANGE_REASON") or "") or None,
                "announce_date": _em_date(item.get("NOTICE_DATE")),
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "change_date", "announce_date"], keep="last")


def fetch_share_structure(
    start: date,
    end: date,
    *,
    by: str = CHANGE_DATE,
    client=None,
    config=None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
    symbols: list[str] | None = None,
) -> pl.DataFrame:
    """股本结构变动 in a date window, optionally for named securities only.

    *by* picks which date the window applies to. ``change_date`` (END_DATE)
    matches the partition column, so a backfill window writes exactly the
    partitions it names. ``notice_date`` is for daily runs, where the question
    is "what was newly disclosed", and a change that took effect weeks ago can
    be announced today.
    """
    from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
    from cnequity.adapters.eastmoney.em_auth import EastMoneyClient, rate_limit_if_unconfigured

    column = "END_DATE" if by == CHANGE_DATE else "NOTICE_DATE"
    request = window_request(column, start, end, symbols)
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        rate_limit_if_unconfigured(client, config)
        fetcher = Fetcher(
            {eastmoney_dc.SOURCE: eastmoney_dc.policy(client, attempts=ATTEMPTS)},
            archive=_archive(config, archive_context),
        )
        pages, failure = eastmoney_dc.walk_kept(fetcher, request)
        if isinstance(failure, FetchError):
            eastmoney_dc.settle(client, [failure])
        raw = [item for page, body in pages for item in eastmoney_dc.records(page, body)]
        if failure is not None:
            if progress is None or not raw:
                if not isinstance(failure, FetchError):
                    # A dead route or the shared cooldown: the step's own handling.
                    raise failure
                raise EastMoneyDatacenterError(
                    f"EastMoney {REPORT} failed for {request.key}: {failure}"
                ) from failure
            progress.failed_report = REPORT
            progress.failure = str(failure)
            progress.valid_pages = len(pages)
            logger.warning(
                "EastMoney %s incomplete after %d valid page(s); keeping positive rows: %s",
                REPORT,
                len(pages),
                failure,
            )
        elif progress is not None:
            progress.valid_pages = len(pages)
        raw = _rows_in_date_window(raw, column, start, end)
    finally:
        if owns:
            client.close()
    return parse(raw)
