"""EastMoney scheduled earnings disclosure dates (预约披露时间表).

Both exchanges publish per-stock scheduled dates for annual/quarterly reports;
the EM datacenter report ``RPT_PUBLIC_BS_APPOIN`` mirrors them with the current
scheduled date, the first-ever scheduled date, and the actual publish date once
disclosed. Rows are CURRENT-STATE, not PIT: a revision overwrites
``APPOINT_PUBLISH_DATE`` in place (``FIRST_APPOINT_DATE`` keeps the original).

One query per report period on the core source protocol
(``eastmoney_windows.read_window``): sorted by ``SECUCODE`` and re-anchored on
it past the 100-page cap, though a period is about 23 pages today.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import read_window
from cnequity.run_scope import backfill_of
from cnequity.sources.eastmoney_client import EastMoneyClient
from cnequity.sources.eastmoney_common import (
    report_period_from_date,
    symbol_from_secucode,
)

logger = logging.getLogger(__name__)

DATASET = "earnings_disclosure_schedule"
_REPORT = "RPT_PUBLIC_BS_APPOIN"
_COLUMNS = (
    "SECUCODE,SECURITY_CODE,REPORT_DATE,APPOINT_PUBLISH_DATE,FIRST_APPOINT_DATE,ACTUAL_PUBLISH_DATE"
)

# Measured 2026-08: RPT_PUBLIC_BS_APPOIN returns real rows at 2006-12-31
# (1,262) and is empty at 2005-12-31 — 2016 was a guess, not a probed floor.
_BACKFILL_START_YEAR = 2006
_QUARTER_END_MMDD = ((3, 31), (6, 30), (9, 30), (12, 31))

# Annual reports may be disclosed up to 4 months after period end (Apr 30);
# keep a period active a bit longer so late filers still get actual_date.
_WINDOW_BACK_DAYS = 150
# The next period's timetable appears around period end (annual schedules in
# late December, half-year on the evening of Jun 30); look ahead one quarter.
_WINDOW_AHEAD_DAYS = 100


def _quarter_ends(start: date, end: date) -> list[str]:
    """Quarter-end report dates within [start, end], ascending ISO strings."""
    out: list[str] = []
    for year in range(start.year, end.year + 1):
        for mm, dd in _QUARTER_END_MMDD:
            d = date(year, mm, dd)
            if start <= d <= end:
                out.append(d.isoformat())
    return out


def _active_report_dates(trade_date: date) -> list[str]:
    """Report periods whose disclosure timetable is still moving around *trade_date*."""
    return _quarter_ends(
        trade_date - timedelta(days=_WINDOW_BACK_DAYS),
        trade_date + timedelta(days=_WINDOW_AHEAD_DAYS),
    )


def _backfill_report_dates(
    trade_date: date,
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[str]:
    """Quarter-end report periods in the requested backfill window.

    The daily path owns the forward look-ahead; historical backfill ends at
    ``trade_date`` (or the explicit CLI end), so future report periods cannot
    leak into a historical slice.
    """
    lower = date(_BACKFILL_START_YEAR, 1, 1)
    if start is not None:
        lower = max(lower, start)
    upper = trade_date
    if end is not None:
        upper = min(upper, end)
    if lower > upper:
        return []
    return _quarter_ends(
        lower,
        upper,
    )


def _parse_date(raw: object) -> date | None:
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw)[:10])
    except ValueError:
        return None


def _parse_rows(raw: list[dict]) -> list[dict]:
    rows: list[dict] = []
    for item in raw:
        # SECUCODE filters to A-share (drops B-share/NEEQ rows the report carries).
        sym = symbol_from_secucode(item.get("SECUCODE"))
        if not sym:
            continue
        report_period = report_period_from_date(item.get("REPORT_DATE"))
        if not report_period:
            continue
        scheduled = _parse_date(item.get("APPOINT_PUBLISH_DATE"))
        first = _parse_date(item.get("FIRST_APPOINT_DATE"))
        if scheduled is None:
            scheduled = first
        if first is None:
            first = scheduled
        if scheduled is None:
            continue
        rows.append(
            {
                "symbol": sym,
                "report_period": report_period,
                "scheduled_date": scheduled,
                "first_scheduled_date": first,
                "actual_date": _parse_date(item.get("ACTUAL_PUBLISH_DATE")),
            }
        )
    return rows


def _rows_for_report_date(raw: list[dict], expected: str) -> list[dict]:
    rows = [item for item in raw if str(item.get("REPORT_DATE") or "")[:10] == expected]
    dropped = len(raw) - len(rows)
    if dropped:
        logger.warning(
            "EastMoney earnings disclosure dropped %d row(s) with invalid or "
            "unexpected REPORT_DATE for %s",
            dropped,
            expected,
        )
    if raw and not rows:
        raise RuntimeError(
            f"EastMoney earnings disclosure response contains no REPORT_DATE row for {expected}"
        )
    return rows


def fetch_earnings_disclosure_schedule(
    trade_date: date,
    *,
    backfill: bool = False,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
    owed: Iterable[date] = (),
) -> pl.DataFrame:
    """Fetch the scheduled-disclosure timetable per report period.

    ``backfill=False`` (daily): periods whose disclosure window is open around
    *trade_date* — refreshes revisions and fills ``actual_date`` as reports
    land — and the quarter-ends in *owed*, which the lake is missing.
    ``backfill=True``: every quarter-end period 2016 → *trade_date*.
    A future period returns no rows until the exchanges publish its timetable.
    """
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)

    if backfill:
        range_start = backfill_of(config).start
        range_end = backfill_of(config).end
        report_dates = _backfill_report_dates(trade_date, start=range_start, end=range_end)
    else:
        report_dates = _active_report_dates(trade_date)
        report_dates += sorted({day.isoformat() for day in owed} - set(report_dates))

    rows: list[dict] = []
    try:
        for report_date in report_dates:
            raw = read_window(
                _REPORT,
                _COLUMNS,
                f"(REPORT_DATE='{report_date}')",
                key=f"{DATASET}:{report_date}",
                client=client,
                config=config,
            )
            rows.extend(_parse_rows(_rows_for_report_date(raw, report_date)))
    finally:
        if owns:
            client.close()

    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "report_period"], keep="last")
