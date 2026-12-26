"""``share_unlock_schedule`` from EastMoney's datacenter report ``RPT_LIFT_STAGE``.

One request per window, sorted by ``FREE_DATE`` descending, paged by
``eastmoney_dc.following``: a year is about three 500-row pages.

The datacenter once refused range comparisons on date columns outright
(``参数预处理错误: org.antlr.v4.runtime.InputMismatchException``, code=9501),
which took this dataset from working to failing with no change on our side.
Re-measured 2026-09-17 the predicate is honoured exactly (108 rows for 2016-03
and 1,361 for 2016, no date outside the window), so the window is asked for.
The refusal still falls back to walking the whole report newest first and
stopping at the first page that ends before the window: slower (the
2010..2035 report is 63 pages), but an answer.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

import polars as pl

from cnequity.sources import eastmoney_dc
from cnequity.sources.archive import kept_archive
from cnequity.sources.eastmoney_common import _to_float, exchange_from_datacenter, symbol_from_em
from equitylake_core.source import Fetcher, FetchError, Request

logger = logging.getLogger(__name__)

DATASET = "share_unlock_schedule"
REPORT = "RPT_LIFT_STAGE"
COLUMNS = "SECURITY_CODE,FREE_DATE,ABLE_FREE_SHARES,FREE_RATIO,FREE_SHARES_TYPE,CURRENT_FREE_SHARES"
#: Newest first, then by code. ``FREE_DATE`` alone leaves the order of one
#: day's rows open, and pages cut through it: a walk from 2026-11-27 lost two
#: 2027-03-03 rows at a page boundary, twice in a row; with the code as a
#: tiebreak it read all 733 (2026-11-27, live).
SORT_COLUMNS = "FREE_DATE,SECURITY_CODE"
SORT_TYPES = "-1,1"
#: The datacenter's refusal of a date range.
RANGE_REFUSED = "code=9501"


def _free_date(item: dict) -> date | None:
    raw = item.get("FREE_DATE")
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw)[:10])
    except ValueError:
        return None


def window_request(start: date, end: date) -> Request:
    label = f"{start.isoformat()}..{end.isoformat()}"
    return eastmoney_dc.report_request(
        REPORT,
        COLUMNS,
        key=f"{DATASET}:{label}",
        filter_expr=f"(FREE_DATE>='{start.isoformat()}')(FREE_DATE<='{end.isoformat()}')",
        sort_columns=SORT_COLUMNS,
        sort_types=SORT_TYPES,
    )


def walk_request(start: date) -> Request:
    return eastmoney_dc.report_request(
        REPORT,
        COLUMNS,
        key=f"{DATASET}:walk-from-{start.isoformat()}",
        sort_columns=SORT_COLUMNS,
        sort_types=SORT_TYPES,
    )


def _stop_before(start: date):
    """``following``, ending the walk at the first page whose last dated row precedes *start*."""
    paging = eastmoney_dc.Paging()

    def judge(request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        batch = eastmoney_dc.records(request, body)
        for item in reversed(batch):
            parsed = _free_date(item)
            if parsed is not None:
                if parsed < start:
                    # A short read is the point here: the count guard of the
                    # pages after this one must not fire.
                    return None
                break
        return paging(request, body, earlier)

    return judge


def _read(fetcher: Fetcher, request: Request, judge=None) -> list[dict]:
    pages, failure = eastmoney_dc.walk_kept(fetcher, request, judge=judge)
    if failure is not None:
        raise failure
    return [item for page, body in pages for item in eastmoney_dc.records(page, body)]


def parse(raw: list[dict], start: date, end: date) -> pl.DataFrame:
    rows: list[dict] = []
    for item in raw:
        code = str(item.get("SECURITY_CODE", "")).zfill(6)
        exch = exchange_from_datacenter(item)
        market_id = 1 if exch == "SH" else (2 if exch == "BJ" else 0)
        sym = symbol_from_em(code, market_id)
        if not sym:
            continue
        unlock_date = _free_date(item)
        if unlock_date is None or not (start <= unlock_date <= end):
            continue
        shares = item.get("ABLE_FREE_SHARES")
        if shares is None:
            shares = item.get("CURRENT_FREE_SHARES")
        # RPT_LIFT_STAGE reports share counts in 万股, while the curated
        # contract (and the decision engine's float denominator) uses 股.
        # Keep missing/malformed values null rather than turning them into 0.
        shares_10k = _to_float(shares)
        rows.append(
            {
                "symbol": sym,
                "unlock_date": unlock_date,
                "unlock_shares": shares_10k * 10_000 if shares_10k is not None else None,
                "unlock_ratio": _to_float(item.get("FREE_RATIO")),
                "unlock_type": str(item.get("FREE_SHARES_TYPE") or ""),
            }
        )
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).unique(subset=["symbol", "unlock_date"], keep="last")


def fetch_share_unlock_schedule(
    trade_date: date,
    *,
    horizon_days: int = 180,
    client=None,
    config=None,
    attempts: int = 3,
) -> pl.DataFrame:
    """Every unlock from *trade_date* through *horizon_days* later.

    A window that gets no usable answer raises ``EastMoneyDatacenterError``
    (or the ``RouteDown`` / ``SourceCoolingDown`` that ended it). A long
    backfill asks with more *attempts*: its strides each read a market-wide
    report, where one busy page is common.
    """
    from cnequity.sources.eastmoney_client import EastMoneyClient, rate_limit_if_unconfigured
    from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError

    start = trade_date
    end = trade_date + timedelta(days=horizon_days)
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        rate_limit_if_unconfigured(client, config)
        # The forward schedule as it stood today; the lake keeps only the
        # newest word on each unlock, so a postponed one leaves no trace there.
        fetcher = Fetcher(
            {eastmoney_dc.SOURCE: eastmoney_dc.policy(client, attempts=attempts)},
            archive=kept_archive(config, DATASET, source="eastmoney"),
        )
        try:
            try:
                raw = _read(fetcher, window_request(start, end))
            except FetchError as exc:
                if RANGE_REFUSED not in str(exc):
                    raise
                logger.warning(
                    "share_unlock_schedule: EastMoney refused the FREE_DATE range "
                    "(%s); walking the report instead, which is slower but correct.",
                    exc,
                )
                raw = _read(fetcher, walk_request(start), judge=_stop_before(start))
        except FetchError as exc:
            eastmoney_dc.settle(client, [exc])
            raise EastMoneyDatacenterError(f"EastMoney {REPORT} failed: {exc}") from exc
    finally:
        if owns:
            client.close()
    return parse(raw, start, end)
