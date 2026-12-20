"""Tencent's minute line and trade list: what :class:`.tencent.TencentQuoteSource` reads for
``intraday`` and ``ticks``.

**Minute line** (``web.ifzq.gtimg.cn/appstock/app/minute/query?code=sh600519``):
JSON whose ``data.<code>.data`` holds the session's ``date`` (``YYYYMMDD``)
and one ``"HHMM price volume amount"`` text per point, volume and amount
running totals since the open (volume in lots; an index in the vendors'
number). Beijing points carry no amount. Checked on 2026-12-18:

* ``0930`` holds the opening auction, ``1300`` repeats ``1130``, and stocks
  and funds run on to ``1530`` with after-hours fixed-price trades the
  quote's volume leaves out;
* the lake's ``minute_bars`` labels a bar by the minute it ends, starts at
  09:31 with the auction folded in, and ends at 15:00: 240 bars.

So the line is cut to the same 240 minutes (``0931``-``1130``,
``1301``-``1500``) and each minute's volume and amount are the running totals'
steps, the first one from zero. For 600519.SH the volumes then sum to the
quote's 3,347,000 shares and the 09:31 amount equals the lake's.

**Trades** (``stock.gtimg.cn/data/index.php?appn=detail``): ``action=summary``
answers ``v_detail_time_<code>=[YYYYMMDD,"t0~t1|t2~t3|..."]``, one time range
per page; ``action=data&p=N`` answers page *N* as
``v_detail_data_<code>=[N,"i/HH:MM:SS/price/change/lots/amount/B|S|M|..."]``,
70 trades a page, oldest first. Pages before the last never change. Stocks
and funds of Shanghai and Shenzhen only: Beijing codes and indices answer
nothing. Trades after 15:00 (the after-hours fixed-price session) are left
out, as from the minute line.
"""

from __future__ import annotations

import json
import re
from datetime import date

import polars as pl

from cnequity.realtime._symbols import asset, from_prefixed, number, positive, shares
from equitylake_core.source import FetchError, Request

MINUTE_URL = "https://web.ifzq.gtimg.cn/appstock/app/minute/query?code="
DETAIL_URL = "https://stock.gtimg.cn/data/index.php?appn=detail&action="
#: Trades on each page of the list.
PER_PAGE = 70

_MORNING = ("0931", "1130")
_AFTERNOON = ("1301", "1500")
_LAST_TRADE = "15:00:59"
_SUMMARY = re.compile(
    r'v_detail_time_(?P<code>[a-z]{2}\d{6})=\[(?P<date>\d{8}),"(?P<pages>[^"]*)"\]'
)
_PAGE = re.compile(r'v_detail_data_(?P<code>[a-z]{2}\d{6})=\[(?P<page>\d+),"(?P<rows>[^"]*)"\]')
_SIDES = {"B": "buy", "S": "sell", "M": "neutral"}


def _day(text: str) -> date:
    return date(int(text[:4]), int(text[4:6]), int(text[6:8]))


# --- the minute line ------------------------------------------------------


def minute_request(source: str, symbol: str, code: str, kind: str) -> Request:
    return Request(
        source,
        f"realtime_minute:{code}",
        MINUTE_URL + code,
        archive=False,
        cells=((kind, symbol),),
    )


def parse_minutes(request: Request, body: bytes) -> pl.DataFrame:
    """The session's 240 one-minute steps, each labelled by the minute it ends."""
    try:
        answer = json.loads(body)
        by_code = answer["data"]
    except (ValueError, KeyError, TypeError) as exc:
        raise FetchError(request, f"unreadable Tencent minute line: {exc}") from None
    rows = []
    for code, entry in (by_code or {}).items():
        line = (entry or {}).get("data") or {}
        points, day = line.get("data") or [], line.get("date")
        if not points or not day:
            continue
        rows.extend(_minutes(from_prefixed(code), _day(str(day)), points))
    return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def _minutes(symbol: str, day: date, points: list[str]) -> list[dict]:
    index = asset(symbol) == "index"
    out = []
    volume_before = amount_before = 0.0
    for point in points:
        parts = point.split()
        if len(parts) < 3:
            continue
        hhmm = parts[0]
        if not (_MORNING[0] <= hhmm <= _MORNING[1] or _AFTERNOON[0] <= hhmm <= _AFTERNOON[1]):
            continue
        volume_total = number(parts[2]) or 0.0
        amount_total = number(parts[3]) if len(parts) > 3 else None
        volume_step = max(volume_total - volume_before, 0.0)
        volume_before = volume_total
        amount_step = None
        if amount_total is not None:
            amount_step = round(max(amount_total - amount_before, 0.0), 2)
            amount_before = amount_total
        held = shares(symbol, volume_total)
        out.append(
            {
                "symbol": symbol,
                "minute": f"{day.isoformat()}T{hhmm[:2]}:{hhmm[2:]}:00",
                "price": positive(number(parts[1])),
                "avg_price": (
                    round(amount_total / held, 4)
                    if amount_total is not None and held and not index
                    else None
                ),
                "volume": shares(symbol, volume_step),
                "amount": amount_step,
                "session_date": day,
            }
        )
    return out


# --- the trade list -------------------------------------------------------


def summary_request(source: str, symbol: str, code: str, kind: str) -> Request:
    return Request(
        source,
        f"realtime_ticks:{code}",
        f"{DETAIL_URL}summary&c={code}",
        archive=False,
        cells=((kind, symbol),),
    )


def page_requests(request: Request, body: bytes, last: int | None) -> list[Request]:
    """The pages *body* (a summary) names; only the ones holding the latest *last* trades."""
    day, code, count = _summary(request, body)
    if not count:
        return []
    first = 0 if last is None else max(0, count - (last + PER_PAGE - 1) // PER_PAGE - 1)
    return [
        Request(
            request.source,
            # The day is in the key: a page is parsed on its own and needs it.
            f"realtime_ticks:{code}:{day.strftime('%Y%m%d')}:{page}",
            f"{DETAIL_URL}data&c={code}&p={page}",
            archive=False,
            cells=request.cells,
        )
        for page in range(first, count)
    ]


def _summary(request: Request, body: bytes) -> tuple[date, str, int]:
    text = body.decode("gb18030", errors="replace").strip()
    code = request.url.rsplit("c=", 1)[-1]
    if not text:
        return date.min, code, 0
    match = _SUMMARY.search(text)
    if match is None:
        raise FetchError(request, f"unreadable Tencent trade summary: {text[:80]!r}")
    pages = match.group("pages")
    return _day(match.group("date")), match.group("code"), len(pages.split("|")) if pages else 0


def parse_page(request: Request, body: bytes) -> pl.DataFrame:
    """One page of trades; the summary itself parses to no rows."""
    if request.key.count(":") < 3:
        _summary(request, body)  # an unreadable summary still fails
        return pl.DataFrame()
    day = _day(request.key.split(":")[2])
    text = body.decode("gb18030", errors="replace").strip()
    if not text:
        return pl.DataFrame()
    match = _PAGE.search(text)
    if match is None:
        raise FetchError(request, f"unreadable Tencent trade page: {text[:80]!r}")
    symbol = from_prefixed(match.group("code"))
    rows = []
    for item in match.group("rows").split("|"):
        fields = item.split("/")
        if len(fields) < 7 or fields[1] > _LAST_TRADE:
            continue
        rows.append(
            {
                "symbol": symbol,
                "time": f"{day.isoformat()}T{fields[1]}",
                "price": positive(number(fields[2])),
                "volume": shares(symbol, number(fields[4])),
                "amount": number(fields[5]),
                "side": _SIDES.get(fields[6]),
                "session_date": day,
            }
        )
    return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()
