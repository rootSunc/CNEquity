"""Sectors ranked right now, from Tencent's board ranking (``rank/pt/getRank``).

Tencent keeps an index for each Shenwan industry (both levels, by its Shenwan
index code), concept, style and region, and ranks them with the money and
the breadth behind the move. Read against the lake for 2026-12-25: 银行 agreed
to the digit on turnover (27.43 billion yuan), volume, members (42) and
risers (32). Of the 31 level-1 industries 30 were within 2% on turnover and one
was 4% off: Tencent leaves a few members out.

===========================  ==============================================
vendor field                 meaning, as sent
===========================  ==============================================
zxj, zd, zdf                 index level, change, percent change
speed                        涨速, percent; the vendor does not say over
                             what window
volume, turnover             lots of 100 shares; 10,000 yuan
hsl, lb                      turnover rate, percent; volume ratio
ltsz, zsz                    float and total market cap, 100 million yuan
zgb                          ``risers/members``
zljlr, _d5, _d20             main-force net inflow today and over 5 and 20
                             sessions, 10,000 yuan
zdf_d5, _d20, _d60, _y, _w52 percent change over 5, 20, 60 sessions, the
                             year to date, 52 weeks
lzg                          the leading stock
===========================  ==============================================

"Main force" is the vendor's guess from the size of each order, so those
columns are named ``est_``. The ranking carries no time; one index quote
fetched beside it does, and dates it.

A page holds at most 200 boards. Pages are asked for in the order of the index
level, which hardly changes between two requests, unlike a ranking by the
day's move; when boards are missing all the same, the list is read once more
from the other end.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from datetime import date, datetime
from typing import Any

import polars as pl

from cnequity.domain.market_time import SHANGHAI_ZONE
from cnequity.realtime._symbols import from_prefixed, number
from cnequity.sources import tencent
from equitylake_core.realtime import (
    Attempt,
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
)
from equitylake_core.source import Fetcher, FetchError, Request

URL = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/pt/getRank"
#: What :func:`fetch` takes, and the vendor's name for it.
KINDS = {"industry": "hy", "industry_l2": "hy2", "concept": "gn", "region": "dy"}
PAGE = 200
#: The index quote that dates the ranking: 银行 (801780), a Shenwan industry.
ANCHOR = "pt01801780"
_STYLE = "BK-GN-FG"
_CODE = re.compile(r"^pt(?:01(?P<industry>\d{6})|(?P<other>\w+))$")
_STAMP = re.compile(r"~(\d{14})~")

_STAMPED = pl.Datetime("us", SHANGHAI_ZONE)
SCHEMA: dict[str, Any] = {
    "code": pl.Utf8,
    "name": pl.Utf8,
    "kind": pl.Utf8,
    "last": pl.Float64,
    "change": pl.Float64,
    "pct_change": pl.Float64,
    "speed": pl.Float64,
    "volume": pl.Int64,
    "amount": pl.Float64,
    "turnover_rate": pl.Float64,
    "volume_ratio": pl.Float64,
    "up_count": pl.Int64,
    "member_count": pl.Int64,
    "float_mcap": pl.Float64,
    "total_mcap": pl.Float64,
    "est_main_net_inflow": pl.Float64,
    "est_main_net_inflow_5d": pl.Float64,
    "est_main_net_inflow_20d": pl.Float64,
    "pct_change_5d": pl.Float64,
    "pct_change_20d": pl.Float64,
    "pct_change_60d": pl.Float64,
    "pct_change_ytd": pl.Float64,
    "pct_change_52w": pl.Float64,
    "leader_symbol": pl.Utf8,
    "leader_name": pl.Utf8,
    "leader_last": pl.Float64,
    "leader_pct_change": pl.Float64,
    "session_date": pl.Date,
    "is_stale": pl.Boolean,
    "fetched_at": _STAMPED,
    "source": pl.Utf8,
    "origin": pl.Utf8,
}


def notes(receipt: RealtimeReceipt) -> list[str]:
    """The receipt's warnings, less the one on the session, which callers put in their words."""
    return [note for note in receipt.warnings if not note.startswith("the session of ")]


def check_kind(kind: str) -> str:
    if kind not in KINDS:
        raise ValueError(f"unknown sector kind {kind!r}; known: {', '.join(KINDS)}")
    return kind


def page_request(kind: str, offset: int, direct: str = "down") -> Request:
    return Request(
        tencent.SOURCE,
        f"sectors:{kind}:{direct}:{offset}",
        f"{URL}?board_type={KINDS[kind]}&sort_type=price&direct={direct}"
        f"&offset={offset}&count={PAGE}",
        archive=False,
    )


def anchor_request() -> Request:
    return Request(tencent.SOURCE, "sectors:anchor", tencent.QUOTE_URL + ANCHOR, archive=False)


def parse_page(kind: str, request: Request, body: bytes) -> tuple[list[dict], int]:
    """The rows of one page, and how many boards the vendor says there are."""
    try:
        answer = json.loads(body)
        code, data = answer["code"], answer.get("data")
    except (ValueError, KeyError, TypeError) as exc:
        raise FetchError(request, f"unreadable sector ranking: {exc}") from None
    if code != 0 or not data:
        raise FetchError(request, f"Tencent refused the ranking: {answer.get('msg')}")
    try:
        return [_row(kind, raw) for raw in data["rank_list"]], int(data["total"])
    except (KeyError, TypeError, ValueError) as exc:
        raise FetchError(request, f"unexpected sector row: {exc!r}") from None


def _row(kind: str, raw: Mapping[str, Any]) -> dict:
    def at(name: str, scale: float = 1.0) -> float | None:
        value = number(str(raw.get(name)))
        # The vendor sends two decimals: whole yuan is already more than it says.
        return value if value is None or scale == 1.0 else round(value * scale)

    match = _CODE.match(raw["code"])
    if match is None:
        raise ValueError(f"board code {raw['code']!r}")
    risers, _slash, members = str(raw.get("zgb") or "").partition("/")
    volume = at("volume", 100)
    leader = raw.get("lzg") or {}
    return {
        "code": match.group("industry") or match.group("other"),
        "name": raw["name"],
        "kind": "style" if raw.get("stock_type") == _STYLE else kind,
        "last": at("zxj"),
        "change": at("zd"),
        "pct_change": at("zdf"),
        "speed": at("speed"),
        "volume": None if volume is None else int(volume),
        "amount": at("turnover", 1e4),
        "turnover_rate": at("hsl"),
        "volume_ratio": at("lb"),
        "up_count": int(risers) if risers.isdigit() else None,
        "member_count": int(members) if members.isdigit() else None,
        "float_mcap": at("ltsz", 1e8),
        "total_mcap": at("zsz", 1e8),
        "est_main_net_inflow": at("zljlr", 1e4),
        "est_main_net_inflow_5d": at("zljlr_d5", 1e4),
        "est_main_net_inflow_20d": at("zljlr_d20", 1e4),
        "pct_change_5d": at("zdf_d5"),
        "pct_change_20d": at("zdf_d20"),
        "pct_change_60d": at("zdf_d60"),
        "pct_change_ytd": at("zdf_y"),
        "pct_change_52w": at("zdf_w52"),
        "leader_symbol": from_prefixed(leader["code"]) if leader.get("code") else None,
        "leader_name": leader.get("name") or None,
        "leader_last": number(str(leader.get("zxj"))),
        "leader_pct_change": number(str(leader.get("zdf"))),
    }


def parse_anchor(body: bytes) -> date | None:
    """The session the index quote is of."""
    match = _STAMP.search(body.decode("gb18030", errors="replace"))
    if match is None:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y%m%d%H%M%S").date()
    except ValueError:
        return None


def fetch(
    fetcher: Fetcher, kind: str, session: Session, clock: Callable[[], datetime]
) -> RealtimeResult:
    """Every board of *kind*; raises :class:`RealtimeUnavailable` when a page fails."""
    check_kind(kind)
    asked_at = clock()
    rows: dict[str, dict] = {}
    dated: date | None = None
    total = 0

    def fail(exc: FetchError) -> RealtimeUnavailable:
        attempt = Attempt(tencent.SOURCE, total, 0, (str(exc),))
        return RealtimeUnavailable(f"no source answered sectors: tencent: {exc}", (attempt,))

    def read(requests: list[Request]) -> None:
        nonlocal total
        for request, body in zip(requests, fetcher.fetch_all(requests), strict=True):
            if isinstance(body, FetchError):
                raise body
            page, total = parse_page(kind, request, body)
            for row in page:
                rows.setdefault(row["code"], row)

    first = page_request(kind, 0)
    try:
        opening, stamp = fetcher.fetch_all([first, anchor_request()])
        if isinstance(opening, FetchError):
            raise opening
        page, total = parse_page(kind, first, opening)
        rows.update({row["code"]: row for row in page})
        if not isinstance(stamp, FetchError):
            dated = parse_anchor(stamp)
        read([page_request(kind, offset) for offset in range(PAGE, total, PAGE)])
        if len(rows) < total:
            read([page_request(kind, offset, "up") for offset in range(0, total, PAGE)])
    except FetchError as exc:
        raise fail(exc) from None
    if not rows:
        raise RealtimeUnavailable(
            "no source answered sectors: tencent: an empty ranking",
            (Attempt(tencent.SOURCE, total, 0),),
        )
    frame = pl.DataFrame(list(rows.values()), infer_schema_length=None).with_columns(
        session_date=pl.lit(dated, dtype=pl.Date),
        is_stale=pl.lit(None if dated is None else dated < session.date, dtype=pl.Boolean),
        fetched_at=pl.lit(clock()).dt.convert_time_zone(SHANGHAI_ZONE),
        source=pl.lit(tencent.SOURCE),
        origin=pl.lit("realtime"),
    )
    warnings = []
    if not session.live:
        warnings.append(
            f"the session of {session.date.isoformat()} is {session.state}: "
            "these prices are not moving now"
        )
    if dated is None:
        warnings.append("the index quote that dates the ranking did not answer")
    if len(rows) < total:
        warnings.append(
            f"{total - len(rows)} of {total} boards moved between pages and are left out"
        )
    receipt = RealtimeReceipt(
        kind="sectors",
        session=session,
        asked_at=asked_at,
        attempts=(Attempt(tencent.SOURCE, total, len(rows)),),
        missing={},
        precision={},
        warnings=tuple(warnings),
    )
    return RealtimeResult(frame.select(pl.col(n).cast(t) for n, t in SCHEMA.items()), receipt)
