"""Sina's minute line of a futures contract: what :class:`.futures.SinaFuturesSource` reads for ``intraday``.

``InnerFuturesNewService.getMinLine?symbol=RB2705`` answers JSONP: one
``["21:00", price, average, volume, open interest]`` per minute of the trading
day, its night session first; the first row adds the previous settlement and
the trading day. Checked on 2026-12-25/26:

* Sina names a minute by its start (RB2705's ``21:00`` holds the 16,899 lots
  its own bar list puts at ``21:01``), the lake's ``minute_bars`` by its end,
  so a label moves on by one. The auction (``08:59``) goes to the first minute
  and the lots stamped at a session's end (``15:00``) to its last;
* the volumes sum to the quote's: 203,120 lots for RB2705, 24,334 for IF2701;
* a minute without a trade has no row (TS2703 has nine);
* the average is the session's VWAP, whole numbers on CZCE.

Sina gives no turnover by the minute, so ``amount`` is null: a step of the
rounded average times the volume so far can be off by more than the minute's
own turnover.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta

import polars as pl

from cnequity.realtime._symbols import number, positive
from cnequity.realtime.market import previous_session
from cnequity.realtime.minutes import check_every
from equitylake_core.source import FetchError, Request

MINUTE_URL = (
    "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/x/"
    "InnerFuturesNewService.getMinLine?symbol="
)
_MINUTE = timedelta(minutes=1)
#: From here a row is a night's (the auction is at 20:55), and until here a night's after midnight.
_EVENING, _MORNING = time(20, 0), time(3, 0)

#: A stretch of continuous trading, as timestamps.
Segment = tuple[datetime, datetime]


def minute_request(source: str, symbol: str, kind: str) -> Request:
    code = symbol.split(".", 1)[0]
    return Request(
        source,
        f"futures_minutes:{code}",
        MINUTE_URL + code,
        archive=False,
        cells=((kind, symbol),),
    )


def segments(
    day: date, hours: Sequence[tuple[time, time]], night_end: time | None
) -> list[Segment]:
    """The stretches trading day *day* is made of, its night first."""
    out: list[Segment] = []
    if night_end is not None:
        eve = previous_session(day)
        ends = eve if night_end > _MORNING else eve + timedelta(days=1)
        out.append((datetime.combine(eve, time(21, 0)), datetime.combine(ends, night_end)))
    out += [(datetime.combine(day, start), datetime.combine(day, end)) for start, end in hours]
    return out


def _at(day: date, text: str) -> datetime:
    clock = time.fromisoformat(text)
    if clock >= _EVENING:
        return datetime.combine(previous_session(day), clock)
    if clock < _MORNING:
        return datetime.combine(previous_session(day) + timedelta(days=1), clock)
    return datetime.combine(day, clock)


def _label(start: datetime, stretches: Sequence[Segment]) -> datetime:
    """The end of the minute that starts at *start*, inside the stretch it belongs to."""
    for opens, ends in stretches:
        if start <= ends:
            return min(max(start, opens) + _MINUTE, ends)
    return start + _MINUTE


def parse_minutes(request: Request, body: bytes, stretches_of) -> list[dict]:
    """The line's rows; *stretches_of* gives a trading day's :func:`segments`."""
    text = body.decode("utf-8", errors="replace")
    try:
        points = json.loads(text[text.index("x(") + 2 : text.rindex(")")])
        if not points:
            return []
        day = date.fromisoformat(points[0][6])
        stretches = stretches_of(day)
        rows: dict[datetime, dict] = {}
        for point in points:
            minute = _label(_at(day, point[0]), stretches)
            volume = int(number(point[3]) or 0)
            held = number(point[4])
            row = rows.setdefault(minute, {"minute": minute, "volume": 0})
            row["price"] = positive(number(point[1])) or row.get("price")
            row["avg_price"] = positive(number(point[2])) or row.get("avg_price")
            row["open_interest"] = None if held is None else int(held)
            row["volume"] += volume
    except (ValueError, IndexError, TypeError) as exc:
        raise FetchError(request, f"unreadable Sina minute line: {exc}") from None
    return [{**row, "amount": None, "session_date": day} for row in rows.values()]


def merge(frame: pl.DataFrame, every: int, stretches: Sequence[Segment]) -> pl.DataFrame:
    """*frame*'s minutes *every* at a time, cut from the start of each stretch of trading.

    A bar never spans a break, so the one before it may be shorter (10:01 to
    10:15 with ``every=30``). It is labelled by the minute it ends, whether
    or not that minute traded; the last one by the latest minute it has.
    """
    check_every(every)
    if every == 1 or not frame.height:
        return frame
    minutes = frame["minute"].dt.replace_time_zone(None).to_list()

    def ends(minute: datetime) -> datetime:
        for opens, closes in stretches:
            if opens < minute <= closes:
                nth = (minute - opens - _MINUTE) // (every * _MINUTE)
                return min(opens + (nth + 1) * every * _MINUTE, closes)
        return minute

    bars = [ends(minute) for minute in minutes]
    labels = [bar if bar != bars[-1] else minutes[-1] for bar in bars]
    label = pl.Series("minute", labels, dtype=pl.Datetime("us")).dt.replace_time_zone(
        frame.schema["minute"].time_zone  # type: ignore[attr-defined]
    )
    last = [name for name in frame.columns if name not in ("minute", "volume")]
    return (
        frame.with_columns(label)
        .group_by("minute", maintain_order=True)
        .agg(*(pl.col(name).last() for name in last), pl.col("volume").sum())
        .select(frame.columns)
    )
