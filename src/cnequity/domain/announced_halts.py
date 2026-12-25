"""Suspension sessions an issuer's own announcements state, for bar coverage.

While EastMoney push2 is unavailable a Shanghai halt has no first-hand status
row until Baostock catches up, about a week later; the only same-day record is
the carried board (``eastmoney_cached``), which cannot excuse a missing bar.
The issuer's announcement index already says when a multi-session halt began,
that it continues, and when it ends.

Only bracketed spans count: a session is a halt when it falls strictly between
a suspension notice and a later continuation or resumption notice for the same
symbol, each arriving within :data:`CONFIRM_WITHIN_SESSIONS` of the last. The
notice days themselves are excluded (a notice can precede or follow the halt
by a session), and nothing is extrapolated past the last notice. Advance
notices (``提示性``, ``直至终止上市``), one-day and check halts, risk-warning
halts, convertible-conversion halts and subsidiaries' notices never open a
span. Measured on the 2015–2026 lake this yielded 3,929 sessions over 555
symbols with no positive-volume bar on any of them.
"""

from __future__ import annotations

import bisect
import re
from collections.abc import Iterator
from datetime import date
from itertools import groupby
from operator import itemgetter

import polars as pl

#: ``trading_status.source`` for rows read from the announcement index.
ANNOUNCEMENT_SOURCE = "announcement"
#: Longest gap between notices of one halt; progress notices are weekly.
CONFIRM_WITHIN_SESSIONS = 10
#: Notice scan increment. A chain can cross any number of these windows.
LOOKBACK_DAYS = 60

_EXCLUDED = re.compile(
    "转股|停牌前|子公司|债|风险警示|临时停牌|停牌一天|核查|暂不复牌|提示性|直至终止上市"
)
_CONTINUE = re.compile("进展|继续停牌|停牌期间")
_OPEN = re.compile(r"停牌(的)?公告")
#: Order of a symbol's notices published on the same day.
_SAME_DAY_ORDER = {"resume": 0, "continue": 1, "open": 2}


def classify_title(title: str | None) -> str | None:
    """``open`` / ``continue`` / ``resume`` for a halt notice, else ``None``."""
    if not title or _EXCLUDED.search(title):
        return None
    if "复牌" in title:
        return "resume"
    if _CONTINUE.search(title):
        return "continue"
    if _OPEN.search(title):
        return "open"
    return None


def _ordered_notices(announcements: pl.DataFrame) -> pl.DataFrame:
    title = pl.col("title")
    kind = (
        pl.when(title.is_null() | (title == "") | title.str.contains(_EXCLUDED.pattern))
        .then(None)
        .when(title.str.contains("复牌", literal=True))
        .then(pl.lit("resume"))
        .when(title.str.contains(_CONTINUE.pattern))
        .then(pl.lit("continue"))
        .when(title.str.contains(_OPEN.pattern))
        .then(pl.lit("open"))
        .otherwise(None)
        .alias("kind")
    )
    return (
        announcements.select("symbol", "announce_date", "title")
        .with_columns(kind)
        .drop_nulls(["symbol", "announce_date", "kind"])
        .unique(["symbol", "announce_date", "kind"])
        # Notices of one day about a halt already under way come before a new
        # one: a resumption closes the old span and a progress notice extends
        # it before an opening notice starts the next. Without a fixed order
        # within a day the spans changed from one read to the next.
        .with_columns(_rank=pl.col("kind").replace_strict(_SAME_DAY_ORDER, return_dtype=pl.Int8))
        .sort("symbol", "announce_date", "_rank")
    )


def _notices_by_symbol(
    announcements: pl.DataFrame,
) -> Iterator[tuple[str, Iterator[tuple[str, date, str]]]]:
    """Each symbol with its ordered notices, in one pass over the sorted rows.

    A frame per symbol cost about a second per call on a whole-market window.
    """
    rows = _ordered_notices(announcements).select("symbol", "announce_date", "kind").iter_rows()
    return groupby(rows, key=itemgetter(0))


def carry_in_symbols(notices: pl.DataFrame, sessions: list[date], start: date) -> list[str]:
    """Which notice chains could still depend on an opening before this scan?

    Assume an opening just before the first scanned session. An earlier
    opening can reach the requested window only if each progress notice is
    close enough, with no intervening restart or resumption. This assumption
    selects symbols to read, never actual evidence for a suspension.
    """
    first = bisect.bisect_left(sessions, start)
    if first == len(sessions):
        return []
    # Only the first confirmation past the left edge can matter.
    limit = first + CONFIRM_WITHIN_SESSIONS
    if limit < len(sessions):
        notices = notices.filter(pl.col("announce_date") <= sessions[limit])
    candidates = []
    for symbol, rows in _notices_by_symbol(notices):
        last = 0
        for _, day, kind in rows:
            index = bisect.bisect_left(sessions, day)
            if kind == "open" or index - last > CONFIRM_WITHIN_SESSIONS:
                break
            if index > first:
                candidates.append(symbol)
                break
            if kind == "resume":
                break
            last = index
    return candidates


#: Halt keys already classified for one notice table and session list.
_HALT_KEYS: dict[tuple, set[tuple[str, date]]] = {}


def announced_halt_keys(announcements: pl.DataFrame, sessions: list[date]) -> set[tuple[str, date]]:
    """(symbol, session) pairs bracketed by halt notices, see the module docstring."""
    if announcements.is_empty() or not sessions:
        return set()
    sessions = sorted(sessions)
    cache_key = None
    if {"symbol", "announce_date", "title"} <= set(announcements.columns):
        cache_key = (
            announcements.height,
            tuple(sessions),
            hash(tuple(announcements.select("symbol", "announce_date", "title").iter_rows())),
        )
        hit = _HALT_KEYS.get(cache_key)
        if hit is not None:
            return set(hit)
    keys: set[tuple[str, date]] = set()
    for symbol, rows in _notices_by_symbol(announcements):
        opened: int | None = None
        last = 0
        for _, day, kind in rows:
            index = bisect.bisect_left(sessions, day)
            if kind == "open":
                opened = last = index
                continue
            if opened is None:
                continue
            if index - last > CONFIRM_WITHIN_SESSIONS:
                opened = None
                continue
            keys.update((symbol, sessions[i]) for i in range(opened + 1, min(index, len(sessions))))
            if kind == "resume":
                opened = None
            else:
                last = index
    if cache_key is not None:
        if len(_HALT_KEYS) > 16:
            _HALT_KEYS.clear()
        _HALT_KEYS[cache_key] = keys
        return set(keys)
    return keys
