"""The last trading day of an exchange option, from the exchanges' rules.

A live quote does not say when a commodity option expires, and the lake may
not be there to ask. The rules below gave the exchange's own date for every
live series of ``option_contracts`` on 2026-12-26 (SHFE, INE, GFEX, CFFEX and
the CZCE products listed here); DCE publishes no contract table the lake
holds, so its rule was checked on the last day the 2701 series of ten
products traded (2026-12-16).

=========  ==================================================================
exchange   last trading day, M being the underlying's delivery month
=========  ==================================================================
SHFE       fifth trading day from the end of M-1 (FU: tenth)
INE        the same (SC: thirteenth, LU: tenth)
DCE        twelfth trading day of M-1
GFEX       fifth trading day of M-1
CZCE       third trading day from the end of those up to the 15th of M-1
           (AP, CJ, PX: third from the end of M-2)
CFFEX      third Friday of M itself, or the next trading day
SSE, SZSE  fourth Wednesday of M itself, or the next trading day
=========  ==================================================================

These are the rules in force now: CZCE series up to 2023 followed another one.
CZCE's second series (``MS``), SO, and CJ from its 2712 series follow other
rules: ``None``.
"""

from __future__ import annotations

from datetime import date, timedelta

from cnequity.domain.holidays_cn import HOLIDAY_SCHEDULES, exchange_may_open

#: Trading days from the end of the month before delivery.
_FROM_THE_END = {("SHF", "FU"): 10, ("INE", "SC"): 13, ("INE", "LU"): 10}
#: (n, weekday): the n-th Friday, Wednesday of the month.
_NTH_WEEKDAY = {"CFE": (3, 4), "SH": (4, 2), "SZ": (4, 2)}
_CZC_TWO_MONTHS_BEFORE = frozenset({"AP", "CJ", "PX"})


def _sessions(year: int, month: int) -> list[date]:
    day, out = date(year, month, 1), []
    while day.month == month:
        if exchange_may_open(day):
            out.append(day)
        day += timedelta(days=1)
    return out


def option_expiry(exchange: str, product: str, year: int, month: int) -> date | None:
    """When options of *product* on the *year*-*month* contract last trade.

    ``None`` for a series the rules do not cover, and for a year whose
    holidays are not published yet.
    """
    if year not in HOLIDAY_SCHEDULES:
        return None

    def before(months: int) -> list[date]:
        at = year * 12 + month - 1 - months
        return _sessions(at // 12, at % 12 + 1)

    if exchange in _NTH_WEEKDAY:
        nth, weekday = _NTH_WEEKDAY[exchange]
        first = date(year, month, 1)
        day = first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (nth - 1))
        while not exchange_may_open(day):
            day += timedelta(days=1)
        return day
    if exchange in ("SHF", "INE"):
        return before(1)[-_FROM_THE_END.get((exchange, product), 5)]
    if exchange == "DCE":
        return before(1)[11]
    if exchange == "GFE":
        return before(1)[4]
    if exchange == "CZC" and product != "SO":
        if product == "CJ" and (year, month) >= (2027, 12):
            return None
        if product in _CZC_TWO_MONTHS_BEFORE:
            return before(2)[-3]
        return [day for day in before(1) if day.day <= 15][-3]
    return None
