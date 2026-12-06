"""Central bank policy-rate series inside the Jin10 economic calendar.

A rate decision is an ordinary calendar release; its Jin10 ``indicator_id``
(stored as ``economic_calendar.indicator_code``) names the series across years
while the indicator text changes. Measured 2026-10-30 over the 2008- backfill.
``policy`` marks the one rate a bank steers by; the others are its corridor or
a retired benchmark. A bank that changed its framework has more than one
policy series over time (BoJ: 285 to 2024-01, 8060 from 2024-03).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import NamedTuple

from cnequity.domain.read_rules import ExtraView


class RateSeries(NamedTuple):
    indicator_code: str
    bank: str
    rate: str
    policy: bool


CENTRAL_BANK_RATES: tuple[RateSeries, ...] = (
    RateSeries("jin10:77", "Fed", "federal funds target, upper bound", True),
    RateSeries("jin10:990", "Fed", "federal funds target, lower bound", False),
    RateSeries("jin10:753", "ECB", "main refinancing rate", True),
    RateSeries("jin10:395", "ECB", "deposit facility rate", False),
    RateSeries("jin10:419", "ECB", "marginal lending rate", False),
    RateSeries("jin10:638", "BoE", "bank rate", True),
    RateSeries("jin10:285", "BoJ", "policy-rate balance rate", True),
    RateSeries("jin10:8060", "BoJ", "target rate, upper bound", True),
    RateSeries("jin10:8061", "BoJ", "target rate, lower bound", False),
    RateSeries("jin10:1417", "PBoC", "1-year loan prime rate", True),
    RateSeries("jin10:1416", "PBoC", "5-year loan prime rate", False),
    RateSeries("jin10:960", "PBoC", "1-year lending benchmark", True),
    RateSeries("jin10:961", "PBoC", "1-year deposit benchmark", False),
    RateSeries("jin10:557", "HKMA", "base rate", True),
    RateSeries("jin10:800", "BoC", "overnight rate target", True),
    RateSeries("jin10:862", "RBA", "cash rate target", True),
    RateSeries("jin10:591", "RBNZ", "official cash rate", True),
    RateSeries("jin10:1420", "SNB", "policy rate", True),
    RateSeries("jin10:943", "SNB", "deposit rate", False),
    RateSeries("jin10:1511", "Riksbank", "policy rate", True),
    RateSeries("jin10:1456", "Norges Bank", "policy rate", True),
    RateSeries("jin10:615", "BoK", "base rate", True),
    RateSeries("jin10:897", "RBI", "repo rate", True),
    RateSeries("jin10:898", "RBI", "reverse repo rate", False),
    RateSeries("jin10:1017", "CBR", "key rate", True),
    RateSeries("jin10:1015", "BCB", "Selic rate", True),
    RateSeries("jin10:1019", "Banxico", "overnight interbank target", True),
    RateSeries("jin10:8098", "BCCh", "monetary policy rate", True),
    RateSeries("jin10:1020", "BI", "7-day reverse repo rate", True),
    RateSeries("jin10:1461", "BoT", "policy rate", True),
    RateSeries("jin10:1457", "BSP", "policy rate", True),
    RateSeries("jin10:1016", "CBRT", "one-week repo rate", True),
    RateSeries("jin10:1018", "SARB", "repo rate", True),
)


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _central_bank_rates_sql(columns: Callable[[str], set[str]]) -> str:
    """One row per rate decision, joined from the calendar by Jin10 series id."""
    series = ", ".join(
        f"({_literal(s.indicator_code)}, {_literal(s.bank)}, "
        f"{_literal(s.rate)}, {str(s.policy).upper()})"
        for s in CENTRAL_BANK_RATES
    )
    present = columns("economic_calendar")
    # A lake written before indicator_code existed has no series to join.
    extra = ", ".join(
        f"NULL::{kind} AS {name}"
        for name, kind in (("indicator_code", "VARCHAR"), ("withdrawn", "BOOLEAN"))
        if name not in present
    )
    calendar = f"(SELECT *, {extra} FROM economic_calendar)" if extra else "economic_calendar"
    return f"""
        SELECT s.bank, s.rate, s.policy, c.country, c.event_date, c.event_time,
               c.forecast, c.previous, c.actual,
               c.actual - c.previous AS change,
               c.actual - c.forecast AS surprise,
               c.indicator, c.indicator_code, c.event_id
        FROM {calendar} c
        JOIN (VALUES {series}) AS s(indicator_code, bank, rate, policy)
          ON c.indicator_code = s.indicator_code
        WHERE NOT coalesce(c.withdrawn, FALSE)
        """


CENTRAL_BANK_RATES_VIEW = ExtraView(
    "central_bank_rates", ("economic_calendar",), _central_bank_rates_sql
)
