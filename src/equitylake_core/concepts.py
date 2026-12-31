"""Column names every market uses for the same thing.

Two markets on this engine name a shared idea one way, with one type, so a
reader moving between them, or a tool reading both, does not translate. Each
:data:`CONCEPTS` entry is a column name, its SQL type and what it means;
:data:`SYNONYMS` are names a market must not use for one of them.

A market checks its registry with :func:`check` in a test. A column that is a
concept by name but has to differ (a public field older than this list) is
named in *allowed* with its reason, so the exception is written down rather
than silent.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

__all__ = [
    "CONCEPTS",
    "Concept",
    "SYNONYMS",
    "check",
]


@dataclass(frozen=True)
class Concept:
    #: SQL type, as a registry declares it.
    type: str
    meaning: str


CONCEPTS: Mapping[str, Concept] = {
    "trade_date": Concept(
        "DATE", "The trading session a row belongs to, in the market's own calendar."
    ),
    "symbol": Concept("VARCHAR", "The market's code for the instrument, as it was on that day."),
    "open": Concept("DOUBLE", "First trade price of the session, unadjusted."),
    "high": Concept("DOUBLE", "Highest trade price of the session, unadjusted."),
    "low": Concept("DOUBLE", "Lowest trade price of the session, unadjusted."),
    "close": Concept("DOUBLE", "Closing price of the session, unadjusted."),
    "volume": Concept("BIGINT", "Shares (or contracts) traded."),
    "amount": Concept("DOUBLE", "Value traded, in the market's currency."),
    "name": Concept("VARCHAR", "The instrument's or issuer's display name."),
    "exchange": Concept("VARCHAR", "The venue the instrument is listed on."),
    "asset_type": Concept(
        "VARCHAR", "What kind of instrument it is, in the market's own vocabulary."
    ),
    "list_date": Concept("DATE", "First day the instrument was listed."),
    "delist_date": Concept("DATE", "Day the instrument stopped being listed."),
    "ex_date": Concept("DATE", "First session that trades without the entitlement."),
    "action_type": Concept(
        "VARCHAR", "The kind of corporate action, in the market's own vocabulary."
    ),
    "event_date": Concept("DATE", "Day an event took effect."),
    "event_type": Concept("VARCHAR", "The kind of event, in the market's own vocabulary."),
    "as_of_date": Concept("DATE", "Day a reported figure describes."),
    "market_cap": Concept("DOUBLE", "Price times shares outstanding, in the market's currency."),
    "indicator_id": Concept("VARCHAR", "Which macroeconomic series an observation belongs to."),
    "source": Concept("VARCHAR", "Where the row came from."),
}

#: A name a market must not use, and the concept name to use instead.
SYNONYMS: Mapping[str, str] = {
    "date": "trade_date",
    "action": "action_type",
    "listed": "list_date",
    "delisted": "delist_date",
    "type": "asset_type",
    "event": "event_type",
    "as_of": "as_of_date",
    "total_mv": "market_cap",
    "total_market_cap": "market_cap",
    "series_id": "indicator_id",
}


def check(registry: Iterable, allowed: Mapping[str, str] = {}) -> list[str]:  # noqa: B006
    """What in *registry* departs from the shared names, one line each.

    *allowed* maps ``dataset.column`` to the reason a known departure stays.
    """
    problems = []
    for spec in registry:
        for column, kind in spec.columns.items():
            where = f"{spec.name}.{column}"
            if where in allowed:
                continue
            if column in SYNONYMS:
                problems.append(f"{where}: call it {SYNONYMS[column]}")
            concept = CONCEPTS.get(column)
            if concept is not None and kind.upper() != concept.type:
                problems.append(f"{where}: {kind}, the shared type is {concept.type}")
    return problems
