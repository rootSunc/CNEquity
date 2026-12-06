"""The market interfaces ``query.reader`` and ``query.views`` ask.

The market registers its implementations when its query package is imported
(``cnequity.query``); the core names no market.
"""

from __future__ import annotations

from equitylake_core.market import Adjustment

_adjustment: Adjustment | None = None


def register_adjustment(adjustment: Adjustment) -> None:
    """Set how ``adjust=`` prices and the adjusted views are made."""
    global _adjustment
    _adjustment = adjustment


def market_adjustment() -> Adjustment:
    if _adjustment is None:
        raise LookupError("no market adjustment registered; import the market's query package")
    return _adjustment
