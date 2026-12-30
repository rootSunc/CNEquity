"""How to read ``trading_status`` rows: what counts as trading, suspended or under a risk warning.

``load`` applies these rules itself when it filters. They are here for a
caller who reads the rows and has to draw the same lines.
"""

from cnequity.domain.trading_status import (
    EVIDENCE_POINT_IN_TIME,
    LEGACY_ST_STATUSES,
    NON_TRADING_STATES,
    TRADING_STATES,
    evidence_rank,
    is_risk_warning,
    not_trading_expr,
    risk_warning_expr,
    risk_warning_value_expr,
)

__all__ = [
    "EVIDENCE_POINT_IN_TIME",
    "LEGACY_ST_STATUSES",
    "NON_TRADING_STATES",
    "TRADING_STATES",
    "evidence_rank",
    "is_risk_warning",
    "not_trading_expr",
    "risk_warning_expr",
    "risk_warning_value_expr",
]
