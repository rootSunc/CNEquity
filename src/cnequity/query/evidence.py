"""Reports on what a lake can back: read-only, from what it already holds.

Each takes the :class:`~cnequity.config.Config` that
``cnequity.query.resolve_config`` returns. None of them fetches anything.
"""

from cnequity.quality.cash_rights import reviewed_rights_inventory
from cnequity.quality.ex_events import unexplained_factor_steps
from cnequity.quality.historical_validity import historical_universe_validity
from cnequity.quality.st_coverage import (
    current_st_universe,
    st_evidence_coverage_report,
    st_evidence_supported_window,
)

__all__ = [
    "current_st_universe",
    "historical_universe_validity",
    "reviewed_rights_inventory",
    "st_evidence_coverage_report",
    "st_evidence_supported_window",
    "unexplained_factor_steps",
]
