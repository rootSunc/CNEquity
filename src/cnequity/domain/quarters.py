"""Report periods: quarter-end dates and their ``2026Q3`` labels."""

from __future__ import annotations

from datetime import date


def quarter_ends(start: date, end: date) -> list[date]:
    """Quarter-end dates in ``[start, end]``, oldest first."""
    ends = ((3, 31), (6, 30), (9, 30), (12, 31))
    periods = (date(year, *last) for year in range(start.year, end.year + 1) for last in ends)
    return [period for period in periods if start <= period <= end]


def quarter_label(period: date) -> str:
    """2026-09-30 → ``2026Q3``."""
    return f"{period.year}Q{(period.month - 1) // 3 + 1}"


def quarter_end(label: str) -> date:
    """The last day of a quarter label (``2026Q3`` → 2026-09-30)."""
    year, quarter = int(label[:4]), int(label[5:])
    return date(year, quarter * 3, 30 if quarter in (2, 3) else 31)
