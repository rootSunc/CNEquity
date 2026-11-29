"""The report-date helpers EastMoney's capital datasets share (``cnequity.datasets.*``)."""

from __future__ import annotations

import logging
from datetime import date

logger = logging.getLogger(__name__)


def _em_datetime_to_date(value) -> date | None:
    """``2024-08-16 00:00:00`` → ``date``; the report never sends a bare date."""
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _rows_for_report_date(raw: list[dict], field: str, expected: date) -> list[dict]:
    rows = [item for item in raw if _report_row_matches_date(item, field, expected)]
    dropped = len(raw) - len(rows)
    if dropped:
        logger.warning(
            "EastMoney capital dropped %d row(s) with invalid or unexpected %s for %s",
            dropped,
            field,
            expected.isoformat(),
        )
    if raw and not rows:
        raise RuntimeError(
            f"EastMoney capital response contains no {field} row for {expected.isoformat()}"
        )
    return rows


def _report_row_matches_date(item: dict, field: str, expected: date) -> bool:
    actual = _em_datetime_to_date(item.get(field))
    if actual == expected:
        return True
    return False
