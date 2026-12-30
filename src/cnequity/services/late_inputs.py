"""Bring derived days up to date with input rows that arrived after them.

A daily run derives a session once. Bars a later retry or repair fills change
what those days would say, and the lake knows which: each derivation records
the input rows it read (``quality.derived_inputs``). This runs after such
writes, so that no table waits for the next daily update to agree with its inputs.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

from cnequity.config import WaveConfig
from cnequity.quality import derived_inputs

logger = logging.getLogger(__name__)

JOB = "daily:closing"

#: The step that derives each tracked dataset, in running order; one that stages
#: its rows is followed by ``compact``.
_STEPS: dict[str, tuple[str, ...]] = {
    "market_breadth": ("market_breadth",),
    "limit_prices": ("limit_prices", "compact"),
    "industry_index": ("derive_industry_index",),
}


def fill_status(config, session: date) -> int:
    """Status rows added for securities whose bars show they traded."""
    from cnequity.storage.repairs.status_traded import repair_status_traded

    start = session - timedelta(days=derived_inputs.WINDOW_DAYS)
    report = repair_status_traded(config, start=start, end=session, apply=True)
    return int(report["rows"]) if report.get("applied") else 0


def stale(config, session: date) -> dict[str, list[date]]:
    """The scheduled derived datasets with days made from other input rows than the lake holds."""
    from cnequity.orchestrator import upkeep

    scheduled = upkeep.scheduled_outputs(config)
    start = session - timedelta(days=derived_inputs.WINDOW_DAYS)
    found = {}
    for name in _STEPS:
        if name in scheduled and upkeep.kept_current(config, name, scheduled=scheduled):
            if days := derived_inputs.revised_days(config, name, start, session):
                found[name] = days
    return found


def settle(config, engine, session: date) -> dict | None:
    """Fill the status late bars prove, then derive the days whose inputs changed.

    None when every table already agrees with its inputs. Status comes first: breadth
    and limit prices read it.
    """
    try:
        filled = fill_status(config, session)
    except Exception as exc:  # noqa: BLE001 — the days below can still be derived
        logger.warning("trading_status: traded-status fill failed: %s", exc)
        filled = 0
    days = stale(config, session)
    if not days:
        return {"status": "success", "status_rows": filled, "days": {}} if filled else None
    result = engine.run_job(
        JOB,
        trade_date=session,
        waves=[
            WaveConfig(
                name="closing",
                parallel=False,
                steps=[step for name in days for step in _STEPS[name]],
            )
        ],
    )
    return {
        "run_id": result.get("run_id"),
        "status": result["status"],
        "status_rows": filled,
        "days": {name: [day.isoformat() for day in found] for name, found in days.items()},
    }
