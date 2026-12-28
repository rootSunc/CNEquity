"""The repairs whose need is provable offline, run by daily maintenance.

Each one plans from what the lake already holds, so on a lake that needs
nothing it reads and returns. When its plan finds rows, it applies them under
the same lock and re-check its command once did:

* ``stock_listing_dates``: a stock's listing date from the official calendar
  its archived evidence names (first, because the status repair reads it);
* ``status_beijing_delisted``: recent inferred retirements contradicted by
  the corrected security master and actual trades;
* ``status_traded``: status keys for sessions a security actually traded;
* ``fund_volume``: fund bars with zero volume but positive turnover, from
  archived exchange quantities;
* ``bar_fields``: the previous close recent bars, and the amount recent
  Beijing bars, were published without, from the exchange board kept for the
  day. SZSE is asked for a session with none kept, and TDX for the Beijing
  amounts no board states. A Beijing volume a vendor stated short of the kept
  board takes the board's volume and amount;
* ``misbound_actions``: ex-rights events taken from another security's TDX
  answer, proven by the archived answers (before the gap repair, so that it
  does not read them as the security's own);
* ``corporate_action_gaps``: ex-rights events the lake lacks, shown by both
  factor sources or by the exchange's own previous close (after ``bar_fields``,
  which fills it). It asks Baostock and then the issuer's notices, and only
  when its offline plan found a gap;
* ``statement_dates``: old financial statements the vendor dates by the next
  year's report, moved to the day their own appeared;
* ``session_decisions``: sessions without a bar that kept answers speak about,
  decided by the session rules (last, because a missing bar takes its factor
  only where the lake shows no corporate action). Where one source speaks
  alone it asks THS, a few year files a run.

None of them invents a value: what its evidence cannot prove stays a gap.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

logger = logging.getLogger(__name__)

#: The first session of the Shanghai exchange: the status repair's whole range.
_FIRST_SESSION = date(1990, 12, 19)


def _status_beijing_delisted(config, today: date) -> dict:
    from cnequity.quality.planned_coverage import SYNC_DAYS
    from cnequity.storage.repairs.status_beijing import repair_beijing_delisted_status

    return repair_beijing_delisted_status(
        config, start=today - timedelta(days=SYNC_DAYS), end=today, apply=True
    )


def _status_traded(config, today: date) -> dict:
    from cnequity.storage.repairs.status_traded import repair_status_traded

    return repair_status_traded(config, start=_FIRST_SESSION, end=today, apply=True)


def _listing_dates(config, today: date) -> dict:
    from cnequity.storage.repairs.stock_listing_dates import repair_stock_listing_dates

    return repair_stock_listing_dates(config, apply=True)


def _fund_volume(config, today: date) -> dict:
    from cnequity.storage.repairs.fund_volume import repair_fund_volume

    return repair_fund_volume(config, apply=True)


def _bar_fields(config, today: date) -> dict:
    from cnequity.storage.repairs.bar_fields import repair_bar_fields

    return repair_bar_fields(config, today, apply=True)


def _misbound_actions(config, today: date) -> dict:
    from cnequity.storage.repairs.misbound_actions import repair_misbound_actions

    return repair_misbound_actions(config, apply=True)


def _corporate_action_gaps(config, today: date) -> dict:
    from cnequity.storage.repairs.corporate_action_gaps import repair_corporate_action_gaps

    return repair_corporate_action_gaps(config, today, apply=True)


def _statement_dates(config, today: date) -> dict:
    from cnequity.storage.repairs.statement_dates import repair_statement_dates

    return repair_statement_dates(config, apply=True)


def _session_decisions(config, today: date) -> dict:
    from cnequity.storage.repairs.session_decisions import repair_session_decisions

    return repair_session_decisions(config, today)


ROUTINE = (
    ("stock_listing_dates", _listing_dates),
    ("status_beijing_delisted", _status_beijing_delisted),
    ("status_traded", _status_traded),
    ("fund_volume", _fund_volume),
    ("bar_fields", _bar_fields),
    ("misbound_actions", _misbound_actions),
    ("corporate_action_gaps", _corporate_action_gaps),
    ("statement_dates", _statement_dates),
    ("session_decisions", _session_decisions),
)


def run_routine_repairs(config, today: date) -> list[dict]:
    """Each routine repair's outcome: ``applied``, rows, or the error that stopped it.

    One failing does not stop the rest; maintenance reports it without failing.
    """
    outcomes = []
    for name, repair in ROUTINE:
        try:
            report = repair(config, today) or {}
        except Exception as exc:  # noqa: BLE001 — one repair cannot stop maintenance
            logger.warning("routine repair %s failed: %s", name, exc)
            outcomes.append({"repair": name, "error": f"{type(exc).__name__}: {exc}"})
            continue
        rows = report.get("rows", report.get("missing", 0))
        outcome = {
            "repair": name,
            "applied": bool(report.get("applied")),
            "rows": rows if isinstance(rows, int) else len(rows),
            "revision": report.get("revision"),
        }
        if report.get("removed"):
            outcome["removed"] = True  # its rows were taken out, not written
        if report.get("held"):  # suspect rows whose evidence is incomplete
            outcome["held"] = len(report["held"])
        outcomes.append(outcome)
    return outcomes
