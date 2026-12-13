"""Daily maintenance applies the repairs the lake itself proves are needed."""

from __future__ import annotations

from datetime import date

from tests.unit.test_status_traded import lake  # noqa: F401 — the fixture

from cnequity.storage.repairs import routine
from cnequity.storage.revisions import RevisionStore


def test_a_lake_with_traded_keys_missing_status_gets_them(lake, settle):  # noqa: F811
    settle(lake)
    store = RevisionStore(lake.meta_root, lake.curated_root, lake.derived_root)
    before = store.current_pointer("trading_status")["revision"]

    outcomes = {o["repair"]: o for o in routine.run_routine_repairs(lake, date(2026, 7, 3))}

    assert outcomes["status_traded"]["applied"] is True
    assert outcomes["status_traded"]["rows"] == 4
    assert store.current_pointer("trading_status")["revision"] != before
    # No factor arbitration evidence: nothing to plan from, so nothing to do.
    assert outcomes["corporate_action_gaps"] == {
        "repair": "corporate_action_gaps",
        "applied": False,
        "rows": 0,
        "revision": None,
    }
    # A second pass finds nothing left.
    again = {o["repair"]: o for o in routine.run_routine_repairs(lake, date(2026, 7, 3))}
    assert again["status_traded"]["applied"] is False


def test_one_failing_repair_does_not_stop_the_rest(monkeypatch):
    ran = []

    def failing(config, today):
        ran.append("first")
        raise RuntimeError("source down")

    def fine(config, today):
        ran.append("second")
        return {"applied": True, "rows": 2, "revision": "r2"}

    monkeypatch.setattr(routine, "ROUTINE", (("first", failing), ("second", fine)))
    outcomes = routine.run_routine_repairs(object(), date(2026, 7, 3))

    assert ran == ["first", "second"]
    assert outcomes[0] == {"repair": "first", "error": "RuntimeError: source down"}
    assert outcomes[1] == {"repair": "second", "applied": True, "rows": 2, "revision": "r2"}


def test_listing_dates_are_repaired_before_the_status_keys_that_read_them():
    names = [name for name, _ in routine.ROUTINE]
    assert names.index("stock_listing_dates") < names.index("status_traded")
