"""Rows that arrive after a session was derived bring its derived days up to date."""

from datetime import date
from types import SimpleNamespace

import pytest

from cnequity.quality import derived_inputs
from cnequity.services import late_inputs

DAY, PRIOR = date(2026, 12, 30), date(2026, 12, 29)


@pytest.fixture
def lake(monkeypatch):
    state = SimpleNamespace(
        seen=[],
        filled=0,
        revised={},
        scheduled=frozenset({"market_breadth", "limit_prices", "industry_index"}),
    )

    def fill(config, session):
        state.seen.append("status")
        if isinstance(state.filled, Exception):
            raise state.filled
        return state.filled

    def revised(config, name, start, end):
        assert end == DAY
        return state.revised.get(name, [])

    class Engine:
        def run_job(self, name, *, trade_date, waves):
            state.seen.append((name, trade_date, waves[0].steps))
            return {"run_id": "r", "status": "success"}

    monkeypatch.setattr(late_inputs, "fill_status", fill)
    monkeypatch.setattr(derived_inputs, "revised_days", revised)
    monkeypatch.setattr(
        "cnequity.orchestrator.upkeep.scheduled_outputs", lambda config: state.scheduled
    )
    monkeypatch.setattr("cnequity.orchestrator.upkeep.kept_current", lambda *_, **__: True)
    state.settle = lambda: late_inputs.settle(object(), Engine(), DAY)
    return state


def test_every_tracked_dataset_has_a_step_and_only_known_steps_are_named():
    import cnequity.steps  # noqa: F401
    from cnequity.orchestrator.registry import STEP_REGISTRY

    assert set(late_inputs._STEPS) == set(derived_inputs.SAME_DAY)
    for name, steps in late_inputs._STEPS.items():
        assert name in STEP_REGISTRY[steps[0]].outputs
        assert set(steps) <= set(STEP_REGISTRY)


def test_status_is_filled_before_the_changed_days_are_derived(lake):
    lake.filled = 360
    lake.revised = {"limit_prices": [PRIOR, DAY], "market_breadth": [PRIOR]}
    result = lake.settle()
    steps = ["market_breadth", "limit_prices", "compact"]
    assert lake.seen == ["status", ("daily:closing", DAY, steps)]
    assert result["status_rows"] == 360
    assert result["days"]["limit_prices"] == ["2026-12-29", "2026-12-30"]


def test_nothing_runs_when_every_table_agrees_with_its_inputs(lake):
    assert lake.settle() is None
    assert lake.seen == ["status"]


def test_a_dataset_the_lake_does_not_schedule_is_left_alone(lake):
    lake.scheduled = frozenset({"market_breadth"})
    lake.revised = {"limit_prices": [DAY]}
    assert lake.settle() is None


def test_a_failed_fill_does_not_stop_the_derivations(lake):
    lake.filled = RuntimeError("locked")
    lake.revised = {"market_breadth": [DAY]}
    assert lake.settle()["status"] == "success"
