"""A scope is planned into one work item per dataset that still owes, inputs first."""

from __future__ import annotations

import contextlib
from datetime import date

import polars as pl
import pytest

import cnequity.steps  # noqa: F401 — register steps
from cnequity.config import Config
from cnequity.orchestrator import scope as scope_mod
from cnequity.orchestrator.scope import ScopeRequest, WorkItem, dependency_order, work_items
from equitylake_core.plan import DatasetPlan


def test_inputs_come_before_what_is_built_from_them():
    order = dependency_order(
        ["industry_index", "adj_factors", "daily_bars", "trading_calendar", "instruments"]
    )
    assert order.index("trading_calendar") < order.index("daily_bars")
    assert order.index("instruments") < order.index("daily_bars")
    assert order.index("daily_bars") < order.index("adj_factors")
    assert order.index("adj_factors") < order.index("industry_index")


def test_a_request_round_trips_through_its_payload():
    request = ScopeRequest(("daily_bars",), date(2016, 1, 1), date(2026, 12, 16), "empty", ("A",))
    assert ScopeRequest.from_payload(request.payload()) == request


def _plan(name, rows):
    return DatasetPlan(name, pl.DataFrame(rows, schema=["period", "entity", "state"], orient="row"))


@pytest.fixture
def planner(monkeypatch):
    plans: dict[str, DatasetPlan] = {}
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.ledger", lambda config: contextlib.nullcontext(None)
    )
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.planned",
        lambda config, catalog, scope, wanted: {name: plans[name] for name in wanted},
    )
    return plans


def test_each_owing_dataset_becomes_one_item_over_its_owed_span(tmp_path, planner):
    planner["daily_bars"] = _plan(
        "daily_bars",
        [
            ("2026-12-01", "A", "covered"),
            ("2026-12-02", "A", "gap"),
            ("2026-12-09", "B", "gap"),
            ("2026-12-10", "B", "not_due"),
        ],
    )
    planner["earnings_disclosure_schedule"] = _plan(
        "earnings_disclosure_schedule", [("2026Q3", "", "gap")]
    )
    planner["adj_factors"] = _plan("adj_factors", [("2026-12-02", "A", "blocked")])
    planner["margin_trading"] = _plan("margin_trading", [("2026-12-02", "", "covered")])
    cfg = Config(data_root=tmp_path / "data")
    request = ScopeRequest(
        ("adj_factors", "margin_trading", "earnings_disclosure_schedule", "daily_bars"),
        date(2026, 6, 1),
        date(2026, 12, 16),
    )

    items = {item.dataset: item for item in work_items(cfg, request)}

    assert items["daily_bars"] == WorkItem("daily_bars", date(2026, 12, 2), date(2026, 12, 9), 2)
    # A quarter is owed over its whole span, clipped to the request.
    assert (
        items["earnings_disclosure_schedule"].start,
        items["earnings_disclosure_schedule"].end,
    ) == (
        date(2026, 7, 1),
        date(2026, 9, 30),
    )
    assert items["adj_factors"].blocked == 1
    assert "margin_trading" not in items
    order = [item.dataset for item in work_items(cfg, request)]
    assert order.index("daily_bars") < order.index("adj_factors")


def test_an_unknown_dataset_is_refused(tmp_path):
    with pytest.raises(KeyError):
        work_items(
            Config(data_root=tmp_path / "data"),
            ScopeRequest(("nope",), date(2026, 1, 1), date(2026, 1, 2)),
        )


def test_only_datasets_no_step_writes_lack_a_producer():
    """These come from their own commands (delisting evidence, corrections) or a retired source."""
    from cnequity.domain.datasets import DATASETS

    missing = sorted(name for name in DATASETS if scope_mod.producer(name) is None)
    assert missing == [
        "cell_decisions",
        "delisting_events",
        "delisting_evidence",
        "northbound_flows",
    ]
