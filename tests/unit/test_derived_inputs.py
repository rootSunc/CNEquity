"""A derived day is derived again when the input rows it read have changed since."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.quality import derived_inputs, planned_coverage

SESSIONS = [date(2026, 12, d) for d in (10, 11, 14, 15, 16)]


@pytest.fixture
def lake(tmp_path, monkeypatch):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import coverage as cov
    from equitylake_core.catalog import Catalog

    cfg = Config(data_root=tmp_path / "data")
    with Catalog(lake_root(cfg), create=True) as catalog:
        cov.prepare(catalog)
    held = {
        name: {day: f"{name}-{day}" for day in SESSIONS}
        for name in ("daily_bars", "trading_status", "adj_factors")
    }
    monkeypatch.setattr(
        "cnequity.storage.published.day_digests", lambda config, name, *a: dict(held[name])
    )
    monkeypatch.setattr(
        "cnequity.query.calendar.list_trading_dates",
        lambda config, start, end, **_: [d for d in SESSIONS if start <= d <= end],
    )
    return cfg, held


def _record(cfg, dataset, days):
    found = derived_inputs.finding(dataset, derived_inputs.input_digests(cfg, dataset, days))
    assert planned_coverage.record_run_answers(cfg, "r1", [found]) == len(days)


def test_a_day_is_derived_again_when_its_rows_or_the_prior_sessions_change(lake):
    cfg, held = lake
    window = (SESSIONS[0], SESSIONS[-1])
    # Never derived with a record: every day with input rows.
    assert derived_inputs.revised_days(cfg, "market_breadth", *window) == SESSIONS
    _record(cfg, "market_breadth", SESSIONS)
    assert derived_inputs.revised_days(cfg, "market_breadth", *window) == []

    # 12-14's bars were re-read: that day, and the next one, whose returns start from it.
    held["daily_bars"][date(2026, 12, 14)] = "revised"
    assert derived_inputs.revised_days(cfg, "market_breadth", *window) == [
        date(2026, 12, 14),
        date(2026, 12, 15),
    ]
    # Status is read on the day only.
    _record(cfg, "market_breadth", [date(2026, 12, 14), date(2026, 12, 15)])
    held["trading_status"][date(2026, 12, 15)] = "revised"
    assert derived_inputs.revised_days(cfg, "market_breadth", *window) == [date(2026, 12, 15)]


def test_a_daily_run_derives_the_revised_days_and_records_what_it_read(lake, monkeypatch):
    from cnequity.steps.common import fetch_incremental_daily

    cfg, held = lake
    _record(cfg, "market_breadth", SESSIONS)
    held["daily_bars"][date(2026, 12, 11)] = "revised"
    monkeypatch.setattr(planned_coverage, "owed_days", lambda config, dataset, start, end: [])
    monkeypatch.setattr(
        "cnequity.quality.verify.covered_through", lambda config, name: SESSIONS[-1]
    )
    asked: list[date] = []

    def derive(day):
        asked.append(day)
        return pl.DataFrame({"trade_date": [day], "metric_id": ["advance_count"], "value": [1.0]})

    _, findings = fetch_incremental_daily(
        cfg, "market_breadth", SESSIONS[-1], derive, allow_empty=True
    )

    # The run day, and the days whose inputs changed.
    assert asked == [date(2026, 12, 11), date(2026, 12, 14), date(2026, 12, 16)]
    (record,) = [item for item in findings if item["check"] == derived_inputs.CHECK]
    assert sorted(record["inputs"]) == [day.isoformat() for day in asked]
    planned_coverage.record_run_answers(cfg, "r2", findings)
    assert derived_inputs.revised_days(cfg, "market_breadth", SESSIONS[0], SESSIONS[-1]) == []
