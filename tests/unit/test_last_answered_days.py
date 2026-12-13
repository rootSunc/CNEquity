"""Every dataset's last clean answer comes from one read of the coverage ledger."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl

from cnequity.config import Config
from cnequity.quality.planned_coverage import last_answered, last_answered_days
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core import coverage as cov
from equitylake_core.catalog import Catalog


def _at(day: int, hour: int) -> datetime:
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


def test_each_dataset_keeps_its_latest_clean_day(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    attempts = [
        # A day answered cleanly, then asked again and held only in part.
        ("news_headlines", "2026-12-02", "", _at(2, 10), "complete"),
        ("news_headlines", "2026-12-02", "", _at(2, 18), "partial"),
        ("news_headlines", "2026-12-01", "", _at(1, 18), "empty"),
        # A per-symbol cell is not a day the whole source answered.
        ("block_trades", "2026-12-02", "600519.SH", _at(2, 18), "complete"),
        ("block_trades", "2026-11-28", "", _at(2, 18), "complete"),
        # Not a day.
        ("financial_statement_items", "2026Q3", "", _at(2, 18), "complete"),
    ]
    with Catalog(lake_root(cfg), create=True) as catalog:
        cov.record(
            catalog,
            pl.DataFrame(
                attempts,
                schema=["dataset", "period", "entity", "asked_at", "outcome"],
                orient="row",
            ).with_columns(run=pl.lit("r1")),
        )

    days = last_answered_days(cfg)

    assert days == {"news_headlines": date(2026, 12, 1), "block_trades": date(2026, 11, 28)}
    assert last_answered(cfg, "news_headlines") == date(2026, 12, 1)
    assert last_answered(cfg, "financial_statement_items") is None


def test_a_lake_without_a_ledger_answered_nothing(tmp_path):
    assert last_answered_days(Config(data_root=tmp_path / "data")) == {}


def test_a_refresh_that_published_is_an_answer_too(tmp_path, monkeypatch):
    """A whole-dataset refresh is the day its source was asked, published or not.

    Skipping the ones that published left ``instruments``, which changes every
    day, looking stale from the first day it did.
    """
    from cnequity.quality import planned_coverage as pc

    cfg = Config(data_root=tmp_path / "data")
    at = _at(11, 2)
    monkeypatch.setattr(
        pc, "refreshes", lambda path, run_id=None: {"instruments": at, "share_structure": at}
    )
    with Catalog(lake_root(cfg), create=True) as catalog:
        seeds = pc._refresh_seeds(catalog, cfg, "r1", published={"instruments"})

    assert {(s.dataset, s.outcome, s.periods) for s in seeds} == {
        ("instruments", "complete", ("2026-12-11",)),
        ("share_structure", "empty", ("2026-12-11",)),
    }
