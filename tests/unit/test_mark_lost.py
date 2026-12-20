"""Cells a person records as no longer to be had: settled, explained, reversible."""

from __future__ import annotations

from datetime import date

import pytest
from click.testing import CliRunner

from cnequity.config import Config
from cnequity.quality.audit import LOST_CHECK, lost_cell_findings
from cnequity.quality.planned_coverage import lost_ranges, settled_days
from cnequity.storage.repairs.mark_lost import mark_lost

FIRST, LAST = date(2026, 11, 5), date(2026, 11, 9)
WHY = "the news source returns 403 from 11-05 and no other source serves these days"


@pytest.fixture
def cfg(tmp_path) -> Config:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import coverage as cov
    from equitylake_core.catalog import Catalog

    config = Config(data_root=tmp_path / "data")
    with Catalog(lake_root(config), create=True) as catalog:
        cov.prepare(catalog)
    return config


def test_a_preview_writes_nothing(cfg):
    report = mark_lost(cfg, "news_headlines", FIRST, LAST, reason=WHY)
    assert (report["applied"], report["cells"], report["states_in_window"]) == (
        False,
        5,
        {"gap": 5},
    )
    assert lost_ranges(cfg) == {}
    assert not (cfg.meta_root / "repairs").exists()


def test_marked_cells_are_settled_reported_and_kept_with_their_reason(cfg):
    report = mark_lost(cfg, "news_headlines", FIRST, LAST, reason=WHY, apply=True)
    assert report["applied"] and report["cells"] == 5
    assert (cfg.meta_root / "repairs" / f"{report['run_id']}.json").is_file()
    # The planner no longer owes them; the days around them it still does.
    window = settled_days(cfg, "news_headlines", date(2026, 11, 4), date(2026, 11, 10))
    assert window == {date(2026, 11, d) for d in range(5, 10)}
    assert lost_ranges(cfg) == {
        "news_headlines": [
            {"first": "2026-11-05", "last": "2026-11-09", "cells": 5, "entities": 0, "reason": WHY}
        ]
    }
    (finding,) = lost_cell_findings(cfg)
    assert finding["check"] == LOST_CHECK and finding["severity"] == "info"
    assert "5 cell(s) in 2026-11-05..2026-11-09" in finding["message"] and WHY in finding["message"]
    # Marking again finds nothing still owed.
    assert mark_lost(cfg, "news_headlines", FIRST, LAST, reason=WHY)["cells"] == 0


def test_a_withdrawn_mark_is_owed_again(cfg):
    mark_lost(cfg, "news_headlines", FIRST, LAST, reason=WHY, apply=True)
    day = date(2026, 11, 7)
    report = mark_lost(cfg, "news_headlines", day, day, reason=None, withdraw=True, apply=True)
    assert report["cells"] == 1
    assert day not in settled_days(cfg, "news_headlines", FIRST, LAST)
    assert lost_ranges(cfg)["news_headlines"][0]["cells"] == 4


def test_the_dataset_list_names_the_loss(cfg):
    from cnequity.query.reader import list_datasets

    mark_lost(cfg, "news_headlines", FIRST, LAST, reason=WHY, apply=True)
    found = dict(list_datasets(config=cfg).select("dataset", "known_lost").iter_rows())
    assert found["news_headlines"] == f"2026-11-05..2026-11-09 (5 cells): {WHY}"
    assert found["daily_bars"] is None


@pytest.mark.parametrize("reason", [None, "  "])
def test_a_mark_without_a_reason_is_refused(cfg, reason):
    with pytest.raises(ValueError, match="--reason"):
        mark_lost(cfg, "news_headlines", FIRST, LAST, reason=reason, apply=True)


def test_the_command_refuses_a_mark_without_a_reason(cfg, tmp_path):
    from cnequity.cli.main import cli

    path = tmp_path / "cnequity.toml"
    path.write_text(f'[data]\nroot = "{cfg.data_root.as_posix()}"\n', encoding="utf-8")
    args = ["repair", "mark-lost", "news_headlines", "--start", "2026-11-05", "--config", str(path)]
    refused = CliRunner().invoke(cli, args)
    assert refused.exit_code != 0 and "--reason" in refused.output
    shown = CliRunner().invoke(cli, [*args, "--end", "2026-11-09", "--reason", WHY])
    assert shown.exit_code == 0, shown.output
    assert '"cells": 5' in shown.output


def test_a_futures_session_owed_by_its_receipt_is_marked_and_withdrawn(cfg):
    """Futures are owed per exchange by receipts; the planner's day is covered
    once other exchanges filled it, so the receipt is what is marked."""
    from cnequity.storage.derivative_evidence import (
        owed_sessions,
        read_json,
        receipt_path,
        record_session,
    )

    day = date(2019, 4, 22)
    record_session(cfg, "futures_bars", day, "DCE", None, error="not published: Sina has none")
    assert owed_sessions(cfg, "futures_bars", day) == [day]
    preview = mark_lost(cfg, "futures_bars", day, day, reason=WHY)
    assert preview["sessions"] == [{"date": "2019-04-22", "exchange": "DCE"}]
    assert owed_sessions(cfg, "futures_bars", day) == [day]

    done = mark_lost(cfg, "futures_bars", day, day, reason=WHY, apply=True)
    receipt = read_json(receipt_path(cfg, "futures_bars", day, "DCE"))
    assert (receipt["state"], receipt["note"]) == ("lost", WHY)
    assert receipt["lost_by"] == f"repair:{done['run_id']}"
    assert owed_sessions(cfg, "futures_bars", day) == []

    mark_lost(cfg, "futures_bars", day, day, reason=None, withdraw=True, apply=True)
    assert owed_sessions(cfg, "futures_bars", day) == [day]
