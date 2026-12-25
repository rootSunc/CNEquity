"""The command `cne check` prints beside a debt has to fill that debt."""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

import cnequity.steps  # noqa: F401 — register steps
from cnequity.cli.run_cmds import stale_catchup_plan
from cnequity.config import Config
from cnequity.domain.datasets import DATASETS, DERIVE_COMMAND_DATASETS
from cnequity.orchestrator import upkeep
from cnequity.orchestrator.backfill_request import BackfillRequest, validate
from cnequity.orchestrator.scope import producer
from cnequity.quality import planned_coverage
from cnequity.quality.planned_coverage import coverage_of
from cnequity.services.debts import debts, fill_command

DAY = date(2026, 12, 25)
LABELS = {"session": "2026-12-08", "day": "2026-12-08", "week": "2026-W50", "quarter": "2026Q4"}
FIRST = {"week": "2026-12-07"}


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_every_dataset_is_offered_a_command_that_takes_it(name):
    coverage = coverage_of(DATASETS[name], DAY)
    label = LABELS[coverage.grain]
    command = fill_command(name, coverage, label)
    if producer(name) is None or name == "flash_news_wire":
        assert command is None
    elif name in DERIVE_COMMAND_DATASETS:
        assert command == f"cne derive {name}"
    elif coverage.by == "write" or coverage.grain == "quarter":
        assert command == f"cne sync --datasets {name}"
    elif coverage.entity is not None:
        assert command == f"cne sync --datasets {name} --outstanding"
    else:
        first = FIRST.get(coverage.grain, label)
        assert command == f"cne sync --datasets {name} --start {first}"
        validate(BackfillRequest(name, start=date.fromisoformat(first)))


def _instruments(cfg: Config) -> None:
    row = {
        "symbol": "600000.SH",
        "asset_type": "stock",
        "list_date": date(1999, 11, 10),
        "delist_date": None,
        "name": "x",
        "source": "bse",
    }
    publish_rows(cfg, "instruments", pl.DataFrame([row], schema_overrides={"delist_date": pl.Date}))


def _refreshed_on(monkeypatch, day: date) -> None:
    moment = datetime(day.year, day.month, day.day, 10, tzinfo=UTC)
    monkeypatch.setattr(planned_coverage, "last_written", lambda catalog: {"instruments": moment})
    planned_coverage._PLANNED.clear()


def _planned(cfg: Config, anchor: date, **scope) -> list[str]:
    return [item["dataset"] for item in stale_catchup_plan(cfg, anchor, **scope)["daily"]]


def test_a_named_refresh_is_caught_up_when_the_ledger_owes_it(tmp_path, monkeypatch):
    """It keeps no watermark, so naming it answered "nothing lags" while the check owed it."""
    cfg = Config(data_root=tmp_path / "data")
    _instruments(cfg)
    _refreshed_on(monkeypatch, date(2026, 12, 24))
    assert _planned(cfg, DAY, datasets={"instruments"}) == ["instruments"]
    # A pass that names nothing still goes by freshness alone.
    assert "instruments" not in _planned(cfg, DAY)
    _refreshed_on(monkeypatch, DAY)
    assert _planned(cfg, DAY, datasets={"instruments"}) == []


def test_a_named_quarterly_dataset_is_asked_again_until_disclosed(tmp_path):
    """From 1 January the year-end quarter is owed; the daily step looks for it."""
    cfg = Config(data_root=tmp_path / "data")
    asked = {"institutional_holdings", "index_bars"}
    assert planned_coverage.due_again(cfg, asked, date(2027, 1, 8)) == {"institutional_holdings"}


def test_a_table_only_a_repair_writes_owes_no_session(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    cfg = Config(data_root=tmp_path / "data")
    _instruments(cfg)
    _refreshed_on(monkeypatch, date(2026, 12, 24))
    kept = {"instruments", "delisting_events"}
    monkeypatch.setattr(upkeep, "kept_current", lambda config, name, **_: name in kept)
    monkeypatch.setattr(
        "cnequity.query.parquet_scan.has_dataset", lambda config, name: name in kept
    )
    monkeypatch.setattr("cnequity.orchestrator.run_window.current_anchor", lambda _cfg: DAY)
    owed = {d.dataset: d.command for d in debts(cfg) if d.kind == "fillable"}
    assert owed == {"instruments": "cne sync --datasets instruments"}
