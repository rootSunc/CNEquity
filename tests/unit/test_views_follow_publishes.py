"""The view database for other tools is rebuilt once per run, after everything the run published."""

from __future__ import annotations

import json
from datetime import date

import duckdb
import polars as pl
import pytest

import cnequity.query.views as views
from cnequity.config import Config
from cnequity.config.loader import WaveConfig
from cnequity.orchestrator.engine import JobEngine
from cnequity.orchestrator.registry import STEP_REGISTRY, StepEntry
from cnequity.storage.lake_record import start_on_catalog
from cnequity.storage.lake_write import DatasetPublish, LakeWrite, take_published

DAY = date(2026, 7, 24)


def _publish(config, run_id: str, symbol: str) -> None:
    rows = pl.DataFrame(
        {"symbol": [symbol], "trade_date": [DAY], "frequency": ["1d"], "close": [10.0]}
    )
    with LakeWrite(config, run_id) as write:
        checkout = write.checkout("index_bars")
        rows.write_parquet(checkout.partition("trade_date=2026") / f"{run_id}.parquet")
        write.publish({"index_bars": DatasetPublish(schema_version=1, contract_fingerprint="t")})


def _symbols(config) -> set[str]:
    with duckdb.connect(
        str(config.data_root / "duckdb" / "cnequity.duckdb"), read_only=True
    ) as con:
        return {row[0] for row in con.execute("SELECT symbol FROM index_bars").fetchall()}


@pytest.fixture
def cfg(tmp_path):
    config = Config(data_root=tmp_path / "data")
    start_on_catalog(config)
    take_published()  # what an earlier test left
    yield config
    take_published()


@pytest.fixture
def rebuilds(monkeypatch):
    calls = []
    real = views.ensure_duckdb_views
    monkeypatch.setattr(
        views, "ensure_duckdb_views", lambda config, **kw: calls.append(config) or real(config)
    )
    return calls


def test_several_publishes_cost_one_rebuild_that_shows_them_all(cfg, rebuilds):
    with views.views_follow_publishes():
        _publish(cfg, "run-1", "000001.SH")
        _publish(cfg, "run-2", "000300.SH")
        assert rebuilds == []
    assert len(rebuilds) == 1
    assert _symbols(cfg) == {"000001.SH", "000300.SH"}


def test_nothing_published_means_no_rebuild(cfg, rebuilds):
    with views.views_follow_publishes():
        pass
    assert rebuilds == []


def test_a_failure_after_a_publish_still_shows_what_was_published(cfg):
    with pytest.raises(RuntimeError, match="later step"), views.views_follow_publishes():
        _publish(cfg, "run-1", "000001.SH")
        raise RuntimeError("later step")
    assert _symbols(cfg) == {"000001.SH"}


def test_a_rebuild_that_fails_does_not_fail_the_run(cfg, monkeypatch, caplog):
    def refused(config):
        raise OSError("disk says no")

    monkeypatch.setattr(views, "ensure_duckdb_views", refused)
    with views.views_follow_publishes():
        _publish(cfg, "run-1", "000001.SH")
    assert "disk says no" in caplog.text


def test_a_run_shows_what_it_published_after_compact(cfg, rebuilds, monkeypatch):
    """A step after compact used to stay out of the views until some later run compacted."""

    def step(symbol):
        def run(config, trade_date, run_id, context):
            _publish(config, f"{run_id}-{symbol[:6]}", symbol)
            return {"rows_read": 1, "rows_written": 1}

        return run

    for name, symbol in {"first_publish": "000001.SH", "second_publish": "000300.SH"}.items():
        monkeypatch.setitem(STEP_REGISTRY, name, StepEntry(fn=step(symbol)))
    result = JobEngine(cfg).run_job(
        "events:test",
        trade_date=DAY,
        waves=[
            WaveConfig(name=n, parallel=False, steps=[n])
            for n in ("first_publish", "second_publish")
        ],
    )
    assert [row.get("error") for row in result["results"]] == [None, None], json.dumps(
        result, default=str
    )
    assert _symbols(cfg) == {"000001.SH", "000300.SH"}
    assert len(rebuilds) == 1
