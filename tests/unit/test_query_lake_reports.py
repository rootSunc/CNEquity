"""The public read-only reports: coverage, the run record, evidence and status rules."""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.orchestrator.manifest import Manifest
from cnequity.query import dataset_coverage, reader
from cnequity.query.runs import open_run_log


def _bars(*days: date) -> pl.DataFrame:
    n = len(days)
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"] * n,
            "trade_date": list(days),
            **{name: [10.0] * n for name in ("open", "high", "low", "close")},
            "volume": [100.0] * n,
            "amount": [1000.0] * n,
            "source": ["test"] * n,
            "data_version": ["v1"] * n,
            "fetched_at": ["2024-06-18T10:00:00+00:00"] * n,
        }
    )


def _files(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_coverage_is_the_first_and_last_date_without_a_scan(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), date(2024, 7, 2)))

    def no_scan(*_args, **_kwargs):
        raise AssertionError("coverage read the rows")

    monkeypatch.setattr(reader, "scan", no_scan)

    assert dataset_coverage("daily_bars", config=cfg) == (date(2024, 6, 18), date(2024, 7, 2))


def test_coverage_falls_back_to_the_rows_when_statistics_are_missing(tmp_path, monkeypatch):
    from cnequity.query import catalog_read

    cfg = Config(data_root=tmp_path / "lake")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), date(2024, 7, 2)))
    monkeypatch.setattr(catalog_read, "column_bounds", lambda *_args: None)

    assert dataset_coverage("daily_bars", config=cfg) == (date(2024, 6, 18), date(2024, 7, 2))


def test_coverage_of_nothing_is_none_and_an_unknown_name_is_an_error(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")

    assert dataset_coverage("daily_bars", config=cfg) is None
    with pytest.raises(reader.ReaderError, match="unknown dataset"):
        dataset_coverage("no_such_table", config=cfg)


def test_the_run_record_is_read_without_changing_the_lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    manifest = Manifest(cfg.manifest_path)
    first = manifest.start_run("daily:core")
    manifest.finish_run(first, "success")
    second = manifest.start_run("daily:capital")
    manifest.finish_run(second, "failed", error_message="source down")
    with sqlite3.connect(cfg.manifest_path) as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("PRAGMA journal_mode=DELETE")
    conn.close()
    before = _files(tmp_path)

    log = open_run_log(config=cfg)

    assert {run["run_id"] for run in log.runs()} == {first, second}
    assert [run["status"] for run in log.runs("daily:capital")] == ["failed"]
    assert log.dataset_results(first) == []
    assert log.verdict(second)["run_state"] == "failed"
    assert log.incomplete_init() is None
    assert _files(tmp_path) == before


def test_a_lake_no_job_has_run_in_has_no_run_record_and_gets_none(tmp_path):
    with pytest.raises(FileNotFoundError):
        open_run_log(data_root=tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_the_run_record_cannot_be_written_through_the_log(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    Manifest(cfg.manifest_path)

    log = open_run_log(config=cfg)

    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        log._manifest.start_run("daily:core")


def test_status_rules_and_evidence_are_the_ones_the_lake_uses():
    from cnequity.domain import trading_status as rules
    from cnequity.quality import historical_validity, st_coverage
    from cnequity.query import evidence, trading_status

    assert trading_status.is_risk_warning is rules.is_risk_warning
    assert evidence.st_evidence_coverage_report is st_coverage.st_evidence_coverage_report
    assert evidence.historical_universe_validity is historical_validity.historical_universe_validity
