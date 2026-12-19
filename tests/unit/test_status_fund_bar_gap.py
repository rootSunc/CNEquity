"""Fund rows the bar-gap derive stamped as halts, and their removal."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.catalog_seed import commit_tree

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query import load
from cnequity.storage.repairs.status_fund_bar_gap import repair_status_fund_bar_gap
from cnequity.storage.revisions import RevisionStore

D1, D2 = date(2026, 9, 23), date(2026, 9, 24)
FETCHED = datetime(2026, 9, 23, 8, tzinfo=timezone.utc)


def _status(symbol, day, source, status="normal"):
    return {
        "symbol": symbol,
        "trade_date": day,
        "is_trading": status == "normal",
        "status": status,
        "risk_warning": None,
        "source": source,
        "data_version": "v1",
        "fetched_at": FETCHED,
    }


def _commit(cfg: Config, dataset: str) -> None:
    commit_tree(
        RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root),
        dataset,
        run_id="seed",
        changed_files=sorted((cfg.curated_root / dataset).rglob("*.parquet")),
        schema_version=1,
        contract_fingerprint="contract",
    )


@pytest.fixture
def lake(tmp_path, settle) -> Config:
    cfg = Config(data_root=tmp_path / "data")
    instruments = cfg.curated_root / "instruments"
    instruments.mkdir(parents=True)
    pl.DataFrame(
        {"symbol": ["501006.SH", "000001.SZ"], "asset_type": ["etf", "stock"]}
    ).write_parquet(instruments / "part-0.parquet")
    _commit(cfg, "instruments")
    rows = [
        _status("501006.SH", D1, "derived_bar_gap", "suspended"),
        _status("501006.SH", D2, "exchange"),
        _status("000001.SZ", D1, "derived_bar_gap", "suspended"),
        _status("000001.SZ", D2, "exchange"),
    ]
    part = cfg.curated_root / "trading_status" / "trade_date=2026-09"
    part.mkdir(parents=True)
    pl.DataFrame(rows, schema=DATASET_SCHEMAS["trading_status"]).write_parquet(
        part / "part-0.parquet"
    )
    _commit(cfg, "trading_status")
    return settle(cfg)


def test_plan_names_only_fund_bar_gap_rows(lake):
    plan = repair_status_fund_bar_gap(lake)

    assert plan["applied"] is False
    assert (plan["rows"], plan["symbols"], plan["by_year"]) == (1, 1, {"2026": 1})
    assert load("trading_status", config=lake).height == 4


def test_apply_keeps_stock_halts_and_first_hand_fund_rows(lake):
    assert repair_status_fund_bar_gap(lake, apply=True)["applied"] is True

    rows = (
        load("trading_status", config=lake)
        .sort("symbol", "trade_date")
        .select("symbol", "trade_date", "source")
        .rows()
    )
    assert rows == [
        ("000001.SZ", D1, "derived_bar_gap"),
        ("000001.SZ", D2, "exchange"),
        ("501006.SH", D2, "exchange"),
    ]
    assert repair_status_fund_bar_gap(lake)["rows"] == 0


def test_apply_archives_the_rows_it_removes(lake):
    assert repair_status_fund_bar_gap(lake, apply=True)["applied"] is True

    latest = RevisionStore(lake.meta_root, lake.curated_root, lake.derived_root).latest(
        "trading_status"
    )
    assert latest.metadata["removed_rows"] == 1
    archived = pl.read_parquet(latest.metadata["removed_rows_archive"])
    assert archived.select("symbol", "trade_date", "source", "status").rows() == [
        ("501006.SH", D1, "derived_bar_gap", "suspended")
    ]
    assert set(archived.columns) == set(DATASET_SCHEMAS["trading_status"])
