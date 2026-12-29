"""Tests for equitylake-core 0.5.0 features: split_only, stats pruning, fail-loud as_of, bundles."""

from __future__ import annotations

from datetime import date, timezone

import polars as pl
import pytest

from equitylake_core import adjust
from equitylake_core.catalog import Catalog, CatalogError
from equitylake_core.intervals import Identity, Interval
from equitylake_core.lake import Lake
from equitylake_core.market import AdjustmentUnavailable
from equitylake_core.read import load, rows
from equitylake_core.research import SnapshotBundle, capture_bundle, verify_bundle
from equitylake_core.spec import DatasetSpec, Registry
from equitylake_core.sql import (
    AdjustmentSql,
    LiquidUniverse,
    UniverseSql,
    adjustment_macros,
    members_macros,
)


class _SplitAndDivAdjustment:
    def inputs(self, mode: str) -> tuple[str, ...]:
        return ()

    def factors(self, bars: pl.DataFrame, start, end, read) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "symbol": ["AAA", "AAA"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 3)],
                "factor": [1.0, 2.2],
                "split_factor": [1.0, 2.0],
                "share_factor": [1.0, 2.0],
            }
        )

    def reinvested(self, joined: pl.DataFrame, start, end, read) -> pl.DataFrame:
        return joined

    def views(self, dataset: str):
        return ()


class _FactorOnlyAdjustment:
    def inputs(self, mode: str) -> tuple[str, ...]:
        return ()

    def factors(self, bars: pl.DataFrame, start, end, read) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "symbol": ["AAA"],
                "trade_date": [date(2024, 1, 2)],
                "factor": [1.5],
            }
        )

    def reinvested(self, joined: pl.DataFrame, start, end, read) -> pl.DataFrame:
        return joined

    def views(self, dataset: str):
        return ()


def test_split_only_adjustment_uses_split_factor_and_adjusts_volume():
    bars = pl.DataFrame(
        {
            "symbol": ["AAA", "AAA"],
            "trade_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "close": [10.0, 10.0],
            "volume": [1000.0, 2000.0],
        }
    )
    out = adjust.apply(
        bars,
        _SplitAndDivAdjustment(),
        "split_only",
        prices=("close",),
        time="trade_date",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        read=lambda *a, **kw: pl.DataFrame(),
    )
    assert out["adj_close"].to_list() == pytest.approx([10.0, 20.0])
    assert out["adj_volume"].to_list() == pytest.approx([1000.0, 1000.0])
    assert out["adj_is_exact"].to_list() == [True, True]


def test_split_only_fails_loud_without_split_or_share_factor():
    bars = pl.DataFrame(
        {
            "symbol": ["AAA"],
            "trade_date": [date(2024, 1, 2)],
            "close": [10.0],
        }
    )
    with pytest.raises(AdjustmentUnavailable, match="split_only"):
        adjust.apply(
            bars,
            _FactorOnlyAdjustment(),
            "split_only",
            prices=("close",),
            time="trade_date",
            start=date(2024, 1, 2),
            end=date(2024, 1, 2),
            read=lambda *a, **kw: pl.DataFrame(),
        )


def test_column_stats_pruning_on_unpartitioned_and_as_of(tmp_path):
    spec = DatasetSpec(
        name="facts",
        columns={
            "symbol": "VARCHAR",
            "trade_date": "DATE",
            "known_date": "DATE",
            "val": "DOUBLE",
        },
        key=("symbol", "trade_date", "known_date"),
        time="trade_date",
        partition="none",
        available="known_date",
        fact=("symbol", "trade_date"),
    )
    reg = Registry([spec], zone=timezone.utc)
    lake = Lake.init(tmp_path, reg)
    with lake.write() as w:
        w.put(
            "facts",
            pl.DataFrame(
                {
                    "symbol": ["AAA"],
                    "trade_date": [date(2020, 1, 2)],
                    "known_date": [date(2020, 1, 2)],
                    "val": [1.0],
                }
            ),
        )
        w.commit()
    with lake.write() as w:
        w.put(
            "facts",
            pl.DataFrame(
                {
                    "symbol": ["AAA"],
                    "trade_date": [date(2024, 6, 3)],
                    "known_date": [date(2024, 6, 3)],
                    "val": [2.0],
                }
            ),
        )
        w.commit()
    with Catalog(tmp_path, read_only=True) as cat:
        ranged = load(cat, spec, start=date(2020, 1, 1), end=date(2020, 12, 31), registry=reg)
        assert ranged["val"].to_list() == [1.0]
        pit = rows(cat, spec, as_of=date(2021, 1, 1), registry=reg).collect()
        assert pit["val"].to_list() == [1.0]


def test_lake_scan_fails_loud_as_of_without_symbols_and_allows_security_column(tmp_path):
    bars_spec = DatasetSpec(
        name="daily_bars",
        columns={"symbol": "VARCHAR", "trade_date": "DATE", "close": "DOUBLE"},
        key=("symbol", "trade_date"),
        time="trade_date",
        partition="year",
    )
    attrs_spec = DatasetSpec(
        name="security_attributes",
        columns={
            "symbol": "VARCHAR",
            "security_id": "VARCHAR",
            "start_date": "DATE",
            "end_date": "DATE",
        },
        key=("symbol", "start_date"),
        interval=Interval("start_date", "end_date", ("symbol",)),
    )
    reg = Registry([bars_spec, attrs_spec], zone=timezone.utc)
    ident = Identity(dataset="security_attributes", symbol="symbol", security="security_id")
    lake = Lake.init(tmp_path, reg, identity=ident)
    with lake.write() as w:
        w.put(
            "security_attributes",
            pl.DataFrame(
                {
                    "symbol": ["AAA"],
                    "security_id": ["SEC1"],
                    "start_date": [date(2020, 1, 1)],
                    "end_date": [None],
                },
                schema={
                    "symbol": pl.String,
                    "security_id": pl.String,
                    "start_date": pl.Date,
                    "end_date": pl.Date,
                },
            ),
        )
        w.commit()
    with lake.write() as w:
        w.put(
            "daily_bars",
            pl.DataFrame(
                {
                    "symbol": ["AAA"],
                    "trade_date": [date(2024, 1, 2)],
                    "close": [10.0],
                }
            ),
        )
        w.commit()

    # Without symbols, passing as_of to a dataset without available must fail loud.
    with pytest.raises(ValueError, match="declares no availability"):
        lake.load("daily_bars", identify=True, as_of=date(2024, 1, 2))

    # Passing identity.security inside columns= must work without duplicate columns.
    out = lake.load("daily_bars", identify=True, columns=["trade_date", "symbol", "security_id"])
    assert out.columns == ["trade_date", "symbol", "security_id"]
    assert out["security_id"].to_list() == ["SEC1"]


def test_snapshot_bundle_capture_roundtrip_and_verify(tmp_path):
    spec = DatasetSpec(
        name="daily_bars",
        columns={"symbol": "VARCHAR", "trade_date": "DATE", "close": "DOUBLE"},
        key=("symbol", "trade_date"),
        time="trade_date",
    )
    reg = Registry([spec], zone=timezone.utc)
    cn = Lake.init(tmp_path / "cn", reg)
    us = Lake.init(tmp_path / "us", reg)
    with cn.write() as w:
        w.put(
            "daily_bars",
            pl.DataFrame(
                {"symbol": ["000001.SZ"], "trade_date": [date(2024, 1, 2)], "close": [10.0]}
            ),
        )
        w.commit()
    with us.write() as w:
        w.put(
            "daily_bars",
            pl.DataFrame({"symbol": ["AAPL"], "trade_date": [date(2024, 1, 2)], "close": [190.0]}),
        )
        w.commit()

    bundle = capture_bundle({"cn": cn, "us": us})
    restored = SnapshotBundle.from_dict(bundle.to_dict())
    assert restored == bundle
    verify_bundle(restored, {"cn": cn, "us": us})

    bad = SnapshotBundle.from_dict({"lakes": {"cn": {"root": str(cn.root), "snapshot": 999999}}})
    with pytest.raises(CatalogError, match="snapshot 999999"):
        verify_bundle(bad, {"cn": cn})


def test_sql_split_only_and_typed_liquid_universe():
    macros = adjustment_macros(
        AdjustmentSql(prices=("close",), modes=("split_only", "total_return"))
    )
    assert any("daily_bars_split_only" in stmt for stmt in macros)

    uni = members_macros(
        UniverseSql(pools=(LiquidUniverse("liquid_common", trailing=20, count=500, types=("CS",)),))
    )
    assert any("liquid_common_members" in stmt and "asset_type IN ('CS')" in stmt for stmt in uni)
