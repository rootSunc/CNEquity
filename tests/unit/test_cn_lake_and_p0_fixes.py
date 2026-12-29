"""Tests for CNLake unified core read API, eligibility_mask, and P0 query/PIT/adjustment fixes."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.domain.pit import classify_pit_rows
from cnequity.domain.valuation import TOTAL_MV_SHARE_STRUCTURE, reconstruct_total_mv
from cnequity.query import CNLake, load, load_profile, open_lake
from cnequity.query.reader import ReaderError
from cnequity.storage.lake_write import publish_frames


def _setup_lake(tmp_path) -> Config:
    cfg = Config(data_root=tmp_path / "data")
    publish_frames(
        cfg,
        {
            "instruments": pl.DataFrame(
                {
                    "symbol": ["000001.SZ", "000002.SZ"],
                    "code": ["000001", "000002"],
                    "name": ["PingAn", "Vanke"],
                    "exchange": ["SZ", "SZ"],
                    "asset_type": ["stock", "stock"],
                    "list_date": [date(1991, 4, 3), date(1991, 1, 29)],
                    "delist_date": [None, None],
                    "status": ["listed", "listed"],
                    "source": ["test", "test"],
                    "data_version": ["v1", "v1"],
                    "fetched_at": [datetime(2024, 1, 2, tzinfo=timezone.utc)] * 2,
                },
                schema_overrides={"delist_date": pl.Date},
            ),
            "daily_bars": pl.DataFrame(
                {
                    "symbol": ["000001.SZ", "000001.SZ", "000002.SZ", "000002.SZ"],
                    "trade_date": [
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                    ],
                    "open": [10.0, 5.0, 20.0, 20.0],
                    "high": [10.5, 5.2, 20.5, 20.5],
                    "low": [9.8, 4.9, 19.5, 19.5],
                    "close": [10.0, 5.0, 20.0, 20.0],
                    "pre_close": [10.0, 5.0, 20.0, 20.0],
                    "volume": [1000.0, 2000.0, 500.0, 500.0],
                    "amount": [10000.0, 10000.0, 10000.0, 10000.0],
                    "source": ["test"] * 4,
                    "data_version": ["v1"] * 4,
                    "fetched_at": [datetime(2024, 1, 3, tzinfo=timezone.utc)] * 4,
                }
            ),
            "trading_status": pl.DataFrame(
                {
                    "symbol": ["000001.SZ", "000001.SZ", "000002.SZ", "000002.SZ"],
                    "trade_date": [
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                    ],
                    "is_trading": [True, True, True, True],
                    "risk_warning": [False, True, False, False],
                    "source": ["test"] * 4,
                    "data_version": ["v1"] * 4,
                    "fetched_at": [datetime(2024, 1, 3, tzinfo=timezone.utc)] * 4,
                }
            ),
            "adj_factors": pl.DataFrame(
                {
                    "symbol": ["000001.SZ", "000001.SZ", "000002.SZ", "000002.SZ"],
                    "trade_date": [
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                        date(2024, 1, 2),
                        date(2024, 1, 3),
                    ],
                    "adjust_type": ["hfq"] * 4,
                    "factor": [1.0, 2.2, 1.0, 1.0],
                    "source": ["test"] * 4,
                    "data_version": ["v1"] * 4,
                    "fetched_at": [datetime(2024, 1, 3, tzinfo=timezone.utc)] * 4,
                }
            ),
            "corporate_actions": pl.DataFrame(
                {
                    "symbol": ["000001.SZ"],
                    "ex_date": [date(2024, 1, 3)],
                    "action_type": ["bonus_and_dividend"],
                    "cash_dividend": [0.5],
                    "bonus_ratio": [1.0],
                    "transfer_ratio": [0.0],
                    "split_factor": [None],
                    "allotment_ratio": [None],
                    "allotment_price": [None],
                    "reference_price": [None],
                    "payment_date": [None],
                    "payment_source": [None],
                    "source": ["test"],
                    "data_version": ["v1"],
                    "fetched_at": [datetime(2024, 1, 3, tzinfo=timezone.utc)],
                },
                schema_overrides={
                    "split_factor": pl.Float64,
                    "allotment_ratio": pl.Float64,
                    "allotment_price": pl.Float64,
                    "reference_price": pl.Float64,
                    "payment_date": pl.Date,
                    "payment_source": pl.Utf8,
                },
            ),
        },
        run_id="test-setup",
        message="seed test lake",
    )
    return cfg


def test_open_lake_full_quotes_split_only_and_eligibility_mask(tmp_path):
    cfg = _setup_lake(tmp_path)
    lake = open_lake(cfg)
    assert isinstance(lake, CNLake)

    # Full quotes include the ST session without dropping rows.
    bars = lake.load(
        "daily_bars",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        adjust="split_only",
        columns=["symbol", "trade_date", "close", "volume"],
    )
    assert bars.height == 4
    p1 = bars.filter(pl.col("symbol") == "000001.SZ").sort("trade_date")
    # 10-for-10 bonus => split_factor=2.0 (excludes 0.5 cash dividend), adj_volume = 2000 / 2 = 1000
    assert p1["adj_close"].to_list() == pytest.approx([10.0, 10.0])
    assert p1["adj_volume"].to_list() == pytest.approx([1000.0, 1000.0])

    # Independent eligibility mask marks 000001.SZ ineligible on its ST session.
    mask = lake.eligibility_mask(date(2024, 1, 2), date(2024, 1, 3))
    st_row = mask.filter(
        (pl.col("symbol") == "000001.SZ") & (pl.col("trade_date") == date(2024, 1, 3))
    )
    assert st_row["is_risk_warning"].to_list() == [True]
    assert st_row["eligible"].to_list() == [False]
    ok_row = mask.filter(
        (pl.col("symbol") == "000001.SZ") & (pl.col("trade_date") == date(2024, 1, 2))
    )
    assert ok_row["eligible"].to_list() == [True]


def test_fail_loud_as_of_adjust_and_naive_datetime(tmp_path):
    cfg = _setup_lake(tmp_path)
    with pytest.raises(ReaderError, match="does not support as_of"):
        load("daily_bars", as_of="2024-01-03", config=cfg)
    with pytest.raises(ReaderError, match="adjust="):
        load("instruments", adjust="hfq", config=cfg)
    with pytest.raises(ReaderError, match="time zone offset"):
        load("daily_bars", start=datetime(2024, 1, 2, 12, 0), config=cfg)


def test_pit_mode_published_accepts_original_filing_and_rejects_backfill():
    frame = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "report_period": ["2019Q4", "2019Q4"],
            "statement_type": ["income", "income"],
            "item_code": ["revenue", "net_profit"],
            "item_value": [100.0, 40.0],
            "announce_date": [date(2020, 4, 20), date(2020, 4, 20)],
            "source": ["cninfo_original", "eastmoney_backfill"],
            "evidence": pl.Series([3, 1], dtype=pl.Int8),
            "observed_at": [datetime(2026, 5, 1, tzinfo=timezone.utc)] * 2,
            "fetched_at": [datetime(2026, 5, 1, tzinfo=timezone.utc)] * 2,
            "available_at": [None, None],
            "source_published_at": [None, None],
        },
        schema_overrides={
            "available_at": pl.Datetime("us", "UTC"),
            "source_published_at": pl.Datetime("us", "UTC"),
        },
    )
    strict = classify_pit_rows(
        frame, "financial_statement_items", as_of=date(2020, 5, 1), pit_mode="strict"
    )
    assert strict.is_empty()
    published = classify_pit_rows(
        frame, "financial_statement_items", as_of=date(2020, 5, 1), pit_mode="published"
    )
    assert published["item_code"].to_list() == ["revenue"]
    assert published["pit_quality"].to_list() == ["published"]


def test_reconstruct_total_mv_respects_share_announce_date():
    val = pl.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "trade_date": [date(2024, 3, 1), date(2024, 3, 20)],
            "close": [10.0, 10.0],
            "total_mv": [None, None],
            "total_mv_basis": [None, None],
            "shares_as_of": [None, None],
            "source": ["baostock", "baostock"],
        },
        schema_overrides={
            "total_mv": pl.Float64,
            "total_mv_basis": pl.Utf8,
            "shares_as_of": pl.Date,
        },
    )
    shares = pl.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "change_date": [date(2024, 1, 1), date(2024, 2, 15)],
            "announce_date": [date(2024, 1, 2), date(2024, 3, 15)],
            "total_shares": [100.0, 200.0],
        }
    )
    out = reconstruct_total_mv(val, shares).sort("trade_date")
    # On 2024-03-01, the 2024-02-15 share change is not yet announced (ann=2024-03-15)!
    assert out["total_mv"].to_list() == pytest.approx([1000.0, 2000.0])
    assert out["total_mv_basis"].to_list() == [TOTAL_MV_SHARE_STRUCTURE, TOTAL_MV_SHARE_STRUCTURE]


def test_load_profile_disambiguates_duplicate_fsi_item_codes(tmp_path):
    cfg = _setup_lake(tmp_path)
    publish_frames(
        cfg,
        {
            "financial_statement_items": pl.DataFrame(
                {
                    "symbol": ["000001.SZ", "000001.SZ"],
                    "report_period": ["2023Q4", "2023Q4"],
                    "statement_type": ["income", "cashflow"],
                    "item_code": ["netprofit", "netprofit"],
                    "item_value": [500.0, 999.0],
                    "announce_date": [date(2024, 3, 15), date(2024, 3, 15)],
                    "source": ["eastmoney", "eastmoney"],
                    "data_version": ["v2", "v2"],
                    "fetched_at": [datetime(2024, 3, 15, tzinfo=timezone.utc)] * 2,
                    "observed_at": [datetime(2024, 3, 15, tzinfo=timezone.utc)] * 2,
                }
            )
        },
        run_id="test-fsi",
        message="seed fsi",
    )
    prof = load_profile(
        fields=["fsi:netprofit", "fsi:cashflow:netprofit"],
        symbols=["000001.SZ"],
        as_of_dates=[date(2024, 4, 1)],
        config=cfg,
    )
    vals = dict(zip(prof["field"].to_list(), prof["value_num"].to_list(), strict=True))
    assert vals["fsi:netprofit"] == pytest.approx(500.0)
    assert vals["fsi:cashflow:netprofit"] == pytest.approx(999.0)
