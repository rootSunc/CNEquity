"""``open_lake().load`` and ``load`` answer the same question with the same rows."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.query import load, open_lake
from cnequity.storage.lake_write import publish_frames

SEEN = datetime(2024, 6, 1, tzinfo=timezone.utc)
LATER = datetime(2024, 7, 1, tzinfo=timezone.utc)


def _stamped(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(
        [{"source": "test", "data_version": "v1", "fetched_at": SEEN} | row for row in rows],
        infer_schema_length=None,
    )


def _item(symbol, announced, value, source, **more) -> dict:
    return {
        "symbol": symbol,
        "report_period": "2023Q4",
        "statement_type": "income",
        "item_code": "total_profit",
        "item_value": value,
        "announce_date": announced,
        "source": source,
        "observed_at": SEEN,
        "available_at": None,
    } | more


@pytest.fixture
def cfg(tmp_path) -> Config:
    config = Config(data_root=tmp_path / "data")
    bar = {"open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 100, "amount": 1000.0}
    day, before = date(2021, 6, 30), date(2019, 6, 28)
    publish_frames(
        config,
        {
            "instruments": _stamped(
                [
                    {
                        "symbol": symbol,
                        "code": symbol[:6],
                        "name": symbol,
                        "exchange": symbol[-2:],
                        "asset_type": "stock",
                        "list_date": listed,
                        "delist_date": left,
                        "status": "delisted" if left else "listed",
                    }
                    for symbol, listed, left in (
                        ("600519.SH", date(2001, 8, 27), None),
                        ("300114.SZ", date(2010, 8, 27), date(2025, 2, 14)),
                        ("302132.SZ", date(2010, 8, 27), None),
                        ("920174.BJ", date(2016, 1, 4), None),
                    )
                ]
            ),
            "daily_bars": _stamped(
                [
                    {"symbol": symbol, "trade_date": on} | bar
                    for symbol, on in (
                        ("600519.SH", before),
                        ("600519.SH", day),
                        ("300114.SZ", day),
                        ("302132.SZ", day),
                        ("920174.BJ", before),
                        ("920174.BJ", day),
                    )
                ]
            ),
            "trading_status": _stamped(
                [
                    {
                        "symbol": symbol,
                        "trade_date": day,
                        "is_trading": True,
                        "status": "normal",
                        "risk_warning": False,
                    }
                    for symbol in ("600519.SH", "300114.SZ", "302132.SZ")
                ]
            ),
            "financial_statement_items": _stamped(
                [
                    # One announced version, two sources: the filing wins, though fetched earlier.
                    _item("600519.SH", date(2024, 4, 3), 100.0, "cninfo_original", evidence=3),
                    _item(
                        "600519.SH",
                        date(2024, 4, 3),
                        101.0,
                        "eastmoney_backfill",
                        evidence=1,
                        fetched_at=LATER,
                    ),
                    # A restatement, usable only after the day it was announced for.
                    _item(
                        "600519.SH",
                        date(2024, 4, 20),
                        90.0,
                        "cninfo_original",
                        evidence=3,
                        available_at=datetime(2024, 5, 6, tzinfo=timezone.utc),
                    ),
                ]
            ).with_columns(
                pl.col("evidence").cast(pl.Int8),
                pl.col("available_at").cast(pl.Datetime("us", "UTC")),
            ),
            "index_constituents": _stamped(
                [
                    {
                        "index_symbol": "000001.SH",
                        "symbol": symbol,
                        "as_of_date": day,
                        "weight": 1.0,
                        "source": source,
                    }
                    for symbol, source in (("600519.SH", "exchange"), ("300114.SZ", "eastmoney"))
                ]
            ),
        },
        run_id="seed",
        message="seed",
    )
    return config


def _same(left: pl.DataFrame, right: pl.DataFrame) -> pl.DataFrame:
    columns = [name for name in right.columns if name in left.columns]
    left, right = (f.select(columns).sort(columns, nulls_last=True) for f in (left, right))
    assert left.equals(right)
    return right


@pytest.mark.parametrize(
    ("as_of", "value"), [("2024-04-10", 100.0), ("2024-04-30", 100.0), ("2024-05-31", 90.0)]
)
def test_financials_take_the_same_source_and_version(cfg, as_of, value):
    name = "financial_statement_items"
    got = _same(load(name, config=cfg, as_of=as_of), open_lake(cfg).load(name, as_of=as_of))
    assert got["item_value"].to_list() == [value]


def test_every_version_is_settled_between_sources(cfg):
    name = "financial_statement_items"
    lake = open_lake(cfg)
    got = _same(
        load(name, config=cfg, as_of="2024-06-30", all_vintages=True),
        lake.load(name, as_of="2024-06-30", versions=True),
    )
    assert sorted(got["item_value"].to_list()) == [90.0, 100.0]
    # Asking for the losing source must not bring its copy back.
    lost = lake.load(name, as_of="2024-06-30", where=pl.col("source") == "eastmoney_backfill")
    assert lost.is_empty()


def test_point_in_time_data_needs_a_day(cfg):
    lake = open_lake(cfg)
    for read in (lake.load, lake.scan):
        with pytest.raises(ValueError, match="requires as_of="):
            read("financial_statement_items")
    assert lake.load("financial_statement_items", versions=True).height == 2


@pytest.mark.parametrize("include_otc", [False, True])
def test_beijing_quotes_before_the_exchange_are_left_out(cfg, include_otc):
    got = _same(
        load("daily_bars", config=cfg, include_otc=include_otc),
        open_lake(cfg).load("daily_bars", include_otc=include_otc),
    )
    assert got.filter(symbol="920174.BJ").height == (2 if include_otc else 1)


def test_symbols_are_spelled_as_load_spells_them(cfg):
    lake = open_lake(cfg)
    for symbols in ("600519", ["sh600519", "300114.SZ"], None, []):
        _same(
            load("daily_bars", config=cfg, symbols=symbols),
            lake.load("daily_bars", symbols=symbols),
        )
    with pytest.raises(ValueError):
        lake.load("daily_bars", symbols=["ZZZZ"])
    with pytest.raises(ValueError, match="no symbol column"):
        lake.load("trading_calendar", symbols=["600519"])


def test_an_official_index_book_replaces_a_vendor_one(cfg):
    got = _same(load("index_constituents", config=cfg), open_lake(cfg).load("index_constituents"))
    assert got["symbol"].to_list() == ["600519.SH"]


def test_the_mask_counts_a_renumbered_company_once(cfg):
    day = date(2021, 6, 30)
    mask = open_lake(cfg).eligibility_mask(day, day)
    universe = load("daily_bars", config=cfg, start=day, end=day, universe="all_a_sh_sz")
    eligible = mask.filter("eligible")["symbol"].to_list()
    assert eligible == sorted(universe["symbol"].to_list()) == ["302132.SZ", "600519.SH"]
    assert mask.filter(symbol="300114.SZ")["in_universe"].to_list() == [False]
