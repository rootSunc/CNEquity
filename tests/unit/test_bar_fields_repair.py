"""Bars published without a previous close, or in Beijing an amount, get them back."""

from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.catalog_seed import commit_tree

from cnequity.config import Config
from cnequity.datasets.daily_bars.exchange import PREVIOUS_CLOSE_COLUMNS
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query import load
from cnequity.sources.bse import BseBoardNotKept
from cnequity.storage.repairs import bar_fields, routine
from cnequity.storage.revisions import RevisionStore

BOARD_DAY, TDX_DAY = date(2026, 12, 7), date(2026, 12, 16)
TODAY = date(2026, 12, 24)


def _bar(symbol, day, **changes):
    return {
        "symbol": symbol,
        "trade_date": day,
        "open": 10.0,
        "high": 11.0,
        "low": 9.0,
        "close": 10.5,
        "pre_close": None,
        "volume": 1234,
        "amount": None,
        "source": "sina",
        "data_version": "v2",
        "fetched_at": datetime(2026, 12, 17, tzinfo=timezone.utc),
        **changes,
    }


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    rows = [
        _bar("920001.BJ", BOARD_DAY, source="bse", amount=5000.0),
        _bar("920002.BJ", BOARD_DAY),
        _bar("920001.BJ", TDX_DAY),
        _bar("920002.BJ", TDX_DAY),
        _bar("920003.BJ", TDX_DAY),
        _bar("920004.BJ", TDX_DAY, volume=0),  # halted: nothing traded, nothing missing
        _bar("920005.BJ", TDX_DAY, source="derived"),  # the session rules wrote it
        _bar("600519.SH", TDX_DAY, source="tdx_protocol", amount=1.0),
        _bar("600520.SH", TDX_DAY, source="tdx_protocol"),
        _bar("000001.SZ", TDX_DAY, source="tdx_protocol", amount=1.0),
        _bar("159915.SZ", TDX_DAY, source="tdx_protocol", amount=1.0),
        _bar("300001.SZ", TDX_DAY, source="tdx_protocol_quote", amount=1.0, pre_close=10.1),
        _bar("000002.SZ", TDX_DAY, source="tdx_protocol", volume=0),
    ]
    root = cfg.curated_root / "daily_bars" / "trade_date=2026-12"
    root.mkdir(parents=True)
    pl.DataFrame(rows, schema=DATASET_SCHEMAS["daily_bars"]).write_parquet(root / "part.parquet")
    commit_tree(
        RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root),
        "daily_bars",
        run_id="seed",
        changed_files=sorted((cfg.curated_root / "daily_bars").rglob("*.parquet")),
        schema_version=1,
        contract_fingerprint="contract",
    )
    return cfg


@pytest.fixture
def sources(monkeypatch):
    """The kept board of BOARD_DAY and TDX's K-line; returns what TDX was asked."""
    asked = []

    def board(day, *, config, replay):
        assert replay is True
        if day != BOARD_DAY:
            raise BseBoardNotKept("none")
        return pl.DataFrame(
            [
                _bar("920001.BJ", day, pre_close=9.8, amount=5000.5),
                _bar("920002.BJ", day, pre_close=9.9, amount=6000.0),
            ]
        ).drop("source", "data_version", "fetched_at")

    def tdx(symbols, start, end, **_kwargs):
        asked.append((symbols, start, end))
        return pl.DataFrame(
            [
                _bar("920001.BJ", TDX_DAY, volume=1200, amount=7000.0),
                _bar("920002.BJ", TDX_DAY, volume=1300, amount=8000.0),  # within a lot
                _bar("920003.BJ", TDX_DAY, volume=1200, amount=9000.0, close=10.6),
            ]
        ).drop("pre_close", "source", "data_version", "fetched_at")

    def closes(wanted, *, config):
        assert wanted in ({TDX_DAY: {"SH", "SZ"}}, {TDX_DAY: {"SH"}})
        rows = [
            ("600519.SH", TDX_DAY, 10.0, 11.0, 9.0, 10.5, 9.7),
            ("600520.SH", TDX_DAY, 10.0, 11.0, 9.1, 10.5, 9.7),  # another low
            ("000001.SZ", TDX_DAY, 10.0, 11.0, 9.0, 10.5, 9.8),
            ("159915.SZ", TDX_DAY, None, None, None, 10.5, 9.9),  # the fund report: a close alone
            ("300001.SZ", TDX_DAY, 10.0, 11.0, 9.0, 10.5, 9.6),
            ("000002.SZ", TDX_DAY, 10.0, 11.0, 9.0, 10.5, 9.6),
        ]
        return pl.DataFrame(rows, schema=list(PREVIOUS_CLOSE_COLUMNS), orient="row")

    monkeypatch.setattr("cnequity.datasets.daily_bars.exchange.fetch_previous_closes", closes)
    monkeypatch.setattr("cnequity.datasets.daily_bars.bse.fetch_daily_quotes", board)
    monkeypatch.setattr("cnequity.datasets.daily_bars.tdx.fetch_daily_bars", tdx)
    return asked


def _stored(cfg):
    frame = load("daily_bars", start=BOARD_DAY, end=TDX_DAY, config=cfg)
    return {(row["symbol"], row["trade_date"]): row for row in frame.iter_rows(named=True)}


def test_the_kept_board_fills_both_fields_and_tdx_only_the_amount(lake, sources, settle):
    settle(lake)
    report = bar_fields.repair_bar_fields(lake, TODAY, apply=True)

    assert (report["applied"], report["targets"], report["rows"]) == (True, 9, 7)
    assert report["days"] == ["2026-12-07", "2026-12-16"]
    assert sources == [(["920001.BJ", "920002.BJ", "920003.BJ"], TDX_DAY, TDX_DAY)]
    rows = _stored(lake)

    def fields(symbol, day):
        row = rows[symbol, day]
        return row["amount"], row["pre_close"], row["volume"], row["source"]

    # A stored amount is never replaced.
    assert fields("920001.BJ", BOARD_DAY) == (5000.0, 9.8, 1234, "bse")
    assert fields("920002.BJ", BOARD_DAY) == (6000.0, 9.9, 1234, "bse")
    # TDX counts lots, so the stored volume stays; it states no previous close.
    assert fields("920001.BJ", TDX_DAY) == (7000.0, None, 1234, "tdx_protocol")
    assert fields("920002.BJ", TDX_DAY) == (8000.0, None, 1234, "tdx_protocol")
    # Another close: not the same bar.
    assert fields("920003.BJ", TDX_DAY) == (None, None, 1234, "sina")
    for symbol in ("920004.BJ", "920005.BJ", "600520.SH"):
        assert rows[symbol, TDX_DAY]["amount"] is None
    # SSE and SZSE give the previous close alone; the row stays its vendor's.
    assert fields("600519.SH", TDX_DAY) == (1.0, 9.7, 1234, "tdx_protocol")
    assert fields("000001.SZ", TDX_DAY) == (1.0, 9.8, 1234, "tdx_protocol")
    assert fields("159915.SZ", TDX_DAY) == (1.0, 9.9, 1234, "tdx_protocol")
    # Other prices, a stated previous close, and a session without a trade stay.
    assert rows["600520.SH", TDX_DAY]["pre_close"] is None
    assert rows["300001.SZ", TDX_DAY]["pre_close"] == 10.1
    assert rows["000002.SZ", TDX_DAY]["pre_close"] is None


def test_a_second_run_asks_only_for_what_is_still_empty(lake, sources, settle):
    settle(lake)
    assert bar_fields.repair_bar_fields(lake, TODAY, apply=True)["applied"]
    sources.clear()
    again = bar_fields.repair_bar_fields(lake, TODAY, apply=True)

    assert (again["applied"], again["rows"], again["revision"]) == (False, 0, None)
    assert sources == [(["920003.BJ"], TDX_DAY, TDX_DAY)]


@pytest.mark.parametrize(
    ("stored", "board", "expected"),
    [
        # A block trade the vendor had not added yet: the board's volume and amount.
        ({}, {}, (590_000, 6000.0, 9.9, "bse")),
        # A vendor that states both fields is compared as well.
        ({"amount": 12.0, "pre_close": 9.9}, {}, (590_000, 6000.0, 9.9, "bse")),
        # TDX's rounding, a larger stored volume, another price, no amount: kept.
        (
            {"source": "tdx_protocol", "amount": 12.0, "volume": 589_901},
            {},
            (589_901, 12.0, None, "tdx_protocol"),
        ),
        ({"volume": 590_100}, {}, (590_100, None, None, "sina")),
        ({}, {"low": 8.9}, (1234, None, None, "sina")),
        ({}, {"amount": 0.0}, (1234, None, None, "sina")),
    ],
)
def test_a_short_beijing_volume_takes_the_boards(stored, board, expected):
    rows = pl.DataFrame(
        [_bar("920002.BJ", BOARD_DAY, **stored)], schema=DATASET_SCHEMAS["daily_bars"]
    )
    reading = pl.DataFrame(
        [
            _bar(
                "920002.BJ",
                BOARD_DAY,
                **{"volume": 590_000, "amount": 6000.0, "pre_close": 9.9, **board},
            )
        ]
    )
    empty = pl.DataFrame()
    done = bar_fields._completed(rows, reading, empty, empty)
    row = (done if done.height else rows).row(0, named=True)
    assert (row["volume"], row["amount"], row["pre_close"], row["source"]) == expected
    assert done.height == (expected[3] == "bse")


def test_a_vendor_bar_with_both_fields_is_checked_against_the_board(
    lake, sources, settle, monkeypatch
):
    """Nothing in the row is empty, so only the comparison can show it short."""
    from cnequity.storage.repairs.publish import scan_published

    settle(lake)
    monkeypatch.setattr(
        bar_fields,
        "scan_published",
        lambda *a, **k: scan_published(*a, **k).with_columns(
            pre_close=pl.lit(9.9), amount=pl.lit(12.0)
        ),
    )
    found = bar_fields._incomplete(lake, BOARD_DAY, TODAY)
    assert set(found["symbol"]) == {"920001.BJ", "920002.BJ", "920003.BJ"}
    assert set(found["source"]) == {"sina"}


def test_a_preview_publishes_nothing(lake, sources, settle):
    settle(lake)
    report = bar_fields.repair_bar_fields(lake, TODAY)
    assert (report["applied"], report["rows"]) == (False, 7)
    assert [k[0] for k, row in _stored(lake).items() if row["pre_close"]] == ["300001.SZ"]


def test_a_dead_tdx_still_lets_the_kept_board_fill(lake, sources, settle, monkeypatch):
    def down(*_args, **_kwargs):
        raise RuntimeError("no server answers")

    monkeypatch.setattr("cnequity.datasets.daily_bars.tdx.fetch_daily_bars", down)
    settle(lake)
    report = bar_fields.repair_bar_fields(lake, TODAY, apply=True)
    assert (report["applied"], report["rows"]) == (True, 5)


def test_a_disabled_tdx_is_not_asked(lake, sources, settle):
    settle(lake)
    lake.sources = {**lake.sources, "tdx_protocol": False}
    assert bar_fields.repair_bar_fields(lake, TODAY)["rows"] == 5
    assert sources == []


def test_nothing_empty_asks_nothing(tmp_path, sources):
    cfg = Config(data_root=tmp_path / "empty")
    assert bar_fields.repair_bar_fields(cfg, TODAY, apply=True)["applied"] is False
    assert sources == []


def test_maintenance_runs_it():
    assert "bar_fields" in dict(routine.ROUTINE)
