"""The limit-up, broken and limit-down pool, read off a board's quotes and the lake."""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

import cnequity.steps  # noqa: F401 — registers the steps
from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS, frame_from_rows
from cnequity.realtime import api, price_limit_pool
from equitylake_core.realtime import (
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    quote_schema,
)

FRIDAY = date(2026, 12, 25)
#: The sessions before it, Monday first.
DAYS = [date(2026, 12, d) for d in (21, 22, 23, 24)]


def quote(symbol, last, **row):
    return {
        "symbol": symbol, "name": symbol[:6], "last": last, "high": last, "pct_change": 0.0,
        "limit_up": 11.0, "limit_down": 9.0, "bid1": 10.0, "bid_vol1": 100, "ask1": 10.01,
        "ask_vol1": 100, "session_date": FRIDAY, "source": "tencent", "origin": "realtime", **row,
    }  # fmt: skip


SEALED = quote("600001.SH", 11.0, bid1=11.0, bid_vol1=5000, ask1=None, ask_vol1=None)
OPENED = quote("600002.SH", 11.0, bid1=10.99, ask1=11.0)
BROKEN = quote("600003.SH", 10.5, high=11.0)
FLOOR = quote("600004.SH", 9.0, bid1=None, bid_vol1=None, ask1=9.0, ask_vol1=300)
PLAIN = quote("600005.SH", 10.2)
NEW = quote("688001.SH", 50.0, limit_up=None, limit_down=None)
ROWS = [PLAIN, FLOOR, BROKEN, OPENED, SEALED, NEW]


def board(rows) -> RealtimeResult:
    schema = {**quote_schema("Asia/Shanghai"), "name_flag": pl.Utf8()}
    frame = pl.DataFrame([{n: row.get(n) for n in schema} for row in rows], schema=schema)
    receipt = RealtimeReceipt(
        kind="market",
        session=Session(FRIDAY, "closed"),
        asked_at=datetime(2026, 12, 25, 8, tzinfo=UTC),
        attempts=(),
        missing={},
        precision={"volume": {"tencent": "lot"}, "bid_vol1": {"tencent": "lot"}},
    )
    return RealtimeResult(frame, receipt)


def none(symbols, session):
    return {}


def test_each_state_is_told_by_price_high_and_book():
    found = price_limit_pool.pool(board(ROWS), "all", none)
    assert found.frame.select("symbol", "state", "sealed", "seal_volume", "seal_amount").rows() == [
        ("600001.SH", "up", True, 5000, 55000.0),
        ("600002.SH", "up", False, None, None),  # sellers still at the limit
        ("600003.SH", "broken", None, None, None),
        ("600004.SH", "down", True, 300, 2700.0),
    ]
    assert found.frame.columns == list(price_limit_pool.COLUMNS)
    assert found.frame["limit_up_streak"].null_count() == 4
    assert found.receipt.missing == {}  # a new listing has no limits: nothing is missing
    assert found.receipt.precision["seal_volume"] == {"tencent": "lot"}
    broken = price_limit_pool.pool(board(ROWS), "broken", none)
    assert broken.frame["symbol"].to_list() == ["600003.SH"]


def test_yesterday_s_quote_is_not_in_today_s_pool():
    halted = {**SEALED, "session_date": DAYS[-1]}
    assert price_limit_pool.pool(board([halted, PLAIN]), "up", none).frame.is_empty()


def test_without_limits_there_is_no_pool_and_a_gap_is_named():
    bare = quote("600009.SH", 10.0, limit_up=None, limit_down=None, source="sina")
    with pytest.raises(RealtimeUnavailable, match="price limits"):
        price_limit_pool.pool(board([bare]), "up", none)
    found = price_limit_pool.pool(board([bare, SEALED]), "up", none)
    assert found.frame.height == 1 and list(found.receipt.missing) == ["600009.SH"]


def test_a_streak_counts_today_only_while_at_the_limit():
    before = {"600001.SH": 2, "600002.SH": 0, "600003.SH": 1}
    found = price_limit_pool.pool(board(ROWS), "all", lambda symbols, session: before)
    streaks = dict(found.frame.select("symbol", "limit_up_streak").rows())
    assert streaks == {"600001.SH": 3, "600002.SH": 1, "600003.SH": 1, "600004.SH": None}


def seed(cfg, dataset, rows):
    kept = {
        "source": "seed",
        "data_version": "v1",
        "fetched_at": datetime(2026, 12, 24, 10, tzinfo=UTC),
    }
    names = DATASET_SCHEMAS[dataset]
    full = [{n: {**kept, **row}.get(n) for n in names} for row in rows]
    publish_rows(cfg, dataset, frame_from_rows(full, dataset).select(list(names)))


def lake(tmp_path, closes: dict[str, list[float | None]], stored: int = 0) -> Config:
    """Bars closing at *closes* on DAYS (None: no trade); ``limit_prices`` holds the first *stored* days."""
    cfg = Config(data_root=tmp_path / "data")
    seed(cfg, "trading_calendar", [
        {"exchange": "SSE", "trade_date": d, "is_trading": True} for d in DAYS
    ])  # fmt: skip
    seed(cfg, "instruments", [
        {"symbol": s, "name": "某股", "exchange": s[-2:], "asset_type": "stock",
         "list_date": date(2010, 1, 4)}
        for s in closes
    ])  # fmt: skip
    bars, limits = [], []
    for symbol, prices in closes.items():
        previous = 10.0
        for i, (day, close) in enumerate(zip(DAYS, prices, strict=True)):
            if i < stored:
                limits.append({"symbol": symbol, "trade_date": day,
                               "up_limit": round(previous * 1.1 + 1e-9, 2),
                               "down_limit": round(previous * 0.9 + 1e-9, 2)})  # fmt: skip
            if close is None:
                continue
            bars.append({"symbol": symbol, "trade_date": day, "open": close, "high": close,
                         "low": close, "close": close, "pre_close": previous, "volume": 100,
                         "amount": close * 100})  # fmt: skip
            previous = close
    seed(cfg, "daily_bars", bars)
    if limits:
        seed(cfg, "limit_prices", limits)
    return cfg


CLOSES: dict[str, list[float | None]] = {
    "600001.SH": [10.0, 11.0, 12.1, 13.31],  # three in a row
    "600002.SH": [11.0, 11.0, 11.5, 12.65],  # one, after a plain day
    "600003.SH": [10.0, 11.0, None, 12.1],  # halted in between: still two
    "600004.SH": [10.0, 11.0, 12.1, 12.0],  # ended on the last session
    "600005.SH": [11.0, 12.1, 13.31, 14.64],  # as long as the bars go back
}


@pytest.mark.parametrize("stored", [0, 2])
def test_streaks_come_from_the_lake_s_bars(tmp_path, stored):
    streaks = price_limit_pool.Streaks(lake(tmp_path, CLOSES, stored))
    asked = [*CLOSES, "600009.SH"]
    assert streaks(asked, FRIDAY) == {
        "600001.SH": 3,
        "600002.SH": 1,
        "600003.SH": 2,
        "600004.SH": 0,
        "600005.SH": None,  # how much longer is not in the lake
        "600009.SH": None,
    }


def test_a_lake_behind_the_last_session_gives_no_streak(tmp_path):
    cfg = lake(tmp_path, {name: [*prices[:3], None] for name, prices in CLOSES.items()})
    assert set(price_limit_pool.Streaks(cfg)(list(CLOSES), FRIDAY).values()) == {None}
    assert price_limit_pool.Streaks(None)(["600001.SH"], FRIDAY) == {"600001.SH": None}


def test_the_client_reads_the_board_with_its_book():
    asked = []

    class Core:
        def market(self, **options):
            asked.append(options)
            return board(ROWS)

        def close(self):
            pass

    with api.Client(False) as client:
        client._client = Core()  # type: ignore[assignment]
        assert client.limit_pool(top=1)["symbol"].to_list() == ["600001.SH"]
        assert client.limit_pool("down", board="main").height == 1
        assert asked == [{"board": "all", "depth": True}, {"board": "main", "depth": True}]
        for bad in ({"state": "nope"}, {"board": "etf"}, {"top": 0}):
            with pytest.raises(ValueError):
                client.limit_pool(**bad)
