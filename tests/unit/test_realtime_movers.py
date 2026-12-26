"""What moved over the last minutes, by the vendor's own figure and by kept snapshots."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import polars as pl
import pytest

from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.realtime import api, price_moves
from cnequity.realtime.price_moves import Snapshots, WindowNotFilled, moves, traded_seconds
from equitylake_core.realtime import (
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    quote_schema,
)

FRIDAY = date(2026, 12, 25)
TEN = datetime(2026, 12, 25, 10, 0, tzinfo=SHANGHAI_TZ)  # 1,800 s into the session


def quote(symbol, last, amount, speed=None, **row):
    return {
        "symbol": symbol, "last": last, "amount": amount, "speed": speed,
        "session_date": FRIDAY, "source": "tencent", **row,
    }  # fmt: skip


def board(at, *rows, state="continuous") -> RealtimeResult:
    schema = {**quote_schema("Asia/Shanghai"), "speed": pl.Float64()}
    frame = pl.DataFrame([{n: row.get(n) for n in schema} for row in rows], schema=schema)
    receipt = RealtimeReceipt(
        kind="quote",
        session=Session(FRIDAY, state),
        asked_at=at,
        attempts=(),
        missing={},
        precision={"volume": {"tencent": "lot"}, "float_mcap": {"tencent": "1e6"}},
    )
    return RealtimeResult(frame, receipt)


def test_five_minutes_is_the_vendors_own_figure():
    rows = [
        quote("A", 10.0, 1e6, speed=1.5),
        quote("HALTED", None, None),
        quote("OLD", 10.0, 1e6, speed=9.0, session_date=date(2026, 12, 24)),
    ]
    found = moves(board(TEN, *rows, state="closed"), 300, "all", Snapshots())
    assert found.frame.schema == pl.Schema(price_moves.SCHEMA)
    assert found.frame.select("symbol", "speed", "basis", "window_amount").rows() == [
        ("A", 1.5, "vendor", None)
    ]
    assert found.receipt.kind == "movers"
    assert found.receipt.precision == {"float_mcap": {"tencent": "1e6"}}


def test_a_window_is_filled_by_the_snapshots_kept():
    kept = Snapshots()
    with pytest.raises(WindowNotFilled) as told:
        moves(board(TEN, quote("A", 10.0, 1.8e6)), 60, "all", kept)
    assert told.value.seconds_left == 60
    with pytest.raises(WindowNotFilled) as told:
        moves(board(TEN + timedelta(seconds=20), quote("A", 10.1, 1.9e6)), 60, "all", kept)
    assert told.value.seconds_left == 40
    later = board(TEN + timedelta(seconds=60), quote("A", 10.2, 1.98e6), quote("NEW", 5.0, 100.0))
    row, new = moves(later, 60, "all", kept).frame.to_dicts()
    assert row["speed"] == pytest.approx(2.0) and row["basis"] == "snapshots"
    assert row["window_amount"] == pytest.approx(180_000) and row["window_seconds"] == 60
    # 1,000 yuan a second before the window, 3,000 in it.
    assert row["amount_pace"] == pytest.approx(3.0)
    assert new["speed"] is None and new["amount_pace"] is None
    with pytest.raises(WindowNotFilled):  # another board's snapshots do not count
        moves(later, 60, "star", kept)


def test_five_minutes_prefers_a_snapshot_that_is_old_enough():
    kept = Snapshots()
    assert moves(board(TEN, quote("A", 10.0, 1e6, 7.0)), 300, "all", kept).frame["speed"][0] == 7.0
    later = board(TEN + timedelta(seconds=300), quote("A", 11.0, 2e6, 7.0))
    assert moves(later, 300, "all", kept).frame["speed"][0] == pytest.approx(10.0)


def test_a_snapshot_much_older_than_the_window_does_not_stand_for_it():
    kept = Snapshots()
    kept.keep("all", TEN, board(TEN, quote("A", 10.0, 1e6)).frame)
    with pytest.raises(WindowNotFilled):
        moves(board(TEN + timedelta(seconds=120), quote("A", 11.0, 2e6)), 60, "all", kept)


def test_a_closed_market_has_only_its_last_five_minutes():
    with pytest.raises(RealtimeUnavailable, match="window=300"):
        moves(board(TEN, quote("A", 10.0, 1e6), state="closed"), 60, "all", Snapshots())
    with pytest.raises(RealtimeUnavailable, match="Tencent") as told:
        moves(board(TEN, quote("A", 10.0, 1e6), state="closed"), 300, "all", Snapshots())
    assert not isinstance(told.value, WindowNotFilled)  # waiting would not help


def test_trading_time_leaves_out_the_break():
    def at(hour, minute):
        return traded_seconds(datetime(2026, 12, 25, hour, minute, tzinfo=SHANGHAI_TZ))

    assert [at(9, 0), at(9, 31), at(12, 0), at(13, 1), at(16, 0)] == [0, 60, 7200, 7260, 14400]


@pytest.fixture
def client(monkeypatch):
    made = api.Client(config=False)
    clock = {"at": TEN, "last": 10.0}

    def market(*, board):
        rows = (quote("A", clock["last"], 1e6), quote("B", 20.0, 1e6))
        return globals()["board"](clock["at"], *rows)

    def sleep(seconds):
        clock["at"] += timedelta(seconds=seconds)
        clock["last"] = 9.0

    monkeypatch.setattr(made._client, "market", market)
    monkeypatch.setattr(api.time, "sleep", sleep)
    yield made
    made.close()


def test_waiting_takes_both_snapshots(client):
    with pytest.raises(WindowNotFilled, match="wait=True"):
        client.movers(60)
    frame = client.movers(60, wait=True, descending=False, top=1)
    assert frame["symbol"].to_list() == ["A"] and frame["speed"][0] == pytest.approx(-10.0)
    assert client.movers(60, where=pl.col("symbol") == "B").height == 1


@pytest.mark.parametrize("kwargs", [{"window": 5}, {"window": 901}, {"sort": "nope"}, {"top": 0}])
def test_what_movers_refuses(client, kwargs):
    with pytest.raises(ValueError):
        client.movers(**{"window": 60, **kwargs})
