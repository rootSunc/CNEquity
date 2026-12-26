"""A futures contract's minute line: Sina's labels, the night, and larger bars."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.realtime import futures_minutes
from cnequity.realtime.futures import FuturesMarket, SinaFuturesSource, stretches
from cnequity.sources import sina
from equitylake_core.realtime import RealtimeClient, RealtimeUnavailable
from equitylake_core.source import Fetcher, Policy, Response

FIXTURE = Path(__file__).parents[1] / "fixtures" / "realtime"
NIGHT = (FIXTURE / "sina_futures_minutes_RB2705_2026-12-26_closed.txt").read_bytes()
DAY = (FIXTURE / "sina_futures_minutes_JD2703_2026-12-25.txt").read_bytes()
SATURDAY = datetime(2026, 12, 26, 12, 0, tzinfo=SHANGHAI_TZ)


def line(body: bytes, symbol: str) -> pl.DataFrame:
    def transport(url, headers, timeout, payload=None):
        assert url.endswith("getMinLine?symbol=" + symbol.upper())
        return Response(200, body)

    fetcher = Fetcher({sina.SOURCE: Policy(sina.SOURCE, attempts=1, transport=transport)})
    market = FuturesMarket(clock=lambda: SATURDAY)
    client = RealtimeClient(market, [SinaFuturesSource()], fetcher, clock=lambda: SATURDAY)
    return client.intraday(symbol).frame


def at(*clock: int, day: int = 25) -> datetime:
    return datetime(2026, 12, day, *clock, tzinfo=SHANGHAI_TZ)


def test_a_minute_is_named_by_its_end_and_a_night_by_its_own_date():
    frame = line(NIGHT, "rb2705")
    assert frame.height == 120  # 21:00 to 23:00, the lots stamped 23:00 in the last minute
    assert (frame["minute"][0], frame["minute"][-1]) == (at(21, 1), at(23, 0))
    assert set(frame["session_date"]) == {date(2026, 12, 28)}
    first = frame.row(0, named=True)
    assert (first["volume"], first["price"], first["open_interest"]) == (16899, 2978.0, 1823407)
    assert frame["volume"].sum() == 203120  # the quote's
    assert frame["avg_price"][-1] == 2977.769
    assert frame["amount"].null_count() == frame.height
    assert (first["product"], first["exchange"]) == ("RB", "SHF")


def test_the_day_keeps_its_breaks():
    frame = line(DAY, "jd2703")
    clocks = [stamp.strftime("%H:%M") for stamp in frame["minute"]]
    assert frame.height == 225 and frame["minute"].is_unique().all()
    assert (clocks[0], clocks[74], clocks[75], clocks[-1]) == ("09:01", "10:15", "10:31", "15:00")
    assert clocks[134:136] == ["11:30", "13:31"]


@pytest.mark.parametrize(
    ("every", "labels"),
    [
        (30, "09:30 10:00 10:15 11:00 11:30 14:00 14:30 15:00"),
        (60, "10:00 10:15 11:30 14:30 15:00"),
    ],
)
def test_no_bar_spans_a_break(every, labels):
    frame = line(DAY, "jd2703")
    bars = futures_minutes.merge(frame, every, stretches("JD", date(2026, 12, 25)))
    assert [stamp.strftime("%H:%M") for stamp in bars["minute"]] == labels.split()
    assert bars["volume"].sum() == frame["volume"].sum()
    assert bars["price"][-1] == frame["price"][-1]
    assert bars.schema == frame.schema


def test_a_minute_without_a_trade_does_not_shift_the_bars():
    frame = line(DAY, "jd2703").filter(~pl.col("minute").is_in([at(9, 30), at(9, 45)]))
    bars = futures_minutes.merge(frame, 30, stretches("JD", date(2026, 12, 25)))
    assert [stamp.strftime("%H:%M") for stamp in bars["minute"][:2]] == ["09:30", "10:00"]


def test_the_bar_still_forming_is_named_by_its_latest_minute():
    frame = line(DAY, "jd2703").head(40)
    bars = futures_minutes.merge(frame, 30, stretches("JD", date(2026, 12, 25)))
    assert bars["minute"].to_list() == [at(9, 30), at(9, 40)]


def test_nights_past_midnight():
    night, *_ = stretches("AU", date(2026, 12, 28))
    assert night == (datetime(2026, 12, 25, 21, 0), datetime(2026, 12, 26, 2, 30))
    assert futures_minutes._at(date(2026, 12, 28), "01:15") == datetime(2026, 12, 26, 1, 15)
    # No night before the session after a holiday.
    assert len(stretches("AU", date(2026, 10, 8))) == 3


def test_an_unknown_contract_has_an_empty_line_and_a_broken_one_fails():
    assert line(b"/*<script></script>*/\nx(null);", "rb2705").height == 0
    with pytest.raises(RealtimeUnavailable, match="unreadable Sina minute line"):
        line(b"<html></html>", "rb2705")
