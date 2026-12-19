"""Futures realtime quotes: Sina's two line layouts, the product timetables, symbols, the listing."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.realtime.futures import (
    FuturesMarket,
    SinaFuturesSource,
    candidates,
    has_night,
    is_future,
    listed_contracts,
    product_session,
    still_trading,
    trading_day,
)
from cnequity.sources import sina
from equitylake_core.realtime import RealtimeClient, Session, UnknownSymbol
from equitylake_core.source import Fetcher, Policy, Response

FIXTURE = Path(__file__).parents[1] / "fixtures" / "realtime"
#: Recorded Sunday 2026-12-20: the 12-18 day session, and its night for night products.
BODY = (FIXTURE / "sina_futures_quotes_2026-12-20_closed.txt").read_bytes()
SUNDAY = datetime(2026, 12, 20, 12, 0, tzinfo=SHANGHAI_TZ)


def parsed() -> pl.DataFrame:
    return SinaFuturesSource().parse("quote", None, BODY, Session(date(2026, 12, 18), "closed"))  # type: ignore[arg-type]


def test_both_layouts_read_as_the_lake_counts():
    """Volumes and turnover as futures_bars has them for 2026-12-18."""
    rows = {row["symbol"]: row for row in parsed().iter_rows(named=True)}
    assert "XX2701" not in "".join(rows)  # an unknown code answers empty
    assert_if = rows["IF2701.CFE"]
    assert (assert_if["volume"], assert_if["open_interest"]) == (32667, 63019)
    assert assert_if["amount"] == pytest.approx(3.8869e10, rel=1e-4)  # points × lots × 300
    assert (assert_if["prev_close"], assert_if["limit_up"]) == (3961.6, 4357.6)
    assert assert_if["name"] == "沪深300指数期货2701"
    t = rows["T2703.CFE"]
    assert t["amount"] == pytest.approx(1.2452e11, rel=1e-4)  # × 10,000, not Sina's 300
    ap = rows["AP2705.CZC"]
    assert (ap["volume"], ap["settle"], ap["prev_close"]) == (397936, 4899.0, 4770.0)
    assert ap["amount"] == pytest.approx(1.9497e10, rel=1e-3)  # VWAP-derived
    rb = rows["RB2705.SHF"]
    assert rb["settle"] is None  # a night quote: not settled
    assert (rb["bid1"], rb["bid_vol1"], rb["bid2"], rb["ask1"], rb["ask2"]) == (
        2942.0,
        242,
        2941.0,
        2943.0,
        2944.0,
    )


def test_a_night_quote_belongs_to_the_next_trading_day():
    rows = {row["symbol"]: row for row in parsed().iter_rows(named=True)}
    assert rows["RB2705.SHF"]["session_date"] == date(2026, 12, 21)  # Friday 23:00
    assert rows["SC2703.INE"]["session_date"] == date(2026, 12, 21)  # Saturday 02:30
    assert rows["AP2705.CZC"]["session_date"] == date(2026, 12, 18)
    assert trading_day(datetime(2026, 9, 30, 15, 0)) == date(2026, 9, 30)


@pytest.mark.parametrize(
    ("at", "product", "expected"),
    [
        ("2026-12-18 22:00", "RB", ("2026-12-21", "continuous")),
        ("2026-12-18 23:30", "RB", ("2026-12-21", "break")),
        ("2026-12-19 01:30", "AU", ("2026-12-21", "continuous")),
        ("2026-12-19 01:30", "CU", ("2026-12-21", "break")),
        ("2026-12-20 12:00", "RB", ("2026-12-21", "break")),
        ("2026-12-20 12:00", "IF", ("2026-12-18", "non_trading_day")),
        ("2026-12-21 08:57", "AP", ("2026-12-21", "opening_auction")),
        ("2026-12-21 08:57", "RB", ("2026-12-21", "break")),
        ("2026-12-21 09:10", "IF", ("2026-12-18", "pre_open")),
        ("2026-12-21 09:27", "IF", ("2026-12-21", "opening_auction")),
        ("2026-12-21 10:20", "RB", ("2026-12-21", "break")),
        ("2026-12-21 10:20", "IF", ("2026-12-21", "continuous")),
        ("2026-12-21 15:10", "T", ("2026-12-21", "continuous")),
        ("2026-12-21 15:10", "IF", ("2026-12-21", "closed")),
        ("2026-12-21 20:56", "RB", ("2026-12-22", "opening_auction")),
        # No night before the National Day holiday, so the day after opens at 8:55.
        ("2026-09-30 22:00", "RB", ("2026-09-30", "closed")),
        ("2026-10-08 08:56", "RB", ("2026-10-08", "opening_auction")),
    ],
)
def test_each_product_keeps_its_own_hours(at, product, expected):
    now = datetime.fromisoformat(at).replace(tzinfo=SHANGHAI_TZ)
    session = product_session(product, now)
    assert (session.date.isoformat(), session.state) == expected


def test_a_night_runs_only_when_no_holiday_lies_before_the_next_session():
    assert has_night(date(2026, 12, 18))  # Friday, ahead of Monday
    assert not has_night(date(2026, 9, 30))  # ahead of the National Day holiday
    assert not has_night(date(2026, 12, 19))  # Saturday


def test_symbols_resolve_in_any_spelling():
    market = FuturesMarket(clock=lambda: SUNDAY)
    assert market.resolve(
        ["rb2705", "SA705", "RB2705.SHFE", "螺纹钢2705", "IF2701.CFFEX", "t2703"]
    ) == ["RB2705.SHF", "SA2705.CZC", "RB2705.SHF", "RB2705.SHF", "IF2701.CFE", "T2703.CFE"]
    for bad in ("RB705", "XX2701", "RB2713", "RB2705.DCE", "600519"):
        with pytest.raises(UnknownSymbol):
            market.resolve([bad])
    assert is_future("rb2705") and is_future("SA705") and is_future("螺纹钢2705")
    assert not is_future("600519") and not is_future("sh600519") and not is_future("gzmt")


def test_a_contract_listing_drops_the_expired():
    stamp = datetime.fromisoformat
    rows = [
        ("M2612.DCE", stamp("2026-12-14 15:04:11")),  # expired: last traded the 14th
        ("M2701.DCE", stamp("2026-12-18 23:00:00")),
        ("EB2612.DCE", stamp("2026-12-18 15:00:00")),  # delivery month: no night, still live
        ("EB2701.DCE", stamp("2026-12-18 23:00:00")),
        ("AU2611.SHF", stamp("2026-11-16 15:00:00")),  # a month gone by
        ("AU2612.SHF", stamp("2026-12-15 15:00:00")),
        ("AU2702.SHF", stamp("2026-12-19 02:30:00")),
        ("FB2707.DCE", stamp("2026-12-11 15:02:56")),  # far month, merely untraded
    ]
    assert still_trading(rows, date(2026, 12, 20)) == [
        "M2701.DCE",
        "EB2612.DCE",
        "EB2701.DCE",
        "AU2702.SHF",
        "FB2707.DCE",
    ]
    listed = candidates(date(2026, 12, 20), ["RB"])
    assert listed[0] == "RB2612.SHF" and listed[-1] == "RB2912.SHF" and len(listed) == 37


def _fetcher(body: bytes, sent: list[str]) -> Fetcher:
    def transport(url, headers, timeout, payload=None):
        sent.append(url)
        return Response(200, body)

    return Fetcher({sina.SOURCE: Policy(sina.SOURCE, attempts=1, transport=transport)})


def test_a_client_quotes_futures_with_each_rows_own_session(tmp_path):
    sent: list[str] = []
    fetcher = _fetcher(BODY, sent)
    market = FuturesMarket(
        listing=lambda symbols: listed_contracts(fetcher, symbols),
        cache_dir=tmp_path,
        clock=lambda: SUNDAY,
    )
    client = RealtimeClient(market, [SinaFuturesSource()], fetcher, clock=lambda: SUNDAY)
    result = client.quote(["rb2705", "IF2701", "SA705"])
    frame = result.frame
    assert frame["symbol"].to_list() == ["RB2705.SHF", "IF2701.CFE", "SA2705.CZC"]
    assert frame["session_state"].to_list() == ["break", "non_trading_day", "break"]
    assert frame["is_stale"].to_list() == [False, False, False]
    assert frame["change"].to_list() == pytest.approx([-16.0, 4.2, 9.0])
    assert {"open_interest", "settle", "pre_settle", "product", "exchange"} <= set(frame.columns)
    assert result.receipt.session == Session(date(2026, 12, 21), "break")
    assert "nf_RB2705,nf_IF2701,nf_SA2705" in sent[0]


def test_the_board_listing_is_kept_for_the_day(tmp_path):
    sent: list[str] = []
    fetcher = _fetcher(BODY, sent)
    market = FuturesMarket(
        listing=lambda symbols: listed_contracts(fetcher, symbols),
        cache_dir=tmp_path,
        clock=lambda: SUNDAY,
    )
    assert "RB2705.SHF" in market.universe("shfe")
    assert market.universe("cfe") == ["IF2701.CFE", "T2703.CFE"]
    assert market.universe("rb") == ["RB2705.SHF"]
    asked = len(sent)
    assert asked >= 4  # every product × 37 months, 800 a request
    again = FuturesMarket(listing=None, cache_dir=tmp_path, clock=lambda: SUNDAY)
    assert again.universe("all") == market.universe("all")
    assert len(sent) == asked
    with pytest.raises(ValueError, match="unknown futures board"):
        market.universe("moon")
