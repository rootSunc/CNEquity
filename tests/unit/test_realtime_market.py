"""The A-share realtime market: symbol spellings, the session clock, boards and lake enrichment."""

from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace

import polars as pl
import pytest

import cnequity
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.symbols import infer_symbol
from cnequity.realtime import api
from cnequity.realtime.market import AShareMarket, session_at, strip_flag
from cnequity.realtime.search import Hit, parse, request
from equitylake_core.realtime import RealtimeUnavailable, Session, UnknownSymbol
from equitylake_core.source import FetchError

FRIDAY = date(2026, 12, 18)

# Recorded from smartbox.gtimg.cn on 2026-12-18.
SEARCH_GZMT = b'v_hint="sh~600519~\\u8d35\\u5dde\\u8305\\u53f0~gzmt~GP-A"'
SEARCH_HS300 = (
    b'v_hint="sh~000300~\\u6caa\\u6df1300~hs300~ZS^sz~399300~\\u6caa\\u6df1300~hs300~ZS'
    b"^sh~510300~\\u6caa\\u6df1300ETF\\u534e\\u6cf0\\u67cf\\u745e~hs300etfhtbr~ETF"
    b'^hk~01833~\\u5e73\\u5b89\\u597d\\u533b\\u751f~pahys~GP"'
)

LISTING = pl.DataFrame(
    {
        "symbol": ["600519.SH", "000001.SZ", "688981.SH", "300750.SZ", "920002.BJ", "159915.SZ"],
        "name": ["贵州茅台", "平安银行", "中芯国际", "宁德时代", None, "创业板"],
        "asset_type": ["stock", "stock", "stock", "stock", "stock", "etf"],
        "list_date": [date(2001, 8, 27)] * 6,
        "delist_date": [None] * 6,
    },
    schema_overrides={"delist_date": pl.Date},
)


def at(hour: int, minute: int, day: date = FRIDAY) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=SHANGHAI_TZ)


def market(*, search=None, lake=None, listing=None, tmp_path=None) -> AShareMarket:
    built = AShareMarket(
        None,
        search=search,
        listing=listing,
        cache_dir=tmp_path,
        clock=lambda: at(10, 0),
    )
    if lake is not None:
        built._read = lambda dataset, **kwargs: lake.get(dataset)  # type: ignore[method-assign]
    return built


def test_codes_resolve_in_every_spelling():
    m = market()
    assert m.resolve(["600519", "600519.sh", "SH600519", "600519.SS", "sz000001"]) == [
        "600519.SH",
        "600519.SH",
        "600519.SH",
        "600519.SH",
        "000001.SZ",
    ]
    assert m.resolve(["920002", "430017", "510300", "159915", "300750"]) == [
        "920002.BJ",
        "430017.BJ",
        "510300.SH",
        "159915.SZ",
        "300750.SZ",
    ]
    assert m.resolve(["000001"]) == ["000001.SZ"]
    assert m.resolve(["000001", "399006", "899050"], kind="index") == [
        "000001.SH",
        "399006.SZ",
        "899050.BJ",
    ]
    assert infer_symbol("900901") == "900901.SH"


def test_names_resolve_through_the_lake_then_the_search_box():
    asked: list[str] = []

    def search(query):
        asked.append(query)
        return {
            "贵州茅台": [Hit("600519.SH", "贵州茅台", "gzmt", "stock")],
            "gzmt": [Hit("600519.SH", "贵州茅台", "gzmt", "stock")],
            "沪深300": [
                Hit("000300.SH", "沪深300", "hs300", "index"),
                Hit("399300.SZ", "沪深300", "hs300", "index"),
                Hit("510300.SH", "沪深300ETF华泰柏瑞", "hs300etfhtbr", "fund"),
            ],
            "平安": [
                Hit("000001.SZ", "平安银行", "payh", "stock"),
                Hit("001359.SZ", "平安电工", "padg", "stock"),
            ],
        }.get(query, [])

    m = market(search=search, lake={"instruments": LISTING})
    assert m.resolve(["平安银行"]) == ["000001.SZ"]
    assert asked == []  # an exact lake name asks nothing
    assert m.resolve(["贵州茅台", "gzmt", "沪深300"]) == ["600519.SH", "600519.SH", "000300.SH"]
    assert m.resolve(["中芯"]) == ["688981.SH"]  # a partial lake name, the search box silent
    with pytest.raises(UnknownSymbol) as caught:
        m.resolve(["平安"])
    assert caught.value.candidates == ("000001.SZ 平安银行", "001359.SZ 平安电工")


def test_a_failing_search_box_falls_back_to_the_lake():
    def down(query):
        raise OSError("no network")

    m = market(search=down, lake={"instruments": LISTING})
    assert m.resolve(["宁德"]) == ["300750.SZ"]
    with pytest.raises(UnknownSymbol):
        m.resolve(["无此股票"])


def test_the_search_answer_parses_and_drops_other_markets():
    hits = parse(request("hs300"), SEARCH_HS300)
    assert [(h.symbol, h.kind) for h in hits] == [
        ("000300.SH", "index"),
        ("399300.SZ", "index"),
        ("510300.SH", "fund"),
    ]
    assert parse(request("gzmt"), SEARCH_GZMT) == [Hit("600519.SH", "贵州茅台", "gzmt", "stock")]
    assert parse(request("x"), b'v_hint="N";') == []
    with pytest.raises(FetchError):
        parse(request("x"), b"<html>")


@pytest.mark.parametrize(
    ("clock", "state", "day"),
    [
        (at(8, 0), "pre_open", date(2026, 12, 17)),
        (at(9, 20), "opening_auction", FRIDAY),
        (at(9, 27), "break", FRIDAY),
        (at(10, 0), "continuous", FRIDAY),
        (at(12, 0), "break", FRIDAY),
        (at(14, 58), "closing_auction", FRIDAY),
        (at(15, 10), "closed", FRIDAY),
        (at(10, 0, date(2026, 12, 19)), "non_trading_day", FRIDAY),
        # National Day 2026 falls Oct 1-7; the session before it is Sep 30.
        (at(10, 0, date(2026, 10, 5)), "non_trading_day", date(2026, 9, 30)),
    ],
)
def test_the_session_follows_the_exchange_clock(clock, state, day):
    assert session_at(clock) == Session(day, state)


def test_vendor_flags_come_off_the_name():
    assert strip_flag("XD贵州茅") == ("贵州茅", "XD")
    assert strip_flag("N华康") == ("华康", "N")
    assert strip_flag("TCL科技") == ("TCL科技", None)
    assert strip_flag("*ST天山") == ("*ST天山", None)
    assert strip_flag(None) == (None, None)


def test_enrich_fills_names_limits_and_share_based_columns_without_overwriting():
    lake = {
        "instruments": LISTING,
        "limit_prices": pl.DataFrame(
            {"symbol": ["000001.SZ"], "up_limit": [12.96], "down_limit": [10.6]}
        ),
        "share_structure": pl.DataFrame(
            {
                "symbol": ["000001.SZ", "000001.SZ", "600519.SH"],
                "change_date": [date(2020, 1, 1), date(2026, 6, 30), date(2026, 5, 28)],
                "total_shares": [1.0e10, 1.9406e10, 1.2501e9],
                "float_shares": [1.0e10, 1.9406e10, 1.2501e9],
                "float_a_shares": [None, 1.9e10, None],
            }
        ),
    }
    frame = pl.DataFrame(
        {
            "symbol": ["000001.SZ", "600519.SH"],
            "name": [None, "XD贵州茅"],
            "last": [11.7, 1516.44],
            "volume": [144276700, 3347000],
            "limit_up": [None, 1635.04],
            "limit_down": [None, 1337.76],
            "turnover_rate": [None, 0.27],
            "float_mcap": [None, None],
            "total_mcap": [None, None],
        },
        schema_overrides={"name": pl.Utf8, "turnover_rate": pl.Float64},
    )
    out = market(lake=lake).enrich(frame, Session(FRIDAY, "closed"))
    rows = {row["symbol"]: row for row in out.to_dicts()}
    bank, moutai = rows["000001.SZ"], rows["600519.SH"]
    assert (bank["name"], bank["name_flag"], moutai["name"], moutai["name_flag"]) == (
        "平安银行",
        None,
        "贵州茅台",
        "XD",
    )
    assert (bank["limit_up"], moutai["limit_up"]) == (12.96, 1635.04)
    assert bank["float_mcap"] == pytest.approx(11.7 * 1.9e10)
    assert bank["total_mcap"] == pytest.approx(11.7 * 1.9406e10)
    assert bank["turnover_rate"] == pytest.approx(144276700 / 1.9e10 * 100)
    assert moutai["turnover_rate"] == 0.27
    assert moutai["total_mcap"] == pytest.approx(1516.44 * 1.2501e9)


def test_with_no_lake_enrich_only_splits_the_flag():
    frame = pl.DataFrame({"symbol": ["600519.SH"], "name": ["XD贵州茅"]})
    out = market().enrich(frame, Session(FRIDAY, "closed"))
    assert out.select("name", "name_flag").row(0) == ("贵州茅", "XD")
    assert out["origin"].to_list() == ["realtime"]


def test_sample_enrich_keeps_the_vendor_name():
    built = market(lake={"instruments": LISTING})
    built.config = type("Sample", (), {"lake_profile": "sample"})()
    frame = pl.DataFrame({"symbol": ["600519.SH"], "name": ["样例茅台"]})
    out = built.enrich(frame, Session(FRIDAY, "closed"))
    row = out.row(0, named=True)
    assert row["name"] == "样例茅台"
    assert row["lake_name"] == "贵州茅台"
    assert row["origin"] == "realtime"


def test_boards_come_from_the_lake_or_a_cached_listing(tmp_path):
    m = market(lake={"instruments": LISTING})
    assert m.universe() == ["000001.SZ", "300750.SZ", "600519.SH", "688981.SH", "920002.BJ"]
    assert m.universe("star") == ["688981.SH"]
    assert m.universe("bj") == ["920002.BJ"]
    assert m.universe("etf") == ["159915.SZ"]
    with pytest.raises(ValueError, match="unknown board"):
        m.universe("nasdaq")

    fetched: list[int] = []

    def listing():
        fetched.append(1)
        return LISTING.drop("list_date", "delist_date")

    offline = market(listing=listing, tmp_path=tmp_path)
    assert offline.universe("chinext") == ["300750.SZ"]
    again = market(listing=listing, tmp_path=tmp_path)
    assert again.universe("main") == ["000001.SZ", "600519.SH"]
    assert fetched == [1]  # the second market read the day's cache
    with pytest.raises(RealtimeUnavailable):
        market(tmp_path=tmp_path / "empty").universe()
    with pytest.raises(RealtimeUnavailable, match="no 'bj' securities"):
        market(lake={"instruments": LISTING.filter(pl.col("symbol") != "920002.BJ")}).universe("bj")


def test_the_top_level_names_are_the_realtime_functions():
    assert cnequity.quote is api.quote
    assert cnequity.watch is api.watch
    assert "market" in dir(cnequity)
    with pytest.raises(AttributeError):
        _ = cnequity.no_such_thing  # type: ignore[attr-defined]


def test_shared_clients_are_kept_per_lake(tmp_path):
    assert api._key(None) == (None,) and api._key(False) == (False,)
    assert api._key(str(tmp_path / "a.toml")) == api._key(tmp_path / "a.toml")


def test_a_demo_lake_does_not_stand_in_for_the_market(tmp_path):
    five = LISTING.filter(pl.col("symbol") == "600519.SH")
    m = market(lake={"instruments": five}, listing=lambda: LISTING, tmp_path=tmp_path)
    m.config = SimpleNamespace(lake_profile="demo")
    assert m.universe("main") == ["000001.SZ", "600519.SH"]
    assert m.resolve(["贵州茅台"]) == ["600519.SH"]
