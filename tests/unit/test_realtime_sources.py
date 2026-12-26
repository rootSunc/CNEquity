"""The realtime sources (TDX, Sina, Tencent) read on answers recorded after the 2026-12-18 close.

The three fixtures ask for the same securities: a stock (600519.SH, ex-dividend
that day, so the vendors prefix its name with XD), a SZ stock, an index, an
ETF (price scale 1/1000), a Beijing stock (not on TDX) and a delisted code.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from cnequity.realtime._symbols import asset, shares
from cnequity.realtime.sina import SinaQuoteSource
from cnequity.realtime.sources import ORDER, QuoteSources
from cnequity.realtime.tdx import TdxQuoteSource
from cnequity.realtime.tencent import TencentQuoteSource
from cnequity.sources import sina, tdx, tencent
from equitylake_core.realtime import RealtimeClient, Session
from equitylake_core.source import Fetcher, FetchError, Policy, Response

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "realtime"
TDX_FRAME = (FIXTURES / "tdx_quotes_2026-12-18_closed.bin").read_bytes()
SINA_BODY = (FIXTURES / "sina_quotes_2026-12-18_closed.txt").read_bytes()
TENCENT_BODY = (FIXTURES / "tencent_quotes_2026-12-18_closed.txt").read_bytes()
DAY = date(2026, 12, 18)
SESSION = Session(DAY, "closed")
#: The codes in the TDX fixture's packet, in order.
TDX_SYMBOLS = [
    "600519.SH",
    "000001.SZ",
    "000300.SH",
    "159915.SZ",
    "688981.SH",
    "300750.SZ",
    "399001.SZ",
]
OTHERS = ["600519.SH", "000001.SZ", "000300.SH", "159915.SZ", "920002.BJ", "000003.SZ"]


def parsed(source, symbols, body) -> pl.DataFrame:
    (request,) = source.requests("quote", symbols, {})
    frame = source.parse("quote", request, body, SESSION)
    return frame.sort("symbol")


def by_symbol(frame: pl.DataFrame) -> dict[str, dict]:
    return {row["symbol"]: row for row in frame.to_dicts()}


def test_assets_and_volume_units():
    assert [asset(s) for s in ("600519.SH", "159915.SZ", "000300.SH", "000300.SZ")] == [
        "stock",
        "fund",
        "index",
        "stock",
    ]
    assert asset("920002.BJ") == "stock" and asset("899050.BJ") == "index"
    assert asset("113001.SH") == "convertible_bond" and asset("127045.SZ") == "convertible_bond"
    assert asset("551000.SH") == "fund" and shares("551000.SH", 3) == 300
    assert asset("019547.SH") == "bond" and asset("not-a-symbol") is None
    assert shares("600519.SH", 33470) == 3347000
    assert shares("000300.SH", 139700159) == 139700159
    assert shares("111012.SH", 977316) == 9773160  # a lot of a bond is 10 张


def test_tdx_scales_by_security_type_and_keeps_the_book():
    rows = by_symbol(parsed(TdxQuoteSource(), TDX_SYMBOLS, TDX_FRAME))
    moutai, etf, index = rows["600519.SH"], rows["159915.SZ"], rows["000300.SH"]
    assert (moutai["last"], moutai["prev_close"], moutai["volume"]) == (1516.44, 1486.4, 3347000)
    assert [moutai[f"bid{i}"] for i in range(1, 6)] == [
        1516.44,
        1516.42,
        1516.27,
        1516.01,
        1516.0,
    ]
    assert (moutai["bid_vol1"], moutai["ask1"], moutai["ask_vol5"]) == (100, 1517.34, 300)
    assert (etf["last"], etf["volume"]) == (2.352, 3440809000)
    assert index["volume"] == 139700159 and index["bid1"] is None and index["avg_price"] is None
    assert "quote_time" not in rows["600519.SH"] and "name" not in rows["600519.SH"]


def test_tdx_batches_eighty_a_packet_and_leaves_beijing_and_bonds_out():
    source = TdxQuoteSource()
    symbols = [f"{600000 + i:06d}.SH" for i in range(81)]
    requests = source.requests("quote", symbols, {})
    assert [len(r.cells) for r in requests] == [80, 1]
    assert requests[1].cells == (("quote", "600080.SH"),)
    assert not source.covers("quote", "920002.BJ")
    assert source.covers("quote", "113001.SH") and source.covers("ticks", "127045.SZ")
    assert not source.covers("quote", "019547.SH")
    assert source.covers("ticks", "600519.SH")
    assert not source.covers("ticks", "000300.SH")
    assert not source.covers("intraday", "600519.SH")


def test_sina_is_exact_and_dated():
    rows = by_symbol(parsed(SinaQuoteSource(), OTHERS, SINA_BODY))
    moutai = rows["600519.SH"]
    assert (moutai["volume"], moutai["amount"], moutai["bid_vol1"]) == (3347004, 5044425977.0, 117)
    assert moutai["quote_time"] == datetime(2026, 12, 18, 15, 34, 58)
    assert moutai["name"] == "XD贵州茅"
    assert rows["920002.BJ"]["last"] == 44.18
    assert rows["000300.SH"]["bid1"] is None
    gone = rows["000003.SZ"]
    assert (gone["status"], gone["last"], gone["session_date"]) == (
        "delisted",
        None,
        date(2026, 12, 10),
    )


def test_tencent_fills_limits_caps_and_turnover():
    rows = by_symbol(parsed(TencentQuoteSource(), OTHERS, TENCENT_BODY))
    moutai = rows["600519.SH"]
    assert (moutai["limit_up"], moutai["limit_down"]) == (1635.04, 1337.76)
    assert moutai["amount"] == 5044425977.0 and moutai["volume"] == 3347000
    assert moutai["total_mcap"] == pytest.approx(18956.74e8)
    assert (moutai["turnover_rate"], moutai["volume_ratio"]) == (0.27, 1.01)
    assert moutai["quote_time"] == datetime(2026, 12, 18, 16, 14, 53)
    assert rows["920002.BJ"]["limit_up"] == 59.73
    index = rows["000300.SH"]
    assert index["limit_up"] is None and index["total_mcap"] is None
    assert index["volume"] == 139700159
    assert rows["000003.SZ"]["status"] == "delisted" and rows["000003.SZ"]["last"] is None


def test_the_three_vendors_agree_where_they_overlap():
    tdx_rows = by_symbol(parsed(TdxQuoteSource(), TDX_SYMBOLS, TDX_FRAME))
    sina_rows = by_symbol(parsed(SinaQuoteSource(), OTHERS, SINA_BODY))
    tencent_rows = by_symbol(parsed(TencentQuoteSource(), OTHERS, TENCENT_BODY))
    for symbol in ("600519.SH", "000001.SZ", "159915.SZ"):
        lasts = {rows[symbol]["last"] for rows in (tdx_rows, sina_rows, tencent_rows)}
        assert len(lasts) == 1, (symbol, lasts)
        # Lots against shares: TDX and Tencent drop the odd lots Sina counts.
        assert 0 <= sina_rows[symbol]["volume"] - tdx_rows[symbol]["volume"] < 100
        assert tdx_rows[symbol]["volume"] == tencent_rows[symbol]["volume"] or symbol == "159915.SZ"


def test_an_answer_that_is_not_quotes_fails_the_request():
    for source in (SinaQuoteSource(), TencentQuoteSource()):
        (request,) = source.requests("quote", ["600519.SH"], {})
        with pytest.raises(FetchError):
            source.parse("quote", request, b"<html>Forbidden</html>", SESSION)
    (request,) = TencentQuoteSource().requests("quote", ["600001.SH"], {})
    empty = TencentQuoteSource().parse("quote", request, b'v_pv_none_match="1";\n', SESSION)
    assert empty.height == 0


class _Market:
    timezone = "Asia/Shanghai"

    def resolve(self, queries, *, kind=None):
        return list(queries)

    def universe(self, board=None):
        return []

    def session(self, now):
        return SESSION

    def enrich(self, frame, session):
        return frame


def test_a_client_prefers_tdx_and_sends_beijing_to_sina():
    sent: dict[str, int] = {}

    def answer(name: str, body: bytes):
        def transport(url, headers, timeout, payload=None):
            sent[name] = sent.get(name, 0) + 1
            return Response(200, body)

        return Policy(name, attempts=1, transport=transport)

    sources = [TdxQuoteSource(), SinaQuoteSource(), TencentQuoteSource()]
    fetcher = Fetcher(
        {
            tdx.SOURCE: answer(tdx.SOURCE, TDX_FRAME),
            sina.SOURCE: answer(sina.SOURCE, SINA_BODY),
            tencent.SOURCE: answer(tencent.SOURCE, TENCENT_BODY),
        }
    )
    result = RealtimeClient(_Market(), sources, fetcher).quote(["600519.SH", "920002.BJ"])
    assert result.frame.select("symbol", "source").rows() == [
        ("600519.SH", "tdx_protocol"),
        ("920002.BJ", "sina"),
    ]
    assert sent == {"tdx_protocol": 1, "sina": 1}
    assert result.receipt.precision["volume"] == {"tdx_protocol": "lot"}


def test_the_sources_build_without_connecting_and_refuse_an_unknown_name():
    with QuoteSources(None) as built:
        assert [source.name for source in built.sources] == list(ORDER)
    with pytest.raises(ValueError, match="unknown realtime sources"):
        QuoteSources(None, names=("tdx_protocol", "nope"))


def test_requests_overlap_up_to_the_lakes_cap_or_the_default_with_no_lake(config):
    def caps(cfg):
        with QuoteSources(cfg) as built:
            return {name: policy.concurrency for name, policy in built.fetcher.policies.items()}

    assert caps(None) == {"tencent": 2, "sina": 2, "tdx_protocol": 16}
    narrowed = replace(config, source_concurrency={"tencent": 1, "tdx_protocol": 3})
    assert caps(narrowed) == {"tencent": 1, "sina": 2, "tdx_protocol": 3}


BONDS = ["111012.SH", "127045.SZ", "113052.SH", "123001.SZ"]


@pytest.mark.parametrize(
    ("source", "fixture"),
    [
        (TencentQuoteSource(), "tencent_bond_quotes_2026-12-18_closed.txt"),
        (SinaQuoteSource(), "sina_bond_quotes_2026-12-18_closed.txt"),
        (TdxQuoteSource(), "tdx_bond_quotes_2026-12-18_closed.bin"),
    ],
)
def test_convertible_bonds_agree_across_sources_in_zhang(source, fixture):
    """Recorded 2026-12-20 (the 12-18 session): volumes in 张, prices per 100 yuan face.

    The lake's convertible_bond_bars count 张; Tencent and TDX send lots of 10,
    Sina 张. 123001.SZ no longer trades: Tencent answers it with no last, the
    others leave it out."""
    rows = by_symbol(parsed(source, BONDS, (FIXTURES / fixture).read_bytes()))
    fuxin, muyuan = rows["111012.SH"], rows["127045.SZ"]
    assert (fuxin["last"], fuxin["prev_close"], fuxin["bid1"]) == (720.788, 772.16, 721.478)
    assert fuxin["volume"] == 9_773_160 and fuxin["amount"] == pytest.approx(
        7_334_624_583, rel=1e-6
    )
    assert fuxin["bid_vol1"] == 530
    # Sina counts the SZ bond's 张 exactly; the lots of the others round it.
    assert muyuan["volume"] in (644_490, 644_493)
    assert rows.get("123001.SZ", {}).get("last") is None
    if source.name == "tencent":
        assert (fuxin["limit_up"], fuxin["limit_down"]) == (926.592, 617.728)
        assert fuxin["turnover_rate"] is None and fuxin["total_mcap"] is None


def test_tencent_gives_the_speed_and_leaves_it_out_of_a_short_line():
    """Field 80, the last minutes' change; a line cut before it is still a quote."""
    body = TENCENT_BODY.decode("gb18030")
    line = next(row for row in body.splitlines() if row.startswith("v_sh600519"))
    fields = line.split("~")
    row = by_symbol(parsed(TencentQuoteSource(), OTHERS, TENCENT_BODY))["600519.SH"]
    assert row["speed"] == float(fields[80])
    short = ("~".join(fields[:60]) + '";').encode("gb18030")
    assert parsed(TencentQuoteSource(), ["600519.SH"], short)["speed"].to_list() == [None]
