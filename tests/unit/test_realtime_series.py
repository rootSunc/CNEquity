"""Minute lines and trade lists, read on answers recorded after the 2026-12-18 close.

Tencent: the minute lines of a stock (600519.SH), a Beijing stock (920002.BJ,
no amounts) and an index (000300.SH); the trade list of 900901.SH (a summary
and its two pages) and the summary of 600519.SH (56 pages). TDX: one
transaction packet for 900901.SH, the same 121 trades as Tencent's list.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from cnequity.realtime import tencent_series
from cnequity.realtime.minutes import merge_minutes
from cnequity.realtime.tdx import TICKS_PER_PACKET, TdxQuoteSource, tick_request
from cnequity.realtime.tencent import TencentQuoteSource
from cnequity.sources import tdx, tencent
from equitylake_core.realtime import RealtimeClient, Session
from equitylake_core.source import Fetcher, FetchError, Policy, Response

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "realtime"
DAY = date(2026, 12, 18)
# Asked the next day, a Saturday: the answers are Friday's session.
SATURDAY = Session(date(2026, 12, 18), "non_trading_day")


def fixture(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def minutes(code: str, symbol: str) -> pl.DataFrame:
    source = TencentQuoteSource()
    (request,) = source.requests("intraday", [symbol], {})
    return source.parse(
        "intraday", request, fixture(f"tencent_minute_{code}_2026-12-18.json"), SATURDAY
    )


def test_the_minute_line_matches_the_lake_and_the_quote():
    line = minutes("sh600519", "600519.SH")
    # 240 bars labelled by the minute they end, as the lake's minute_bars.
    assert line.height == 240
    assert line["minute"][0] == "2026-12-18T09:31:00"
    assert line["minute"][119] == "2026-12-18T11:30:00"
    assert line["minute"][120] == "2026-12-18T13:01:00"
    assert line["minute"][-1] == "2026-12-18T15:00:00"
    # Steps of the running totals: they sum to the quote's 3,347,000 shares,
    # and the first holds the opening auction, as the lake's 09:31 bar does.
    assert line["volume"].sum() == 3_347_000
    first = line.row(0, named=True)
    assert first["volume"] == 139_800 and first["amount"] == 208_319_875.0
    assert first["avg_price"] == pytest.approx(1490.1279)
    assert set(line["session_date"]) == {DAY}


def test_coarser_bars_stay_inside_each_half_session():
    # The client hands bars on with a typed minute; the parser leaves it text.
    line = minutes("sh600519", "600519.SH").with_columns(pl.col("minute").str.to_datetime())
    five = merge_minutes(line, 5)
    assert five.height == 48 and five.columns == line.columns
    stamps = [str(t)[11:16] for t in five["minute"]]
    assert (stamps[0], stamps[23], stamps[24], stamps[-1]) == ("09:35", "11:30", "13:05", "15:00")
    assert five["volume"].sum() == 3_347_000
    assert five.row(0, named=True)["price"] == line.row(4, named=True)["price"]
    hour = merge_minutes(line, 60)
    assert [str(t)[11:16] for t in hour["minute"]] == ["10:30", "11:30", "14:00", "15:00"]
    assert merge_minutes(line, 1) is line
    with pytest.raises(ValueError, match="every must be one of"):
        merge_minutes(line, 7)


def test_a_beijing_line_has_no_amount_and_an_index_no_average():
    beijing = minutes("bj920002", "920002.BJ")
    assert beijing.height == 240 and beijing["volume"].sum() == 1_003_100
    assert beijing["amount"].null_count() == 240 and beijing["avg_price"].null_count() == 240
    index = minutes("sh000300", "000300.SH")
    assert index.height == 240 and index["avg_price"].null_count() == 240
    assert index["amount"].sum() == pytest.approx(365_652_698_935.6)


def test_tencent_trades_come_from_the_pages_the_summary_names():
    source = TencentQuoteSource()
    (summary,) = source.requests("ticks", ["900901.SH"], {})
    pages = source.rest(
        "ticks", summary, fixture("tencent_detail_summary_sh900901_2026-12-18.txt"), {}
    )
    assert [page.url.rsplit("p=", 1)[1] for page in pages] == ["0", "1"]
    # The summary itself holds no trades.
    assert source.parse("ticks", summary, b"", SATURDAY).height == 0
    frames = [
        source.parse(
            "ticks", page, fixture(f"tencent_detail_sh900901_p{n}_2026-12-18.txt"), SATURDAY
        )
        for n, page in enumerate(pages)
    ]
    trades = pl.concat(frames)
    assert trades.height == 121
    assert trades["volume"].sum() == 590_000
    assert trades.row(0, named=True) | {"session_date": None} == {
        "symbol": "900901.SH",
        "time": "2026-12-18T09:30:21",
        "price": 0.51,
        "volume": 700,
        "amount": 357.0,
        "side": "buy",
        "session_date": None,
    }
    assert dict(trades["side"].value_counts().rows()) == {"buy": 50, "sell": 71}


def test_the_latest_trades_need_only_the_last_pages():
    source = TencentQuoteSource()
    (summary,) = source.requests("ticks", ["600519.SH"], {})
    body = fixture("tencent_detail_summary_sh600519_2026-12-18.txt")
    assert len(source.rest("ticks", summary, body, {})) == 56
    # 100 trades span two full pages; the partial last page makes three.
    latest = source.rest("ticks", summary, body, {"last": 100})
    assert [page.url.rsplit("p=", 1)[1] for page in latest] == ["53", "54", "55"]
    assert source.rest("ticks", summary, b"", {}) == []


def test_unreadable_series_answers_fail_the_request():
    source = TencentQuoteSource()
    (line,) = source.requests("intraday", ["600519.SH"], {})
    with pytest.raises(FetchError):
        source.parse("intraday", line, b"<html>", SATURDAY)
    (summary,) = source.requests("ticks", ["600519.SH"], {})
    with pytest.raises(FetchError):
        source.rest("ticks", summary, b"<html>", {})


def test_what_each_source_offers():
    tencent_source, tdx_source = TencentQuoteSource(), TdxQuoteSource()
    assert tencent_source.covers("intraday", "920002.BJ")
    assert tencent_source.covers("intraday", "000300.SH")
    assert tencent_source.covers("ticks", "159915.SZ")
    # No trade list for Beijing codes or indices (they answer nothing).
    assert not tencent_source.covers("ticks", "920002.BJ")
    assert not tencent_source.covers("ticks", "000300.SH")
    assert not tdx_source.covers("intraday", "600519.SH")
    assert not tdx_source.covers("ticks", "920002.BJ")


def test_tdx_trades_agree_with_tencent_to_the_minute():
    source = TdxQuoteSource()
    (request,) = source.requests("ticks", ["900901.SH"], {})
    assert request.body == tick_request("900901.SH", 0).body
    body = fixture("tdx_ticks_900901_s0_2026-12-18.bin")
    trades = source.parse("ticks", request, body, Session(DAY, "closed"))
    assert trades.height == 121 and trades["volume"].sum() == 590_000
    assert trades["time"][0] == "2026-12-18T09:30:00"
    # 0 buy, 1 sell; the 15:00 closing auction (2) neutral.
    assert dict(trades["side"].value_counts().rows()) == {"buy": 50, "sell": 70, "neutral": 1}
    assert trades.row(-1, named=True)["side"] == "neutral"
    # A packet that is not full is the oldest.
    assert source.following("ticks", request, body, []) is None


def test_a_full_tdx_packet_asks_for_the_older_one():
    source = TdxQuoteSource()
    (request,) = source.requests("ticks", ["600519.SH"], {})
    full = _frame_of(TICKS_PER_PACKET)
    following = source.following("ticks", request, full, [])
    assert following is not None
    assert following.body == tick_request("600519.SH", TICKS_PER_PACKET).body


def _frame_of(count: int) -> bytes:
    """A TDX response frame holding *count* identical trades at 09:30."""
    import struct
    import zlib

    record = bytes([0x92, 0x03])  # 09:30 (570 minutes)
    record += bytes([0x01, 0x01, 0x01, 0x00, 0x00])  # price +1, 1 lot, 1 trade, buy, reserved
    body = struct.pack("<H", count) + record * count
    zipped = zlib.compress(body)
    # The frame header ends in the compressed and the plain body's sizes.
    header = tdx._HEADER.pack(0, 0, 0, len(zipped), len(body))
    return header + zipped


def test_a_client_reads_a_whole_trade_list_from_tencent():
    bodies = {
        "summary&c=sh900901": fixture("tencent_detail_summary_sh900901_2026-12-18.txt"),
        "data&c=sh900901&p=0": fixture("tencent_detail_sh900901_p0_2026-12-18.txt"),
        "data&c=sh900901&p=1": fixture("tencent_detail_sh900901_p1_2026-12-18.txt"),
    }
    sent: list[str] = []

    def transport(url, headers, timeout):
        sent.append(url)
        return Response(200, bodies[url.split("action=", 1)[1]])

    fetcher = Fetcher({tencent.SOURCE: Policy(tencent.SOURCE, attempts=1, transport=transport)})
    result = RealtimeClient(_Market(), [TencentQuoteSource()], fetcher).ticks("900901.SH")
    assert result.frame.height == 121 and len(sent) == 3
    assert result.frame["time"].is_sorted()
    assert str(result.frame.schema["time"]) == "Datetime(time_unit='us', time_zone='Asia/Shanghai')"
    assert result.receipt.precision == {"volume": {"tencent": "lot"}}
    assert tencent_series.PER_PAGE == 70


class _Market:
    timezone = "Asia/Shanghai"

    def resolve(self, queries, *, kind=None):
        return list(queries)

    def universe(self, board=None):
        return []

    def session(self, now):
        return SATURDAY

    def enrich(self, frame, session):
        return frame
