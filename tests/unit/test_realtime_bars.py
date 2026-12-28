"""``cne.bars(include_now=True)``: the lake's daily bars and the live session's, on 600519.SH's
real numbers around its 2026-12-18 ex-dividend date.

The lake stops at 12-17 here; the 12-18 quote comes live. What the stitched
row must equal is what the lake later held for 12-18: close 1516.44, hfq
factor 9.035495 (from 8.882513), and every qfq price re-anchored on it.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace

import polars as pl
import pytest

import cnequity.query as query
import cnequity.realtime.bars as bars_module
from cnequity.realtime.bars import bars
from equitylake_core.realtime import Session

D15, D16, D17, D18 = (date(2026, 12, day) for day in (15, 16, 17, 18))
#: 600519.SH in the lake, 12-15 to 12-17, and its hfq factor.
LAKE = {
    "600519.SH": [(D15, 1525.0), (D16, 1514.02), (D17, 1512.0)],
    "159915.SZ": [(D15, 2.346), (D16, 2.360), (D17, 2.383)],
    "000300.SH": [(D16, 3995.2), (D17, 3992.54)],
}
FACTOR = {"600519.SH": 8.882513, "159915.SZ": 1.0}
#: The live quotes of 12-18: 600519 went ex-dividend, its previous close 1486.4.
QUOTES = {
    "600519.SH": {"last": 1516.44, "prev_close": 1486.4, "open": 1490.0, "volume": 3_347_000},
    "159915.SZ": {"last": 2.352, "prev_close": 2.383, "open": 2.413, "volume": 3_440_809_100},
    "000300.SH": {"last": 3990.7, "prev_close": 3992.54, "open": 4008.44, "volume": 139_700_159},
}


class Market:
    def resolve(self, queries, *, kind=None):
        return [{"茅台": "600519.SH"}.get(query, query) for query in queries]

    def session(self, now):
        return Session(D18, "continuous")


class Client:
    def __init__(self, quotes=QUOTES, *, day=D18):
        self.config = object()
        self._market = Market()
        self.quotes, self.day = quotes, day

    def quote(self, symbols):
        rows = [
            {
                "symbol": symbol,
                "session_date": self.day,
                "high": quote["last"] and quote["last"] + 1,
                "low": quote["last"] and quote["last"] - 1,
                "amount": 1.0,
                "source": "tencent",
                "fetched_at": datetime(2026, 12, 18, 7, 0, tzinfo=UTC),
                **quote,
            }
            for symbol, quote in self.quotes.items()
            if symbol in symbols
        ]
        return pl.DataFrame(rows)

    def quote_with_receipt(self, symbols):
        return SimpleNamespace(frame=self.quote(symbols))


def lake_load(dataset, *, start=None, end=None, adjust=None, symbols=None, config=None):
    rows = []
    for symbol in symbols:
        history = LAKE[symbol]
        for day, close in history:
            if dataset.startswith("minute") and day != D17:
                continue
            row = {
                "symbol": symbol,
                "trade_date": day,
                "open": close,
                "high": close,
                "low": close,
                "close": close,
                "pre_close": close,
                "volume": 100,
                "amount": 1.0,
                "source": "sina",
            }
            if adjust:
                factor = FACTOR[symbol]
                if adjust == "qfq":
                    factor = 1.0
                for column in ("open", "high", "low", "close"):
                    row[f"adj_{column}"] = close * factor
                row["adj_is_exact"] = True
            if dataset.startswith("minute"):
                # Two bars of the lake's last session, the second at its close.
                for minute, price in (
                    (datetime(2026, 12, 17, 14, 59), close - 1),
                    (datetime(2026, 12, 17, 15, 0), close),
                ):
                    bar = {**row, "bar_time": minute, "frequency": "1m"}
                    for column in ("open", "high", "low", "close"):
                        bar[column] = price
                        if adjust:
                            bar[f"adj_{column}"] = price * (row["adj_close"] / close)
                    rows.append(bar)
                continue
            rows.append(row)
    return pl.DataFrame(rows)


@pytest.fixture(autouse=True)
def lake(monkeypatch):
    monkeypatch.setattr(query, "load", lake_load)


def live(frame: pl.DataFrame, symbol: str) -> dict:
    (row,) = frame.filter((pl.col("symbol") == symbol) & (pl.col("origin") == "realtime")).rows(
        named=True
    )
    return row


def test_without_include_now_it_is_the_lake():
    frame = bars(Client(), ["茅台"])
    assert frame["origin"].unique().to_list() == ["lake"]
    assert frame["trade_date"].to_list() == [D15, D16, D17]


def test_the_live_bar_is_the_quote():
    frame = bars(Client(), "600519.SH", include_now=True)
    row = live(frame, "600519.SH")
    assert frame["trade_date"].to_list() == [D15, D16, D17, D18]
    assert (row["open"], row["close"], row["pre_close"], row["volume"]) == (
        1490.0,
        1516.44,
        1486.4,
        3_347_000,
    )
    assert row["source"] == "tencent"


def test_an_ex_date_derives_the_hfq_factor_the_lake_later_held():
    row = live(bars(Client(), "600519.SH", adjust="hfq", include_now=True), "600519.SH")
    # 8.882513 x 1512.0 / 1486.4 = 9.035495, the lake's 12-18 factor.
    assert row["adj_close"] == pytest.approx(1516.44 * 9.035495, rel=1e-7)
    assert row["adj_is_exact"] is False


def test_qfq_re_anchors_the_history_on_the_live_bar():
    frame = bars(Client(), "600519.SH", adjust="qfq", include_now=True)
    by_day = dict(frame.select("trade_date", "adj_close").rows())
    assert by_day[D18] == 1516.44
    # The lake's qfq close of 12-17 once it held 12-18: the exchange's previous close.
    assert by_day[D17] == pytest.approx(1486.4)
    assert by_day[D16] == pytest.approx(1514.02 * 1486.4 / 1512.0)


def test_a_quiet_session_carries_the_factor_exactly():
    quiet = {"600519.SH": {**QUOTES["600519.SH"], "prev_close": 1512.0}}
    frame = bars(Client(quiet), "600519.SH", adjust="qfq", include_now=True)
    assert live(frame, "600519.SH")["adj_is_exact"] is True
    assert dict(frame.select("trade_date", "adj_close").rows())[D17] == pytest.approx(1512.0)
    row = live(bars(Client(quiet), "600519.SH", adjust="hfq", include_now=True), "600519.SH")
    assert row["adj_close"] == pytest.approx(1516.44 * 8.882513)


def test_a_fund_hfq_cannot_tell_a_split_from_a_distribution():
    # A quiet session (previous close = the lake's last close) carries exactly.
    row = live(bars(Client(), "159915.SZ", adjust="hfq", include_now=True), "159915.SZ")
    assert row["adj_is_exact"] is True
    # A fallen previous close: a split or a distribution, the quote cannot say.
    moved = {"159915.SZ": {**QUOTES["159915.SZ"], "prev_close": 2.300}}
    row = live(bars(Client(moved), "159915.SZ", adjust="hfq", include_now=True), "159915.SZ")
    assert row["adj_close"] == pytest.approx(2.352)  # the factor carried over
    assert row["adj_is_exact"] is False
    row = live(
        bars(Client(moved), "159915.SZ", adjust="total_return", include_now=True), "159915.SZ"
    )
    assert row["adj_close"] == pytest.approx(2.352 * 2.383 / 2.300)


def test_a_lake_behind_by_a_session_carries_the_factor_inexactly():
    # The quote is of 12-21 (Monday); the lake misses 12-18.
    late = Client(day=date(2026, 12, 21))
    row = live(bars(late, "600519.SH", adjust="hfq", include_now=True), "600519.SH")
    assert row["adj_close"] == pytest.approx(1516.44 * 8.882513)
    assert row["adj_is_exact"] is False


def test_an_index_bar_is_in_the_lakes_volume_unit_and_not_adjusted():
    frame = bars(Client(), ["000300.SH", "600519.SH"], adjust="qfq", include_now=True)
    row = live(frame, "000300.SH")
    assert row["volume"] == 1_397_001 and row["frequency"] == "1d"
    assert row["adj_close"] is None


def test_no_live_bar_when_the_lake_has_the_session_or_none_traded_or_past_end():
    assert "realtime" not in bars(Client(day=D17), "600519.SH", include_now=True)["origin"]
    untraded = {"600519.SH": {**QUOTES["600519.SH"], "last": None}}
    assert "realtime" not in bars(Client(untraded), "600519.SH", include_now=True)["origin"]
    frame = bars(Client(), "600519.SH", end="2026-12-17", include_now=True)
    assert "realtime" not in frame["origin"]


def test_bars_without_a_lake_fetch_live(monkeypatch):
    client = Client()
    client.config = None
    seen = {}

    def fake(client, symbols, **kwargs):
        seen["symbols"] = symbols
        return pl.DataFrame({"symbol": ["600519.SH"], "origin": ["live"]})

    monkeypatch.setattr("cnequity.realtime.live_bars.live_bars", fake)
    frame = bars(client, "600519.SH")
    assert seen["symbols"] == "600519.SH"
    assert frame["origin"].to_list() == ["live"]


# --- minute bars (freq="1m", include_now=True) -------------------------------


def live_minutes(client, symbols, freq, sessions):
    """What TDX gives for the session: two one-minute bars a symbol."""
    rows = []
    for symbol in symbols:
        base = QUOTES[symbol]["last"]
        for minute, price in (
            (datetime(2026, 12, 18, 9, 31), base - 2),
            (datetime(2026, 12, 18, 9, 32), base),
        ):
            rows.append(
                {
                    "symbol": symbol,
                    "trade_date": sessions[symbol],
                    "bar_time": minute,
                    "frequency": freq,
                    **dict.fromkeys(("open", "high", "low", "close"), price),
                    "volume": 100,
                    "amount": price * 100,
                    "source": "tdx_protocol",
                    "origin": "realtime",
                }
            )
    return pl.DataFrame(rows)


@pytest.fixture
def minutes(monkeypatch):
    monkeypatch.setattr(bars_module, "live_minute_bars", live_minutes)


def test_minute_bars_add_the_live_sessions_with_the_derived_factor(minutes):
    frame = bars(Client(), "600519.SH", freq="1m", adjust="hfq", include_now=True)
    assert frame["origin"].to_list() == ["lake", "lake", "realtime", "realtime"]
    now = frame.filter(pl.col("origin") == "realtime")
    assert now["close"].to_list() == [1514.44, 1516.44]
    factor = 8.882513 * 1512.0 / 1486.4  # the ex-date's derived hfq factor
    assert now["adj_close"].to_list() == pytest.approx([1514.44 * factor, 1516.44 * factor])
    assert now["adj_is_exact"].to_list() == [False, False]


def test_beijing_minute_bars_append_the_live_session(minutes, monkeypatch):
    symbol = "920002.BJ"
    monkeypatch.setitem(LAKE, symbol, [(D17, 44.0)])
    monkeypatch.setitem(QUOTES, symbol, dict(last=43.0, prev_close=44.0, open=44.0, volume=500))
    frame = bars(Client(), symbol, freq="1m", include_now=True)
    assert frame["origin"].to_list() == ["lake", "lake", "realtime", "realtime"]
    assert frame["symbol"].unique().to_list() == [symbol]
    live = frame.filter(pl.col("origin") == "realtime")
    assert live.select("open", "high", "close").row(0) == (44.0, 44.0, 41.0)


def test_minute_bars_qfq_re_anchor_the_lakes_minutes(minutes):
    frame = bars(Client(), "600519.SH", freq="1m", adjust="qfq", include_now=True)
    lake = frame.filter(pl.col("origin") == "lake")
    assert lake["adj_close"].to_list()[-1] == pytest.approx(1486.4)  # 1512 on the new anchor
    now = frame.filter(pl.col("origin") == "realtime")
    assert now["adj_close"].to_list() == pytest.approx(now["close"].to_list())


def test_minute_bars_skip_a_session_the_lake_holds_and_refuse_indices(minutes):
    frame = bars(Client(day=D17), "600519.SH", freq="5m", include_now=True)
    assert frame["origin"].unique().to_list() == ["lake"]
    with pytest.raises(ValueError, match="no minute bars of indices"):
        bars(Client(), "000300.SH", freq="1m")
    with pytest.raises(ValueError, match="freq must be"):
        bars(Client(), "600519.SH", freq="2m")


# --- MCP query_bars(include_now=True) ---------------------------------------


@pytest.fixture
def mcp(monkeypatch):
    import cnequity.mcp_server.realtime as mcp_realtime
    import cnequity.mcp_server.tools as tools

    def read(config, dataset, *, receipt_sink=None, symbols=None, profile=None, **kwargs):
        kwargs.pop("strict_universe", None)
        return lake_load(dataset, symbols=symbols, **kwargs)

    monkeypatch.setattr(tools, "_read", read)
    monkeypatch.setattr(mcp_realtime, "_client", lambda config: Client())
    return tools


def test_query_bars_appends_the_live_session(mcp):
    payload = mcp.query_bars(object(), symbols=["600519.SH"], adjust="hfq", include_now=True)
    rows = [dict(zip(payload["columns"], row, strict=True)) for row in payload["rows"]]
    assert [row["origin"] for row in rows] == ["lake"] * 3 + ["realtime"]
    assert rows[-1]["close"] == 1516.44
    assert rows[-1]["adj_close"] == pytest.approx(1516.44 * 9.035495, rel=1e-6)
    assert payload["realtime_rows"] == 1
    assert payload["origin"] == "lake"


def test_query_bars_without_include_now_has_no_realtime(mcp):
    payload = mcp.query_bars(object(), symbols=["600519.SH"])
    assert "realtime_rows" not in payload
    assert "origin" not in payload["columns"]


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"dataset": "minute_bars_15m", "symbols": ["600519.SH"]}, "minute_bars_5m only"),
        ({"symbols": ["600519.SH"], "universe": "all_a"}, "universe"),
        ({}, "needs symbols"),
    ],
)
def test_query_bars_include_now_refusals(mcp, kwargs, message):
    with pytest.raises(mcp.ToolError, match=message):
        mcp.query_bars(object(), include_now=True, **kwargs)


def test_query_bars_appends_live_minutes(mcp, minutes):
    payload = mcp.query_bars(
        object(), dataset="minute_bars", symbols=["600519.SH"], adjust="hfq", include_now=True
    )
    rows = [dict(zip(payload["columns"], row, strict=True)) for row in payload["rows"]]
    assert [row["origin"] for row in rows] == ["lake", "lake", "realtime", "realtime"]
    assert payload["realtime_rows"] == 2 and "TDX" in payload["realtime_note"]


def test_minute_bars_without_a_lake_say_what_works_instead():
    client = SimpleNamespace(config=None)
    with pytest.raises(ValueError, match="intraday"):
        bars(client, "600519", freq="5m")
