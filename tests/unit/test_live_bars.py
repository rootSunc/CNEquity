"""``cne.bars()`` without a lake: fetch, cache, refuse adjust."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from cnequity.realtime.live_bars import LiveBarsUnavailable, live_bars


class Market:
    def resolve(self, queries, *, kind=None):
        return [
            {"茅台": "600519.SH", "000300.SH": "000300.SH"}.get(query, query) for query in queries
        ]


class Client:
    def __init__(self):
        self.config = None
        self._market = Market()

    def quote(self, symbols):
        return pl.DataFrame()


def _bars(symbol: str, day: date, close: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": [symbol],
            "trade_date": [day],
            "open": [close],
            "high": [close],
            "low": [close],
            "close": [close],
            "volume": [1000],
            "amount": [close * 1000],
            "source": ["tdx_protocol"],
        }
    )


def test_adjust_without_a_lake_is_refused():
    with pytest.raises(LiveBarsUnavailable, match="adjust="):
        live_bars(Client(), "600519", start="2026-12-01", adjust="hfq")


def test_live_bars_fetches_and_marks_origin(tmp_path, monkeypatch):
    monkeypatch.setenv("CNE_BARS_CACHE", str(tmp_path))
    day = date(2026, 12, 18)

    def fake_stocks(symbols, start, end, config):
        return _bars("600519.SH", day, 1516.44)

    monkeypatch.setattr("cnequity.realtime.live_bars._fetch_stocks", fake_stocks)
    frame = live_bars(Client(), "茅台", start="2026-12-18", end="2026-12-18")
    assert frame["origin"].to_list() == ["live"]
    assert frame["close"].to_list() == [1516.44]
    assert (tmp_path / "600519_SH_2026-12-18_2026-12-18.parquet").is_file()


def test_second_call_reads_the_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("CNE_BARS_CACHE", str(tmp_path))
    day = date(2026, 12, 18)
    calls = {"n": 0}

    def fake_stocks(symbols, start, end, config):
        calls["n"] += 1
        return _bars("600519.SH", day, 1516.44)

    monkeypatch.setattr("cnequity.realtime.live_bars._fetch_stocks", fake_stocks)
    live_bars(Client(), "600519.SH", start="2026-12-18", end="2026-12-18")
    live_bars(Client(), "600519.SH", start="2026-12-18", end="2026-12-18")
    assert calls["n"] == 1


def test_too_many_symbols_are_refused():
    symbols = [f"{i:06d}.SZ" for i in range(51)]
    with pytest.raises(LiveBarsUnavailable, match="at most"):
        live_bars(Client(), symbols, start="2026-12-01")
