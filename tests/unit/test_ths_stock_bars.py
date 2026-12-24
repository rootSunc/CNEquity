"""同花顺 per-stock bars — the deep-history source.

What matters here is not the parsing but the two invariants that make older bars
safe to store next to the ones already in the lake: the request must be for
unadjusted prices, and a hfq series derived from raw × factor must run continuous
across the join with no phantom return.
"""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import pytest

from cnequity.datasets.daily_bars.ths import (
    _STOCK_KLINE_URL,
    _parse_stock_kline,
    fetch_stock_bars,
)


def test_url_requests_unadjusted_prices():
    """`00` is raw; `01`/`02` are 同花顺's own qfq/hfq.

    Its adjustment convention differs from Sina's by up to ~340bps on
    ex-dividend days, so storing its adjusted prices would plant a break at every
    dividend. The lake derives hfq itself, from raw.
    """
    url = _STOCK_KLINE_URL.format(code="600519", part=2015)
    assert "/00/" in url
    assert "/01/" not in url and "/02/" not in url


def test_parses_a_kline_row():
    payload = {"data": "20150105,100.10,102.50,99.80,101.20,123456,987654321.00"}
    rows = _parse_stock_kline(payload, "600519.SH")
    assert len(rows) == 1
    r = rows[0]
    assert r["symbol"] == "600519.SH"
    assert r["trade_date"] == date(2015, 1, 5)
    assert (r["open"], r["high"], r["low"], r["close"]) == (100.10, 102.50, 99.80, 101.20)
    assert r["volume"] == 123456


def test_skips_malformed_and_short_rows():
    payload = {
        "data": (
            "bad;20150105,1,2,3,4,5,6;20150106,nan,2,3,4,5,6;"
            "20150107,1,2,3,4,1e300,6;2015,1,2,3,4,5,6;;"
        )
    }
    rows = _parse_stock_kline(payload, "600519.SH")
    # Only the well-formed finite 8-digit-stamp row survives.
    assert [r["trade_date"] for r in rows] == [date(2015, 1, 5)]


def test_empty_payload_is_not_an_error():
    assert _parse_stock_kline({"data": ""}, "600519.SH") == []
    assert _parse_stock_kline({}, "600519.SH") == []


def test_missing_year_is_skipped_not_fatal(monkeypatch):
    """A year file absent means the symbol had not listed — normal for a window
    that starts before the IPO, and it must not abort the fetch."""
    from cnequity.datasets.daily_bars import ths as mod

    def fake_get(url, *, config=None, timeout=20.0):
        if "2014" in url:
            raise mod.ThsNotFoundError("404")
        return 'x({"data":"20150105,1,2,3,4,5,6"})'

    monkeypatch.setattr(mod, "_get", fake_get)
    rows = fetch_stock_bars("600519.SH", date(2014, 1, 1), date(2015, 12, 31))
    assert [r["trade_date"] for r in rows] == [date(2015, 1, 5)]


def test_transport_error_is_not_treated_as_a_missing_year(monkeypatch):
    from cnequity.datasets.daily_bars import ths as mod

    monkeypatch.setattr(mod, "_get", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("500")))
    with pytest.raises(RuntimeError, match="500"):
        fetch_stock_bars("600519.SH", date(2015, 1, 1), date(2015, 12, 31))


def test_stock_year_reused_across_windows_and_damaged_or_expired_cache_refetched(
    tmp_path, monkeypatch
):
    from cnequity.config import Config
    from cnequity.datasets.daily_bars import ths as mod

    cfg = Config(data_root=tmp_path / "lake")
    calls = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return 'cb({"data":"20150105,1,2,1,2,5,6;20150106,2,3,2,3,5,6"});'

    monkeypatch.setattr(mod, "_get", fake_get)
    windows = [(date(2015, 1, 5), date(2015, 1, 5)), (date(2015, 1, 6), date(2015, 1, 6))]
    with ThreadPoolExecutor(max_workers=2) as pool:
        got = list(
            pool.map(lambda window: fetch_stock_bars("600519.SH", *window, config=cfg), windows)
        )
    assert [rows[0]["trade_date"] for rows in got] == [window[0] for window in windows]
    assert len(calls) == 1

    path = next((cfg.meta_root / "source_cache" / "ths_year").glob("stock-*.json"))
    saved = json.loads(path.read_text())
    saved["sha256"] = "0" * 64
    path.write_text(json.dumps(saved))
    assert len(fetch_stock_bars("600519.SH", *windows[0], config=cfg)) == 1
    assert len(calls) == 2

    saved = json.loads(path.read_text())
    saved["captured_at"] = (datetime.now(timezone.utc) - timedelta(days=31)).isoformat()
    path.write_text(json.dumps(saved))
    assert len(fetch_stock_bars("600519.SH", *windows[0], config=cfg)) == 1
    assert len(calls) == 3


def test_wrong_year_and_empty_kline_are_not_cached(tmp_path, monkeypatch):
    from cnequity.config import Config
    from cnequity.datasets.daily_bars import ths as mod

    cfg = Config(data_root=tmp_path / "lake")
    payloads = [
        'cb({"data":"20140105,1,2,1,2,5,6"});',
        'cb({"data":""});',
    ]
    calls = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return payloads.pop(0)

    monkeypatch.setattr(mod, "_get", fake_get)
    window = (date(2015, 1, 1), date(2015, 12, 31))
    assert fetch_stock_bars("600519.SH", *window, config=cfg) == []
    assert fetch_stock_bars("600519.SH", *window, config=cfg) == []
    assert len(calls) == 2
    assert not list((cfg.meta_root / "source_cache" / "ths_year").glob("*.json"))


def test_cache_write_failure_keeps_valid_stock_rows_and_bad_text_refetches(tmp_path, monkeypatch):
    from cnequity.config import Config
    from cnequity.datasets.daily_bars import ths as stock_bars
    from cnequity.sources import ths_year_cache as year_cache

    cfg = Config(data_root=tmp_path / "lake")
    calls = []

    def fake_get(url, *, config=None, timeout=20.0):
        calls.append(url)
        return 'cb({"data":"20150105,1,2,1,2,5,6"});'

    monkeypatch.setattr(stock_bars, "_get", fake_get)
    write = year_cache.write_json_atomic

    def fail_write(*args, **kwargs):
        raise OSError("cache is read-only")

    monkeypatch.setattr(year_cache, "write_json_atomic", fail_write)
    window = (date(2015, 1, 5), date(2015, 1, 5))
    assert len(fetch_stock_bars("600519.SH", *window, config=cfg)) == 1
    assert not list((cfg.meta_root / "source_cache" / "ths_year").glob("*.json"))

    monkeypatch.setattr(year_cache, "write_json_atomic", write)
    assert len(fetch_stock_bars("600519.SH", *window, config=cfg)) == 1
    path = next((cfg.meta_root / "source_cache" / "ths_year").glob("stock-*.json"))
    saved = json.loads(path.read_text())
    saved["text"] = 42
    path.write_text(json.dumps(saved))
    assert len(fetch_stock_bars("600519.SH", *window, config=cfg)) == 1
    assert len(calls) == 3


def _plan(tmp_path, rows, start=date(2001, 1, 1), end=date(2015, 12, 31), symbols=None):
    """Build a history plan against a throwaway instruments table."""
    import polars as pl

    from cnequity.config import Config
    from cnequity.steps import bars as mod

    root = tmp_path / "curated" / "instruments"
    root.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(root / "part-000.parquet")
    cfg = Config(data_root=tmp_path)  # curated_root derives as data_root/curated
    syms = symbols or [r["symbol"] for r in rows]
    import cnequity.steps.bars as b

    orig = b.index_history.load_symbols
    b.index_history.load_symbols = lambda _c: syms
    try:
        return mod.index_history._history_plan(cfg, start, end)
    finally:
        b.index_history.load_symbols = orig


def test_plan_includes_etfs_and_skips_symbols_listed_after_the_window(tmp_path):
    """ETFs carry Sina hfq factors and an enriched list_date, so their deeper
    raw bars can be served as hfq; a 2016 IPO has no pre-2016 history to fetch."""
    rows = [
        {"symbol": "600519.SH", "list_date": date(2001, 8, 27), "asset_type": "stock"},
        {"symbol": "510300.SH", "list_date": date(2012, 5, 4), "asset_type": "etf"},
        {"symbol": "301000.SZ", "list_date": date(2021, 6, 1), "asset_type": "stock"},
    ]
    plan = _plan(tmp_path, rows)
    assert [s for s, _ in plan] == ["600519.SH", "510300.SH"]


def test_plan_starts_at_the_listing_year(tmp_path):
    """Fetching a symbol's pre-IPO years is thousands of empty requests."""
    rows = [
        {"symbol": "600519.SH", "list_date": date(2001, 8, 27), "asset_type": "stock"},
        {"symbol": "601969.SH", "list_date": date(2014, 6, 1), "asset_type": "stock"},
    ]
    plan = dict(_plan(tmp_path, rows))
    assert plan["600519.SH"] == date(2001, 1, 1)  # listed before the window
    assert plan["601969.SH"] == date(2014, 1, 1)  # trimmed to its listing year


def test_plan_keeps_stocks_with_unknown_listing_date(tmp_path):
    """A missing list_date must widen the window, not drop the symbol — the
    conservative direction, since the alternative silently loses real history."""
    rows = [{"symbol": "600000.SH", "list_date": None, "asset_type": "stock"}]
    plan = dict(_plan(tmp_path, rows))
    assert plan["600000.SH"] == date(2001, 1, 1)


def test_calendar_derives_sessions_from_bars_and_closes_the_rest(tmp_path):
    """Before the seed's 2016 start, bars are the only evidence of a session.

    `_is_trading_day` alone would keep every weekday, marking 春节 and 国庆
    sessions and inflating 2001-2008 to ~261 days against an actual ~243. Inside
    the bar era a date with no bar anywhere is a closed market.
    """
    import polars as pl

    from cnequity.config import Config
    from cnequity.datasets.trading_calendar.exchange_calendar import build_trading_calendar

    root = tmp_path / "curated" / "daily_bars"
    root.mkdir(parents=True)
    # Sessions around 春节 2010, which fell on 2010-02-15..19 (all weekdays).
    # The bar era must start at or before the queried window, mirroring
    # production where bars reach 2001 and the query starts later.
    sessions = [date(2010, 2, 10), date(2010, 2, 11), date(2010, 2, 12), date(2010, 2, 22)]
    pl.DataFrame({"symbol": ["600519.SH"] * len(sessions), "trade_date": sessions}).write_parquet(
        root / "part-000.parquet"
    )

    cal = build_trading_calendar(
        date(2010, 2, 10), date(2010, 2, 24), lake=Config(data_root=tmp_path)
    )
    trading = set(cal.filter(pl.col("is_trading"))["trade_date"].to_list())
    assert trading == set(sessions)
    # 春节 weekdays carry no bar, so they are closed rather than sessions —
    # which is exactly what `_is_trading_day` alone would get wrong.
    assert date(2010, 2, 17) not in trading


def test_seed_still_wins_inside_its_own_range(tmp_path):
    """A stray bar row must not flip a known holiday to a trading day."""
    import polars as pl

    from cnequity.config import Config
    from cnequity.datasets.trading_calendar.exchange_calendar import build_trading_calendar

    root = tmp_path / "curated" / "daily_bars"
    root.mkdir(parents=True)
    # 2024-10-01 is National Day: closed in the seed, but plant a bar on it.
    pl.DataFrame({"symbol": ["600519.SH"], "trade_date": [date(2024, 10, 1)]}).write_parquet(
        root / "part-000.parquet"
    )

    cal = build_trading_calendar(
        date(2024, 9, 30), date(2024, 10, 2), lake=Config(data_root=tmp_path)
    )
    row = cal.filter(pl.col("trade_date") == date(2024, 10, 1))
    assert not bool(row["is_trading"][0])


def test_zero_turnover_on_a_traded_bar_is_unknown_not_zero():
    payload = {"data": "20010102,10.0,10.5,9.8,10.2,15704,0;20010103,10.0,10.0,10.0,10.0,0,0"}
    rows = _parse_stock_kline(payload, "600215.SH")
    assert rows[0]["amount"] is None
    # A suspension keeps the lake's volume-0 / amount-0 convention.
    assert rows[1]["amount"] == 0


def test_fund_placeholders_do_not_fill_gaps_but_sub_lot_trades_do(monkeypatch):
    first, last = date(2024, 1, 2), date(2024, 1, 3)
    cached = [
        {"trade_date": first, "volume": 0, "amount": 0.0},
        {"trade_date": last, "volume": 20, "amount": 2000.0},
    ]
    monkeypatch.setattr("cnequity.datasets.daily_bars.ths.cached_year_rows", lambda *a, **k: cached)
    for fund in ("160921.SZ", "511930.SH"):
        assert fetch_stock_bars(fund, first, last) == cached[1:]
    assert fetch_stock_bars("600519.SH", first, last) == cached
