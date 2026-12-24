"""Sina batch quotes as a same-day daily bar (the daily_bars peer)."""

from datetime import date

import httpx
import pytest

from cnequity.datasets.daily_bars import sina as quotes

DAY = date(2026, 11, 24)
# Recorded from hq.sinajs.cn on 2026-11-24 after the close (bid/ask levels kept).
BODY = (
    'var hq_str_sh600519="贵州茅台,1425.000,1439.000,1460.000,1463.260,1420.000,1458.880,'
    "1460.000,4292405,6214192454.000,500,1458.880,100,1458.510,100,1458.500,100,1458.470,"
    "100,1458.110,10770,1460.000,100,1460.110,100,1460.260,100,1460.280,100,1460.500,"
    '2026-11-24,15:34:59,00,D|600|876000.00";\n'
    'var hq_str_bj920001="纬达光电,9.360,9.180,9.120,9.740,9.100,9.120,9.160,1872377,'
    "17707394.900,78,9.120,623,9.110,9488,9.100,2000,9.090,7900,9.080,4103,9.160,2957,"
    '9.170,1000,9.180,2841,9.210,17000,9.230,2026-11-24,15:30:01,00,0.0000,0.0000,0,8300000,B,T";\n'
    # Suspended: the line keeps the last session it traded.
    'var hq_str_sz000002="停牌股,0.000,8.000,8.000,0.000,0.000,0.000,0.000,0,0.000,0,0.000,'
    "0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,"
    '2026-11-20,15:00:00,00";\n'
    'var hq_str_sz999999="";\n'
)


def test_parse_keeps_the_sessions_traded_bars_in_lake_units():
    rows = quotes.parse_quote_lines(BODY, DAY)
    assert rows == [
        {
            "symbol": "600519.SH",
            "trade_date": DAY,
            "open": 1425.0,
            "high": 1463.26,
            "low": 1420.0,
            "close": 1460.0,
            "pre_close": 1439.0,
            "volume": 4292405,
            "amount": 6214192454.0,
        },
        {
            "symbol": "920001.BJ",
            "trade_date": DAY,
            "open": 9.36,
            "high": 9.74,
            "low": 9.1,
            "close": 9.12,
            "pre_close": 9.18,
            "volume": 1872377,
            "amount": 17707394.9,
        },
    ]


def test_parse_rejects_a_page_that_is_not_quotes():
    with pytest.raises(quotes.SinaQuotesError):
        quotes.parse_quote_lines("<html>Forbidden</html>", DAY)


def test_fetch_batches_codes_and_sends_the_referer(monkeypatch):
    monkeypatch.setattr(quotes, "BATCH_SIZE", 2)
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=BODY.encode("gb18030"))

    client = httpx.Client(transport=httpx.MockTransport(handler))
    frame = quotes.fetch_daily_bars_sina_quotes(
        DAY, ["600519.SH", "920001.BJ", "000002.SZ"], client=client
    )
    assert [r.url.path.rsplit("=", 1)[-1] for r in seen] == ["bj920001,sh600519", "sz000002"]
    assert all(r.headers["Referer"] == "https://finance.sina.com.cn/" for r in seen)
    # The fake answers every batch with the same body, so rows repeat per batch.
    assert set(frame["symbol"]) == {"600519.SH", "920001.BJ"}
    assert frame.schema["volume"].is_integer()
