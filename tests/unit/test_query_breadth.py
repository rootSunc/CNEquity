"""The publisher, a read-only query and a frozen snapshot share one definition."""

from datetime import date

import polars as pl
import pytest

from cnequity import query
from cnequity.derive import market_breadth as publisher

PREV = date(2026, 12, 18)
DAY = date(2026, 12, 21)


def test_publisher_and_query_share_the_same_definition():
    assert query.compute_market_breadth is publisher.compute_market_breadth
    assert query.MARKET_BREADTH_METRICS == publisher.MARKET_BREADTH_METRICS
    assert query.market_breadth_symbols(
        iter(["920001.BJ", "510300.SH", "689009.SH", "600000.SH"])
    ) == [
        "920001.BJ",
        "600000.SH",
    ]


def inputs():
    symbols = ["600000.SH", "000001.SZ", "300001.SZ", "920001.BJ", "689009.SH", "510300.SH"]
    bars = pl.DataFrame(
        {
            "trade_date": [PREV] * 6 + [DAY] * 6,
            "symbol": symbols * 2,
            "close": [100.0] * 6 + [110.0, 100.0, 80.0, 130.0, 111.0, 111.0],
            "volume": [20] * 6 + [20, 0, 20, 20, 20, 20],
        }
    )
    status = bars.select("trade_date", "symbol").with_columns(
        status=pl.when((pl.col("symbol") == "600000.SH") & (pl.col("trade_date") == DAY))
        .then(pl.lit("st"))
        .otherwise(pl.lit("normal")),
        risk_warning=pl.lit(False),
    )
    return bars, status


def test_snapshot_matches_the_publisher_without_reading_another_session(monkeypatch):
    from cnequity.query import breadth

    bars, status = inputs()

    def read_bars(_, day):
        return bars.filter(pl.col("trade_date") == day)

    monkeypatch.setattr(breadth, "_read_bars", read_bars)
    monkeypatch.setattr(breadth, "_prev_trading_date", lambda *_: PREV)
    states = status.filter(pl.col("trade_date") == DAY)
    monkeypatch.setattr(breadth, "scan_dataset", lambda *a, **kw: states.lazy())
    expected = publisher.compute_market_breadth(None, DAY)
    monkeypatch.setattr(breadth, "scan_dataset", lambda *a, **kw: pytest.fail("unexpected scan"))
    actual = query.market_breadth_from_frames(bars, status, previous_date=PREV, trade_date=DAY)
    assert actual.equals(expected)
    assert set(actual["trade_date"]) == {DAY}
    assert dict(actual.select("metric_id", "value").iter_rows()) == {
        "advance_count": 2,
        "decline_count": 1,
        "flat_count": 0,
        "total_count": 3,
        "advance_ratio": 2 / 3,
        "limit_up_count": 2,
        "limit_down_count": 1,
    }


def test_snapshot_rejects_reversed_dates_and_unresolved_revisions():
    bars, status = inputs()
    with pytest.raises(ValueError, match="previous_date"):
        query.market_breadth_from_frames(bars, status, previous_date=DAY, trade_date=DAY)
    for left, right in ((bars.vstack(bars.head(1)), status), (bars, status.vstack(status.tail(1)))):
        with pytest.raises(ValueError, match="duplicate"):
            query.market_breadth_from_frames(left, right, previous_date=PREV, trade_date=DAY)


def test_snapshot_measures_an_ex_date_from_the_reference_price():
    # 100.00 goes ex a 50.00 dividend: 55.00 is that day's upper limit, not a 45% fall.
    bars = pl.DataFrame(
        {"trade_date": [PREV, DAY], "symbol": ["600000.SH"] * 2, "close": [100.0, 55.0]}
    )
    status = pl.DataFrame(
        {"trade_date": [DAY], "symbol": ["600000.SH"], "status": ["normal"], "risk_warning": False}
    )
    factors = pl.DataFrame(
        {
            "trade_date": [PREV, DAY],
            "symbol": ["600000.SH"] * 2,
            "adjust_type": ["hfq"] * 2,
            "factor": [3.0, 6.0],
        }
    )

    def metrics(bars, **kwargs):
        frame = query.market_breadth_from_frames(
            bars, status, previous_date=PREV, trade_date=DAY, **kwargs
        )
        return dict(frame.select("metric_id", "value").iter_rows())

    by_factor = metrics(bars, factors=factors)
    assert (by_factor["limit_up_count"], by_factor["advance_count"]) == (1, 1)
    # A published reference price needs no factor.
    assert metrics(bars.with_columns(pre_close=pl.lit(50.0))) == by_factor
    assert metrics(bars)["decline_count"] == 1
    with pytest.raises(ValueError, match="duplicate"):
        metrics(bars, factors=factors.vstack(factors.head(1)))


def test_a_close_beyond_the_limit_is_a_session_without_one():
    bars = pl.DataFrame(
        {
            "trade_date": [PREV] * 2 + [DAY] * 2,
            "symbol": ["301000.SZ", "600001.SH"] * 2,
            "close": [100.0, 5.0, 180.0, 0.4],  # a new listing, a delisting period's first day
        }
    )
    status = pl.DataFrame(schema={"trade_date": pl.Date, "symbol": pl.Utf8, "status": pl.Utf8})
    frame = query.market_breadth_from_frames(bars, status, previous_date=PREV, trade_date=DAY)
    found = dict(frame.select("metric_id", "value").iter_rows())
    assert (found["limit_up_count"], found["limit_down_count"]) == (0, 0)
    assert (found["advance_count"], found["decline_count"]) == (1, 1)


def test_a_renamed_company_is_counted_once():
    days = [date(2018, 5, 31), date(2018, 6, 1)]
    symbols = ["000043.SZ", "001914.SZ", "600519.SH"]
    bars = pl.DataFrame(
        {
            "trade_date": [days[0]] * 3 + [days[1]] * 3,
            "symbol": symbols * 2,
            "close": [8.0, 8.0, 740.0, 8.1, 8.1, 735.0],
            "volume": [100] * 6,
        }
    )
    status = bars.select("trade_date", "symbol").with_columns(
        status=pl.lit("normal"), risk_warning=pl.lit(False)
    )
    out = query.market_breadth_from_frames(bars, status, previous_date=days[0], trade_date=days[1])
    values = dict(out.select("metric_id", "value").iter_rows())
    assert (values["total_count"], values["advance_count"], values["decline_count"]) == (2, 1, 1)
