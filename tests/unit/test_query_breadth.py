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
            "close": [100.0] * 6 + [105.0, 100.0, 80.0, 130.0, 111.0, 111.0],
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
