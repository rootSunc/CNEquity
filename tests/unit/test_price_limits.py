"""Limit prices as the exchanges set them; the cases are rows of ``limit_prices``' rules."""

from datetime import date

import polars as pl
import pytest

from cnequity.domain.price_limits import limit_band_expr, limit_price_exprs


def limits(symbol, day, reference, risk_warning=False):
    upper, lower = limit_price_exprs(pl.col("reference"), limit_band_expr(day))
    frame = pl.DataFrame(
        {"symbol": [symbol], "reference": [reference], "risk_warning": [risk_warning]},
        schema_overrides={"risk_warning": pl.Boolean},
    )
    return frame.select(upper.alias("up"), lower.alias("down")).row(0)


@pytest.mark.parametrize(
    "symbol,day,risk_warning,up,down",
    [
        ("600000.SH", date(2026, 12, 21), False, 11.0, 9.0),
        ("600000.SH", date(2026, 12, 21), None, 11.0, 9.0),
        # Main-board risk warning: 5% until 2026-07-06.
        ("600000.SH", date(2026, 7, 3), True, 10.5, 9.5),
        ("600000.SH", date(2026, 7, 6), True, 11.0, 9.0),
        # ChiNext: the main board's limits until 2020-08-24, then 20% for every stock.
        ("300001.SZ", date(2020, 8, 21), False, 11.0, 9.0),
        ("300001.SZ", date(2020, 8, 21), True, 10.5, 9.5),
        ("300001.SZ", date(2020, 8, 24), True, 12.0, 8.0),
        ("688001.SH", date(2019, 7, 29), True, 12.0, 8.0),
        ("920001.BJ", date(2026, 12, 21), True, 13.0, 7.0),
        # NEEQ quotes before the select tier had no limit.
        ("830001.BJ", date(2020, 7, 24), False, None, None),
    ],
)
def test_band_follows_board_date_and_risk_warning(symbol, day, risk_warning, up, down):
    assert limits(symbol, day, 10.0, risk_warning) == (up, down)


def test_rounding_to_the_cent():
    day = date(2026, 12, 21)
    assert limits("600000.SH", day, 10.05) == (11.06, 9.05)  # 11.055 and 9.045, half up
    assert limits("920001.BJ", day, 9.52) == (12.37, 6.67)  # 12.376 and 6.664, inwards
    assert limits("920001.BJ", day, 10.0) == (13.0, 7.0)


def test_a_limit_is_at_least_one_tick_away():
    assert limits("600000.SH", date(2026, 7, 3), 0.08, True) == pytest.approx((0.09, 0.07))


def test_one_expression_covers_many_sessions_as_a_date_each_does():
    days = [
        date(2019, 1, 2),
        date(2020, 7, 24),
        date(2020, 7, 27),
        date(2020, 8, 21),
        date(2020, 8, 24),
        date(2021, 11, 15),
        date(2026, 7, 3),
        date(2026, 7, 6),
    ]
    names = ["600000.SH", "000001.SZ", "300750.SZ", "688981.SH", "830799.BJ"]
    rows = pl.DataFrame(
        [
            {"symbol": name, "trade_date": day, "risk_warning": warned}
            for name in names
            for day in days
            for warned in (True, False, None)
        ]
    )

    together = rows.with_columns(band=limit_band_expr(pl.col("trade_date")))
    apart = pl.concat(
        rows.filter(pl.col("trade_date") == day).with_columns(band=limit_band_expr(day))
        for day in days
    )

    keys = ["symbol", "trade_date", "risk_warning"]
    assert together.sort(keys).equals(apart.sort(keys))
    band = {
        (r["symbol"], r["trade_date"], r["risk_warning"]): r["band"]
        for r in together.rows(named=True)
    }
    assert band["600000.SH", date(2026, 7, 3), True] == 0.05
    assert band["600000.SH", date(2026, 7, 6), True] == 0.10
    assert band["300750.SZ", date(2020, 8, 21), None] == 0.10
    assert band["300750.SZ", date(2020, 8, 24), True] == 0.20
    assert band["830799.BJ", date(2020, 7, 24), False] is None
    assert band["830799.BJ", date(2020, 7, 27), False] == 0.30
