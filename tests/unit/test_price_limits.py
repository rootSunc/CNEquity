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
