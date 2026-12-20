from datetime import date

import polars as pl
import pytest

from cnequity.derive.fund_factors import fund_share_series

DAYS = [date(2026, 9, day) for day in (1, 2, 3, 4, 7)]


def _bars():
    return pl.DataFrame({"trade_date": DAYS, "close": [10.0, 10.0, 5.0, 5.0, 2.5]})


def _terms(days, *, splits=None, transfers=None, dividends=None):
    n = len(days)
    return pl.DataFrame(
        {
            "ex_date": days,
            "_split": splits or [1.0] * n,
            "_transfer": transfers or [0.0] * n,
            "_bonus": [0.0] * n,
            "_dividend": dividends or [0.0] * n,
            "_allotment": [0.0] * n,
            "_allot_cash": [0.0] * n,
        }
    )


@pytest.mark.parametrize("ratio", [2.0, 0.1])
def test_missing_split_composes_with_existing_vendor_steps(ratio):
    raw = pl.DataFrame({"trade_date": DAYS, "factor": [3.0, 3.0, 3.0, 4.5, 4.5]})
    result, events = fund_share_series(_bars(), raw, _terms([DAYS[2]], splits=[ratio]))
    assert result["factor"].to_list() == pytest.approx([3, 3, 3 * ratio, 4.5 * ratio, 4.5 * ratio])
    assert events[0]["expected_step"] == ratio


def test_cash_distribution_removes_a_vendor_step():
    raw = pl.DataFrame({"trade_date": DAYS, "factor": [1.0, 1.0, 1.0, 0.0298, 0.0298]})
    result, events = fund_share_series(_bars(), raw, _terms([DAYS[3]], dividends=[0.026]))
    assert result["factor"].to_list() == pytest.approx([1.0, 1.0, 1.0, 1.0, 1.0])
    assert events[0]["expected_step"] == 1.0
    assert events[0]["vendor_step"] == pytest.approx(0.0298)


def test_existing_split_is_not_doubled_and_cash_does_not_step():
    raw = pl.DataFrame({"trade_date": DAYS, "factor": [1, 1, 2, 2, 2]})
    result, events = fund_share_series(
        _bars(), raw, _terms([DAYS[2], DAYS[3]], splits=[2, 1], dividends=[0, 1])
    )
    assert result["factor"].to_list() == [1, 1, 2, 2, 2]
    assert events == []


@pytest.mark.parametrize("vendor_day", [1, 3])
def test_adjacent_vendor_split_moves_only_with_price_evidence(vendor_day):
    raw = pl.DataFrame(
        {"trade_date": DAYS, "factor": [1.0 if n < vendor_day else 2.0 for n in range(5)]}
    )
    result, events = fund_share_series(_bars(), raw, _terms([DAYS[2]], splits=[2]))
    assert result["factor"].to_list() == [1, 1, 2, 2, 2]
    assert events[0]["relocated_from"] == str(DAYS[vendor_day])
    result, events = fund_share_series(
        _bars().with_columns(pl.lit(10.0).alias("close")), raw, _terms([DAYS[2]], splits=[2])
    )
    assert result["factor"].to_list() == raw["factor"].to_list()
    assert "reason" in events[0]


def test_split_and_transfer_inside_halt_compose_on_resumption():
    bars = _bars().filter(pl.col("trade_date").is_in([DAYS[0], DAYS[-1]]))
    raw = pl.DataFrame({"trade_date": [DAYS[0]], "factor": [1.0]})
    result, events = fund_share_series(
        bars, raw, _terms([DAYS[2], DAYS[3]], splits=[2, 1], transfers=[0, 1])
    )
    assert result["factor"].to_list() == [1, 4]
    assert events[0]["trade_date"] == str(DAYS[-1])


def test_explicit_reference_sets_restructuring_step():
    terms = _terms([DAYS[2]], transfers=[1]).with_columns(pl.lit(4.0).alias("_reference"))
    result, _ = fund_share_series(
        _bars(), pl.DataFrame({"trade_date": [DAYS[0]], "factor": [1.0]}), terms
    )
    assert result["factor"].to_list() == [1, 1, 2.5, 2.5, 2.5]


@pytest.mark.parametrize("factor", [None, 0.0, float("nan")])
def test_invalid_vendor_levels_cannot_create_guessed_factors(factor):
    raw = pl.DataFrame(
        {"trade_date": [DAYS[0]], "factor": [factor]}, schema_overrides={"factor": pl.Float64}
    )
    with pytest.raises(ValueError, match="original vendor"):
        fund_share_series(_bars(), raw, _terms([DAYS[2]], splits=[2]))


def _rows(root):
    """The rows of a published root, whether a directory or a catalog revision."""
    from cnequity.query.parquet_scan import scan_folder

    return scan_folder(root).collect()
