from datetime import date

import polars as pl
import pytest

from cnequity.compliance.source_policy import policies_for_dataset
from cnequity.storage.repairs.turnover_units import SOURCE, split_turnover_repairs


def _bar(price, volume, amount, source):
    return pl.DataFrame(
        {
            "symbol": ["600001.SH"],
            "trade_date": [date(1992, 1, 2)],
            "open": [price],
            "high": [price],
            "low": [price],
            "close": [price],
            "volume": [volume],
            "amount": [amount],
            "source": [source],
        }
    )


def _evidence(scale=10):
    price = 7.25 * scale
    return [
        _bar(price, 12000, 87000.0, "tdx_protocol"),
        _bar(price, 12000, 87000.0, "exchange"),
        _bar(7.25, 12000, None, "tencent"),
        _bar(7.25, 12000, 87000.0, "sohu"),
    ]


@pytest.mark.parametrize("scale", [10, 100])
def test_match_face_value_and_preserve_quoted_prices(scale):
    inputs = _evidence(scale)
    out = split_turnover_repairs(*inputs)
    assert out.select("volume", "amount", "close", "source").row(0) == (
        12000 // scale,
        87000.0,
        7.25 * scale,
        SOURCE,
    )
    assert split_turnover_repairs(out, *inputs[1:]).is_empty()
    assert SOURCE in {item.name for item in policies_for_dataset("daily_bars").repair}


@pytest.mark.parametrize(
    ("frame", "field", "value"),
    [
        (1, "open", 75.0),
        (1, "amount", 85000.0),
        (1, "volume", 11900),
        (2, "volume", 12001),
        (2, "close", 7.24),
        (2, "volume", 0),
        (3, "amount", 86900.0),
        (3, "volume", 11900),
        (3, "high", None),
    ],
)
def test_contradictions_and_missing_fields_are_not_filled(frame, field, value):
    inputs = _evidence()
    inputs[frame] = inputs[frame].with_columns(pl.lit(value).alias(field))
    assert split_turnover_repairs(*inputs).is_empty()


def test_never_infer_a_price_scale_from_turnover_alone():
    assert split_turnover_repairs(*_evidence(5)).is_empty()
    inputs = _evidence()
    inputs[2] = pl.concat([inputs[2], inputs[2]])
    with pytest.raises(ValueError, match="ambiguous"):
        split_turnover_repairs(*inputs)


def test_precise_fractional_lot_and_rounded_cash():
    inputs = _evidence()
    for i, lo in enumerate((72.0, 72.0, 7.2, 7.2)):
        inputs[i] = inputs[i].with_columns(pl.lit(lo).alias("low"))
    inputs[2] = inputs[2].with_columns(pl.lit(12010).alias("volume"))
    inputs[3] = inputs[3].with_columns(pl.lit(87000.0).alias("amount"))
    out = split_turnover_repairs(*inputs)
    assert out["volume"].to_list() == [1201]
    assert out["amount"].to_list() == [87000.0]


def _coarse_evidence():
    return [
        _bar(460.4, 3000, 27000.0, "archive"),
        _bar(460.4, 3000, 27000.0, "exchange"),
        _bar(46.04, 600, None, "tencent"),
        _bar(46.04, 600, 27600.0, "sohu"),
    ]


def test_coarse_volume_requires_a_unique_share_count_supported_by_cash():
    inputs = _coarse_evidence()
    out = split_turnover_repairs(*inputs)
    assert out.select("volume", "amount").row(0) == (60, 27624.0)
    for i, lo in enumerate((440.0, 440.0, 44.0, 44.0)):
        inputs[i] = inputs[i].with_columns(pl.lit(lo).alias("low"))
    # Sixty shares still fit the low/high range, but so do 61 and 62.
    assert split_turnover_repairs(*inputs).is_empty()


@pytest.mark.parametrize(
    ("frame", "field", "value"),
    [(1, "volume", 4000), (1, "volume", 3001), (1, "amount", 27500.0), (2, "volume", 590)],
)
def test_inconsistent_coarse_volume_is_left_for_review(frame, field, value):
    inputs = _coarse_evidence()
    inputs[frame] = inputs[frame].with_columns(pl.lit(value).alias(field))
    assert split_turnover_repairs(*inputs).is_empty()
