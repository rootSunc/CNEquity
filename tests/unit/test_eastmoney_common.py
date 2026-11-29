from cnequity.adapters.eastmoney.common import (
    _to_int,
)


def test_to_int_rejects_fractional_and_out_of_range_values():
    assert _to_int("12.0") == 12
    assert _to_int("12.5") is None
    assert _to_int("1e300") is None
    assert _to_int("inf") is None


def test_to_int_applies_business_bounds():
    assert _to_int(0, minimum=1) is None
    assert _to_int(3, maximum=2) is None
