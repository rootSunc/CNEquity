"""One answer must explain every source's reading, or nothing is decided."""

from dataclasses import replace
from datetime import date
from decimal import Decimal as D
from itertools import permutations

import pytest

from cnequity.domain.session_rules import (
    Block,
    Observation,
    carried_factor,
    resolve_pre_close,
    resolve_print,
    resolve_session,
)

DAY = date(2025, 11, 4)


def reading(endpoint, volume, amount, *, symbol="920445.BJ", prices="12.79 13.9 12.51 13.37", **kw):
    def number(value):
        return None if value is None else D(str(value))

    return Observation(
        endpoint,
        symbol,
        DAY,
        tuple(D(p) for p in prices.split()),
        number(volume),
        number(amount),
        **kw,
    )


# 1,000,050 shares in the auction at 13 yuan, and a block of 110,000 at 9.15.
AUCTION, TURNOVER = 1_000_050, 13_000_650
BLOCK = Block(D(110_000), D("1006500"))
TOTAL, ALL_YUAN = AUCTION + 110_000, TURNOVER + 1_006_500


def beijing(sina=AUCTION):
    return [
        reading("sina", sina, None),
        reading("ths", TOTAL, ALL_YUAN),
        reading("tdx", TOTAL // 100 * 100, ALL_YUAN + 0.5),
    ]


@pytest.mark.parametrize("sina", [AUCTION, TOTAL], ids=["left out", "counted"])
def test_a_beijing_block_explains_a_source_with_or_without_it(sina):
    decision = resolve_print(beijing(sina), BLOCK)
    assert decision.value.volume == TOTAL
    assert decision.value.volume_from == "ths"


def test_the_answer_does_not_depend_on_the_order_of_the_readings():
    assert len({resolve_print(order, BLOCK) for order in permutations(beijing())}) == 1


@pytest.mark.parametrize(
    ("which", "change", "reason"),
    [
        (0, {"volume": D(AUCTION + 1)}, "sina volume unexplained"),
        (0, {"amount": D(TURNOVER + 500)}, "sina turnover unexplained"),
        (1, {"volume": D(TOTAL + 100)}, "sina volume unexplained"),
        (1, {"amount": D(ALL_YUAN + 5)}, "turnovers differ"),
        (2, {"volume": D(TOTAL // 100 * 100 + 200)}, "tdx volume unexplained"),
        (2, {"prices": tuple(map(D, "12.79 13.9 12.51 13.38".split()))}, "prices differ"),
    ],
)
def test_one_unexplained_reading_leaves_the_session_disputed(which, change, reason):
    readings = beijing()
    readings[which] = replace(readings[which], **change)
    decision = resolve_print(readings, BLOCK)
    assert decision.disputed and decision.reason == reason


def test_sources_that_agree_on_an_impossible_turnover_are_disputed():
    readings = [replace(o, amount=o.amount and o.amount * 2) for o in beijing()]
    assert resolve_print(readings, BLOCK).reason == "turnover outside the day's prices"


def test_shanghai_and_shenzhen_volumes_never_include_blocks():
    readings = [
        reading(e, 1000, 13000, symbol="600000.SH") for e in ("exchange_dayk", "baostock", "sina")
    ]
    assert resolve_print(readings).value.volume == 1000
    assert resolve_print(readings, BLOCK).disputed


def test_two_endpoints_of_one_source_are_one_witness():
    same = [reading(e, 1000, 13000, symbol="600000.SH") for e in ("ths", "ths_official")]
    assert resolve_print(same).reason == "fewer than two sources"


def test_the_szse_report_confirms_prices_but_never_a_volume():
    report = reading("szse_report", 5000, 65000, symbol="000001.SZ")
    bao = reading("baostock", 1050, 13650, symbol="000001.SZ")
    assert resolve_print([report, bao]).reason == "one source of volume"
    dayk = reading("exchange_dayk", 1050, 13650, symbol="000001.SZ")
    assert resolve_print([report, bao, dayk]).value.volume == 1050


@pytest.mark.parametrize(
    ("prices", "volume", "bao", "exchange", "kept"),
    [
        # Baostock keeps cents where the exchange rounds to the yuan.
        ("10 11 10 11", 1050, "11000.45", 11000, ("baostock", "11000.45")),
        # At a single price Baostock cut 335,387.5 short; the exchange rounded it.
        ("19.1636 19.1636 19.1636 19.1636", 17501, 335382, 335382, ("exchange_dayk", "335382")),
        ("10.5 10.5 10.5 10.5", 101, 1060, 1061, ("exchange_dayk", "1061")),
    ],
)
def test_the_most_exact_turnover_is_kept(prices, volume, bao, exchange, kept):
    readings = [
        reading("baostock", volume, bao, symbol="600000.SH", prices=prices),
        reading("exchange_dayk", volume, exchange, symbol="600000.SH", prices=prices),
    ]
    found = resolve_print(readings).value
    assert (found.amount_from, found.amount) == (kept[0], D(kept[1]))


FLAT = "9.5 9.5 9.5 9.5"


def quiet(endpoint, **kw):
    return reading(endpoint, 0, 0, symbol="000005.SZ", prices=FLAT, **kw)


def test_an_open_session_without_a_trade_is_not_a_halt():
    bao = quiet("baostock", trading=True, risk_warning=False)
    decision = resolve_session([bao, quiet("exchange_dayk")])
    assert (decision.value.state, decision.value.risk_warning) == ("no_print", False)
    assert resolve_session([bao]).reason == "one source of a zero"


def test_a_halt_needs_the_flag_and_is_not_contradicted_by_a_zero():
    halted = quiet("baostock", trading=False, risk_warning=True)
    for readings in ([halted], [halted, quiet("exchange_dayk")]):
        decision = resolve_session(readings)
        assert (decision.value.state, decision.value.risk_warning) == ("halted", True)


@pytest.mark.parametrize(
    ("readings", "reason"),
    [
        ([], "no source speaks of the session"),
        # A price with no volume says nothing about trading.
        ([replace(quiet("sina"), volume=None, amount=None)], "no source speaks of the session"),
        (
            [quiet("baostock", trading=False), reading("tdx", 100, 950, symbol="000005.SZ")],
            "a trade against no trade",
        ),
        ([quiet("baostock", trading=False), quiet("ths", trading=True)], "halted against open"),
        (
            [reading("baostock", 100, 950, symbol="000005.SZ", trading=False)],
            "baostock reports a halt and a trade",
        ),
        (
            [quiet("baostock", risk_warning=True), quiet("ths", risk_warning=False)],
            "risk warnings differ",
        ),
    ],
)
def test_contradictions_and_silence_decide_nothing(readings, reason):
    decision = resolve_session(readings)
    assert decision.disputed and decision.reason == reason


def test_readings_of_two_sessions_are_a_programming_error():
    other = replace(quiet("ths"), trade_date=date(2025, 11, 5))
    with pytest.raises(ValueError, match="different sessions"):
        resolve_session([quiet("baostock"), other])


@pytest.mark.parametrize(
    ("before", "after", "acted", "value"),
    [
        (1.25, 1.25, False, 1.25),
        (1.25, 1.25 * (1 + 1e-15), False, 1.25),
        (None, 1.0, False, 1.0),
        (None, 1.25, False, None),
        (1.25, 1.5, False, None),
        (1.25, 1.25, True, None),
        (1.25, None, False, None),
    ],
)
def test_a_factor_carries_over_only_where_nothing_happened(before, after, acted, value):
    assert carried_factor(before, after, acted=acted).value == value


@pytest.mark.parametrize(
    ("stated", "last", "acted", "value"),
    [
        (["12.9", None], "12.9", False, "12.9"),
        (["12.9", "13"], "12.9", False, None),
        (["12.9"], "13", False, None),
        (["12.9"], "12.9", True, None),
        (["12.9"], None, False, None),
        ([None], "12.9", False, None),
    ],
)
def test_a_previous_close_is_stated_and_confirmed(stated, last, acted, value):
    day = date(2025, 11, 4)
    readings = [
        Observation(e, "600000.SH", day, pre_close=None if p is None else D(p))
        for e, p in zip(("baostock", "ths"), stated, strict=False)
    ]
    found = resolve_pre_close(readings, None if last is None else D(last), acted=acted)
    assert found.value == (None if value is None else D(value))
    assert found.disputed == bool(found.reason)
