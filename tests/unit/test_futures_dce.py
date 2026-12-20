"""DCE via Sina: history and batch quote parsing, and route selection."""

from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.datasets.derivatives import dce_sina as dce_futures
from cnequity.domain.schemas import validate_dataframe, with_provenance
from cnequity.steps import derivatives

FIXTURES = Path(__file__).parents[1] / "fixtures" / "futures"


def _history_payload() -> list[dict]:
    text = (FIXTURES / "sina_dce_M2001.txt").read_bytes().decode("gbk")
    return json.loads(re.search(r"\[.*\]", text, re.S).group(0))


def test_history_is_halved_before_2020_and_leaves_what_it_cannot_know_null():
    rows = dce_futures._history_rows("M2001", _history_payload())
    before = rows[date(2019, 12, 31)]
    after = rows[date(2020, 1, 2)]
    assert before["open_interest"] == 19722 // 2
    assert before["volume"] == 46148 // 2
    # 6463 is odd: 2020 counts are one-sided and pass through unchanged.
    assert after["open_interest"] == 6463
    assert before["amount"] is None and before["pre_settle"] is None
    assert before["symbol"] == "M2001.DCE"
    assert before["source"] == "sina"


def test_batch_quote_rows_are_dated_and_untraded_ones_have_no_prices():
    text = (FIXTURES / "sina_dce_quotes_20260924.txt").read_bytes().decode("gbk")
    frame = dce_futures.parse_quotes(text, date(2026, 9, 24))
    assert set(frame["symbol"]) == {"M2701.DCE", "I2701.DCE", "M2711.DCE"}
    m = frame.filter(pl.col("symbol") == "M2701.DCE").row(0, named=True)
    # Checked against the per-contract history for the same session.
    assert (m["settle"], m["pre_settle"], m["open_interest"], m["volume"]) == (
        3405.0,
        3414.0,
        2662957,
        1112326,
    )
    idle = frame.filter(pl.col("symbol") == "M2711.DCE").row(0, named=True)
    assert idle["close"] is None and idle["settle"] == 3350.0
    stamped = with_provenance(frame, source="sina", data_version="v1")
    assert validate_dataframe(stamped, "futures_bars").height == 3
    # A quote dated another session contributes nothing.
    assert dce_futures.parse_quotes(text, date(2026, 9, 23)).is_empty()


def test_candidates_cover_thirteen_months_of_every_product():
    codes = dce_futures.candidate_codes(date(2026, 12, 15))
    assert "M2612" in codes and "M2712" in codes and "M2801" not in codes
    assert len(codes) == 13 * len(dce_futures.PRODUCTS)


def test_dce_route_decides_the_reader_and_whether_dce_is_asked(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    cfg.futures_enabled = True
    assert "DCE" in derivatives.enabled_exchanges(cfg)
    assert derivatives.reader(cfg, "DCE").first_session("options") is None
    cfg.futures_dce_route = "official"
    assert derivatives.reader(cfg, "DCE") is derivatives.DCE_OFFICIAL
    cfg.futures_dce_route = "off"
    assert "DCE" not in derivatives.enabled_exchanges(cfg)
    # INE is published by SHFE, so asking for it enables the SHFE reader.
    cfg.futures_exchanges = ["INE"]
    assert derivatives.enabled_exchanges(cfg) == ["SHF"]


def test_a_quote_is_only_an_answer_for_its_latest_session():
    text = (FIXTURES / "sina_dce_quotes_20260924.txt").read_bytes().decode("gbk")
    stale = text.replace("连,豆粕,2026-09-24,1,,,,,,,,,0.000", "连,豆粕,2026-09-23,1,,,,,,,,,0.000")
    assert dce_futures.quote_session(stale) == date(2026, 9, 24)
    # The one contract still dated 09-23 does not make the quote 09-23's.
    assert dce_futures.parse_quotes(stale, date(2026, 9, 23)).is_empty()


def test_a_quote_holding_a_night_session_is_no_answer():
    """Sina's quote read on Saturday 2026-12-19: M2701 holds Friday night's
    trading, stamped 12-18 with no settlement; JD2701 has no night session."""
    night = (
        'var hq_str_nf_M2701="豆粕2701,230000,3100.000,3116.000,3093.000,0.000,3093.000,'
        "3101.000,3096.000,0.000,3114.000,7,3,378586.000,81146,连,豆粕,2026-12-18,0,,,,,,,,,"
        '3104.919,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0";\n'
    )
    day = (
        'var hq_str_nf_JD2701="鸡蛋2701,150348,3086.000,3110.000,3064.000,3066.000,3067.000,'
        "3068.000,3066.000,3086.000,3085.000,2,12,52377.000,27149,连,鸡蛋,2026-12-18,0,,,,,,,,,"
        '3086.992,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0,0.000,0";\n'
    )
    assert dce_futures.parse_quotes(day, date(2026, 12, 18))["settle"].to_list() == [3086.0]
    assert dce_futures.parse_quotes(night + day, date(2026, 12, 18)).is_empty()


def test_experimental_official_mapping_requires_numeric_fields_and_published_totals():
    import pytest

    from cnequity.datasets.derivatives.dce import parse_futures
    from cnequity.sources.futures_exchange import FuturesPayloadError

    # Synthetic contract fixture: validates fail-closed behavior, not the live
    # endpoint's undocumented field mapping or coverage.
    row = {
        "contractId": "m2701",
        "variety": "豆粕",
        "volumn": 10,
        "openInterest": 20,
        "turnover": 300000,
        "clearPrice": 3000,
        "lastClear": 3000,
        "open": 3000,
        "high": 3000,
        "low": 3000,
        "close": 3000,
        "diffI": 0,
    }
    total = {"variety": "总计", "volumn": 10, "openInterest": 20, "turnover": 300000}

    def payload(rows):
        return json.dumps({"data": rows}).encode()

    assert parse_futures(payload([row, total]), date(2026, 9, 24)).height == 1
    with pytest.raises(FuturesPayloadError, match="grand total"):
        parse_futures(payload([row]), date(2026, 9, 24))
    with pytest.raises(FuturesPayloadError, match="total mismatch"):
        parse_futures(payload([row, {**total, "volumn": 11}]), date(2026, 9, 24))
    with pytest.raises(FuturesPayloadError, match="numeric fields"):
        parse_futures(payload([{**row, "openInterest": None}, total]), date(2026, 9, 24))


def test_a_session_repeating_the_last_trade_reads_as_no_trade():
    """Sina's own payloads (2026-12-18). I1906 traded 479 on 2018-06-11; 06-12
    keeps its open, high, volume and position, with low 479 and the
    settlement as close. In 2018-08 it alternates its own untraded days with
    copies of the 08-20 candle. A new low and close with the settlement between
    stays a trade."""
    payload = [
        {"d": "2018-06-11", "o": "479.000", "h": "479.000", "l": "478.500", "c": "479.000", "v": "10", "p": "0", "s": "478.500"},
        {"d": "2018-06-12", "o": "479.000", "h": "479.000", "l": "479.000", "c": "478.500", "v": "10", "p": "0", "s": "478.500"},
        {"d": "2018-06-13", "o": "479.000", "h": "479.000", "l": "479.000", "c": "478.500", "v": "10", "p": "0", "s": "478.500"},
        {"d": "2018-08-20", "o": "507.000", "h": "513.000", "l": "500.000", "c": "512.500", "v": "8", "p": "8", "s": "507.500"},
        {"d": "2018-08-23", "o": "507.000", "h": "513.000", "l": "500.000", "c": "495.500", "v": "0", "p": "8", "s": "495.500"},
        {"d": "2018-08-24", "o": "507.000", "h": "513.000", "l": "500.000", "c": "495.500", "v": "8", "p": "8", "s": "495.500"},
        {"d": "2018-08-28", "o": "507.000", "h": "513.000", "l": "500.000", "c": "492.000", "v": "8", "p": "8", "s": "492.000"},
        {"d": "2023-04-21", "o": "4000.000", "h": "4000.000", "l": "3999.000", "c": "3999.000", "v": "2", "p": "49", "s": "3999.000"},
        {"d": "2023-04-24", "o": "4000.000", "h": "4000.000", "l": "3992.000", "c": "3992.000", "v": "2", "p": "49", "s": "3996.000"},
    ]  # fmt: skip
    rows = dce_futures._history_rows("I1906", payload)
    first = rows[date(2018, 6, 11)]
    assert (first["open"], first["low"], first["close"], first["volume"]) == (
        479.0,
        478.5,
        479.0,
        5,
    )
    for day, settle in (
        (date(2018, 6, 12), 478.5),
        (date(2018, 6, 13), 478.5),
        (date(2018, 8, 24), 495.5),
        (date(2018, 8, 28), 492.0),
    ):
        row = rows[day]
        assert row["volume"] == 0, day
        assert row["open"] is row["high"] is row["low"] is row["close"] is None
        # The settlement is that day's; no trade leaves the position as it was.
        assert row["settle"] == settle
    assert rows[date(2018, 8, 20)]["volume"] == 4
    assert rows[date(2023, 4, 24)]["volume"] == 2
