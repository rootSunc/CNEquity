"""Realtime options: Sina's lines, the expiry rules, symbols, a chain and its Greeks."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.option_expiry import option_expiry
from cnequity.realtime.chains import SCHEMA, OptionChains, expiry_month
from cnequity.realtime.options import (
    OptionMarket,
    SinaOptionSource,
    is_option,
    option_session,
    quote_rows,
    sina_code,
)
from cnequity.sources import sina
from equitylake_core.realtime import RealtimeUnavailable, Session, UnknownSymbol
from equitylake_core.source import Fetcher, Policy, Response

#: Recorded Saturday 2026-12-26: Friday's day session, and its night for night products.
BODY = (
    Path(__file__).parents[1] / "fixtures" / "realtime" / "sina_option_quotes_2026-12-26_closed.txt"
).read_bytes()
SATURDAY = datetime(2026, 12, 26, 20, 0, tzinfo=SHANGHAI_TZ)
FRIDAY, MONDAY = date(2026, 12, 25), date(2026, 12, 28)
STRIKES = range(3700, 4150, 50)


def market(now: datetime = SATURDAY) -> OptionMarket:
    return OptionMarket(lambda key: [], clock=lambda: now)


@pytest.mark.parametrize(
    ("series", "expected"),
    [
        # As option_contracts has them (2026-12-26), one or two of each rule.
        (("SHF", "CU", 2027, 2), "2027-01-25"),
        (("SHF", "FU", 2026, 8), "2026-07-20"),
        (("INE", "LU", 2027, 1), "2026-12-18"),
        (("GFE", "LC", 2027, 3), "2027-02-15"),
        (("CZC", "SR", 2027, 3), "2027-02-03"),
        (("CZC", "AP", 2026, 3), "2026-01-28"),
        (("CFE", "IO", 2027, 1), "2027-01-15"),
        (("CFE", "IO", 2026, 2), "2026-02-24"),  # the third Friday was a holiday
        (("SH", "", 2027, 1), "2027-01-27"),
        # DCE: the last day the 2701 series traded.
        (("DCE", "M", 2027, 1), "2026-12-16"),
        # Rules not known, and a year without a holiday notice.
        (("CZC", "SO", 2027, 5), None),
        (("CZC", "CJ", 2027, 12), None),
        (("SHF", "CU", 2028, 3), None),
    ],
)
def test_expiries_follow_the_exchanges(series, expected):
    found = option_expiry(*series)
    assert (found and found.isoformat()) == expected


@pytest.mark.parametrize(
    ("typed", "symbol", "code"),
    [
        ("io2701c3900", "IO2701C3900.CFE", "P_OP_io2701C3900"),
        ("m2705-C-3000", "M2705C3000.DCE", "P_OP_m2705C3000"),
        ("SR705C5400", "SR2705C5400.CZC", "P_OP_sr2705C5400"),
        ("cu2702P98000.SHFE", "CU2702P98000.SHF", "P_OP_cu2702P98000"),
        ("10012880", "10012880.SH", "CON_OP_10012880"),
        ("90008589.SZ", "90008589.SZ", "CON_OP_90008589"),
    ],
)
def test_any_spelling_resolves(typed, symbol, code):
    assert is_option(typed)
    assert market().resolve([typed]) == [symbol]
    assert sina_code(symbol) == code


def test_what_is_not_an_option_is_refused():
    assert not any(map(is_option, ("rb2705", "600519", "IO2701", "XX2701C100", "20012880")))
    for typed in ("rb2705", "XX2701C100", "IO2713C3900"):
        with pytest.raises(UnknownSymbol):
            market().resolve([typed])
    with pytest.raises(UnknownSymbol) as wrong:
        market().resolve(["10012880.SZ"])
    assert wrong.value.candidates == ("10012880.SH",) or list(wrong.value.candidates) == [
        "10012880.SH"
    ]


def fetcher(sent: list[str] | None = None, *, lists: dict | None = None) -> Fetcher:
    """Answers quotes from the recording, lists from the strikes recorded."""
    recorded = {
        line.split(b"=", 1)[0].removeprefix(b"var hq_str_").decode(): line
        for line in BODY.splitlines()
    }

    def transport(url, headers, timeout, payload=None):
        if sent is not None:
            sent.append(url)
        if "getOptionData" in url:
            series = url.rsplit("=", 1)[1]
            sides = (lists or {}).get(series, {})
            answer = {
                side: [["1", "2", f"{series}{letter}{strike}"] for strike in sides.get(letter, ())]
                for side, letter in (("up", "C"), ("down", "P"))
            }
            return Response(200, json.dumps({"result": {"data": answer}}).encode())
        out = []
        for code in url.rsplit("=", 1)[1].split(","):
            if code.startswith("OP_UP_5103002701"):
                out.append(f'var hq_str_{code}="CON_OP_10012880,";'.encode())
            elif code.startswith("OP_DOWN_5103002701"):
                out.append(f'var hq_str_{code}="CON_OP_10012889,";'.encode())
            else:
                out.append(recorded.get(code, f'var hq_str_{code}="";'.encode()))
        return Response(200, b"\n".join(out))

    return Fetcher({sina.SOURCE: Policy(sina.SOURCE, attempts=1, transport=transport)})


class Underlying:
    """A quoting client that knows one price."""

    def __init__(self, last: float | None, day: date):
        self.last, self.day = last, day

    def quote(self, symbol):
        if self.last is None:
            raise RealtimeUnavailable("down")
        row = pl.DataFrame({"symbol": [symbol], "last": [self.last], "session_date": [self.day]})
        return type("Result", (), {"frame": row})


def chains(*, stock=(3885.0, FRIDAY), future=(100000.0, MONDAY), config=None, **options):
    return OptionChains(
        fetcher(**options),
        config,
        futures=lambda: Underlying(*future),  # type: ignore[arg-type,return-value]
        stocks=Underlying(*stock),  # type: ignore[arg-type]
        clock=lambda: SATURDAY,
    )


def test_lines_read_as_the_lake_counts():
    rows = {
        row["symbol"]: row
        for row in chains()
        .quote(
            ["io2701C3900", "cu2702C104000", "sr2705C5400", "10012880", "lc2703C138000"],
            depth=True,
        )
        .frame.iter_rows(named=True)
    }
    io = rows["IO2701C3900.CFE"]
    assert (io["last"], io["prev_close"], io["volume"], io["open_interest"]) == (
        50.2,
        62.4,
        4826,
        3334,
    )
    assert io["pct_change"] == pytest.approx(-19.551, abs=1e-3)  # what Sina's own field says
    assert io["amount"] == pytest.approx(281722.4 * 100)
    assert (io["underlying_symbol"], io["expiry_date"]) == ("000300.SH", date(2027, 1, 15))
    # Monday's trading day so far: points × lots × 5 t, and option_bars' settlement of Friday.
    cu = rows["CU2702C104000.SHF"]
    assert (cu["amount"], cu["open_interest"], cu["pre_settle"]) == (604640.0, 720, 80.0)
    assert rows["SR2705C5400.CZC"]["amount"] == pytest.approx(64740.0)
    etf = rows["10012880.SH"]
    assert (etf["strike"], etf["option_type"], etf["multiplier"]) == (3.9, "C", 10000.0)
    assert (etf["underlying_symbol"], etf["amount"]) == ("510300.SH", 18458058.0)
    assert [etf[f"ask{n}"] for n in range(1, 6)] == [0.1103, 0.1107, 0.1109, 0.1111, 0.1115]
    assert [etf[f"bid{n}"] for n in range(1, 6)] == [0.1101, 0.11, 0.1099, 0.1095, 0.1093]


def test_a_row_is_judged_by_its_own_products_day():
    result = chains().quote(["io2701C3900", "sr2705C5400", "lc2703C138000", "cu2702C75000"])
    rows = {row["symbol"]: row for row in result.frame.iter_rows(named=True)}
    # Friday's night has opened Monday's trading day for sugar, not for the index.
    assert rows["SR2705C5400.CZC"]["session_date"] == MONDAY
    assert rows["IO2701C3900.CFE"]["session_date"] == FRIDAY
    assert not rows["SR2705C5400.CZC"]["is_stale"] and not rows["IO2701C3900.CFE"]["is_stale"]
    # A strike that last traded in October keeps that day.
    old = rows["LC2703C138000.GFE"]
    assert old["is_stale"] and old["session_date"] == date(2026, 10, 12)
    # One that never did has no line.
    assert list(result.receipt.missing) == ["CU2702C75000.SHF"]
    assert option_session("IO", datetime(2026, 12, 25, 9, 10, tzinfo=SHANGHAI_TZ)).state != (
        option_session("CU", datetime(2026, 12, 25, 9, 10, tzinfo=SHANGHAI_TZ)).state
    )


def test_an_index_chain_prices_off_put_call_parity():
    sent: list[str] = []
    made = chains(sent=sent, lists={"io2701": {"C": STRIKES, "P": STRIKES}})
    result = made.chain("000300")
    frame = result.frame
    assert frame.columns == list(SCHEMA)
    assert frame.height == 2 * len(STRIKES)
    assert frame.select("strike", "option_type").rows()[:3] == [
        (3700.0, "C"),
        (3700.0, "P"),
        (3750.0, "C"),
    ]
    assert frame["underlying_last"].unique().to_list() == [3885.0]
    assert set(frame["forward_source"]) == {"parity"}
    # The lake's forward for the day's settlements is 3890.55.
    assert frame["forward"][0] == pytest.approx(3890.55, abs=0.5)
    near = frame.filter(pl.col("strike") == 3900)
    assert set(near["mark_basis"]) == {"mid"} and set(near["greeks_status"]) == {"ok"}
    # option_greeks has 0.1471 and 0.1481 at the settlements.
    assert near["iv"].to_list() == pytest.approx([0.147, 0.147], abs=0.002)
    assert near["delta"][0] - near["delta"][1] == pytest.approx(1.0, abs=0.01)
    assert result.receipt.kind == "option_chain"
    assert result.receipt.session == Session(FRIDAY, "non_trading_day")
    # Asked again at once, nothing is fetched: the list and the board are kept.
    before = len(sent)
    made.chain("IO", "2027-01")
    assert len(sent) == before


def test_a_commodity_chain_prices_off_its_future():
    lists = {"cu2702": {"C": [98000, 104000, 75000], "P": [98000]}}
    result = chains(lists=lists).chain("cu2702")
    rows = {row["symbol"]: row for row in result.frame.iter_rows(named=True)}
    row = rows["CU2702C98000.SHF"]
    assert (row["forward"], row["forward_source"], row["model"]) == (100000.0, "future_last", "baw")
    status = dict(result.frame.select("symbol", "greeks_status").rows())
    # The put is quoted 4,478 by 5,292 at 98,000 against 100,000: worth something out of the money.
    assert status["CU2702P98000.SHF"] == "ok"
    # The call's 508 is less than the 2,000 it would be worth exercised at this made-up price.
    assert status["CU2702C98000.SHF"] == "below_intrinsic"
    assert result.receipt.missing == {}
    assert any(note.startswith("1 of 4 strikes have no quote") for note in result.receipt.warnings)


def test_an_old_trade_is_not_priced_against_todays_future():
    result = chains(lists={"lc2703": {"C": [138000]}}, future=(84780.0, FRIDAY)).chain("lc2703")
    (row,) = result.frame.iter_rows(named=True)
    assert row["is_stale"] and row["last"] == 2980.0  # traded in October
    assert (row["mark"], row["iv"], row["greeks_status"]) == (None, None, "no_price")
    assert any("no strike has traded on 2026-12-25" in n for n in result.receipt.warnings)


def test_an_underlying_that_does_not_answer_leaves_the_quotes():
    lists = {"cu2702": {"C": [98000], "P": [98000]}}
    for future, said in (((None, MONDAY), "no quote"), ((100000.0, FRIDAY), "last quoted on")):
        result = chains(lists=lists, future=future).chain("cu2702")
        assert set(result.frame["greeks_status"]) == {"no_underlying"}
        assert result.frame["last"].null_count() == 0
        assert any(said in note for note in result.receipt.warnings)


def test_an_etf_chain_takes_the_nearest_listed_month():
    frame = chains(stock=(3.978, FRIDAY)).chain("510300").frame
    assert frame["symbol"].to_list() == ["10012880.SH", "10012889.SH"]
    assert set(frame["expiry_date"]) == {date(2027, 1, 27)}
    assert frame["iv"].null_count() == 0


def test_a_series_is_named_plainly_or_refused():
    made = chains()
    assert [one.yymm for one in made.series("IO", "all")] == [
        "2701", "2702", "2703", "2706", "2709", "2712",
    ]  # fmt: skip
    assert made.series("io2703")[0].underlying == "000300.SH"
    assert made.series("SR703")[0].key == "SR2703.CZC"
    for underlying, expiry, said in (
        ("cu", None, "cu2705"),
        ("600519", None, "no options are listed"),
        ("wr2705", None, "no options are listed"),
        ("cu2702", "2702", "one series already"),
        ("io2701", "2702", "names its expiry already"),
        ("IO", "2708", "expire in 2708"),
        ("cu2709", None, "no options are listed"),
    ):
        with pytest.raises(ValueError, match=said):
            made.chain(underlying, expiry)


def test_expiry_months_in_any_spelling():
    for text in ("2701", "202701", "2027-01", "2027-01-15", date(2027, 1, 15)):
        assert expiry_month(text) == "2701"
    with pytest.raises(ValueError, match="expiry must be"):
        expiry_month("next")


def test_an_unreadable_answer_fails():
    source = SinaOptionSource()
    (request,) = source.requests("quote", ["IO2701C3900.CFE"], {})
    with pytest.raises(Exception, match="unexpected Sina option line"):
        source.parse("quote", request, b"<html>", Session(FRIDAY, "closed"))


def test_the_lake_gives_the_expiry_the_rules_do_not(monkeypatch):
    made = chains()
    known = pl.DataFrame(
        {
            "symbol": ["SO2705C10000.CZC"],
            "expiry_date": [date(2027, 4, 20)],
            "dates_basis": ["exchange"],
        }
    )
    monkeypatch.setattr(made, "_load", lambda dataset, **_: known)
    quotes = pl.DataFrame(
        {"symbol": ["SO2705C10000.CZC", "SO2705P10000.CZC"], "expiry_date": [None, None]},
        schema={"symbol": pl.Utf8, "expiry_date": pl.Date},
    )
    assert made._with_lake_expiries(quotes)["expiry_date"].to_list() == [date(2027, 4, 20), None]


def test_a_line_cut_short_is_no_quote():
    line = next(raw for raw in BODY.decode("gb18030").splitlines() if "CON_OP_10012880" in raw)
    short = ",".join(line.split(",")[:46]) + '";'
    assert quote_rows(short, {"CON_OP_10012880": "10012880.SH"}) == []
    assert len(quote_rows(line, {"CON_OP_10012880": "10012880.SH"})) == 1
