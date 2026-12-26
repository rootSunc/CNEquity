"""ETF share totals: units, the money-market list, and SZSE's provisional version."""

from __future__ import annotations

import io
import json
from datetime import date

import polars as pl
import pytest

from cnequity.datasets.etf_shares import exchange as source
from cnequity.datasets.etf_shares.exchange import SSE_ETF, SSE_MONEY, EtfShares
from cnequity.orchestrator.outcomes import SourcePayloadError

DAY = date(2026, 12, 24)
NEXT = date(2026, 12, 25)


def sse(rows, *, day=DAY, total=None):
    data = [
        {"STAT_DATE": day.isoformat(), "ETF_TYPE": "单市", "SEC_CODE": code, "TOT_VOL": shares}
        for code, shares in rows
    ]
    return json.dumps({"pageHelp": {"total": len(data) if total is None else total, "data": data}})


def szse(rows):
    import pandas as pd

    out = io.BytesIO()
    columns = ["日期", "基金代码", "基金简称", "基金规模(份)"]
    pd.DataFrame([(d, c, "x", n) for d, c, n in rows], columns=columns).to_excel(out, index=False)
    return out.getvalue()


@pytest.fixture
def exchanges(monkeypatch):
    """What each list answers with, and the requests made."""
    answers = {
        SSE_ETF: sse([("510300", "8967375.95"), ("551000", "10")]),
        SSE_MONEY: sse([("511880", "125588.31")]),
        "szse": szse([(DAY.isoformat(), "159915", "20,925,835.00")]),
    }
    asked = []

    def get(config, url, *, params, referer, client):
        asked.append((params["sqlId"], params["STAT_DATE"]))
        return answers[params["sqlId"]].encode()

    def impersonated_get(config, url, *, params, **options):
        asked.append(("szse", params["txtStart"], params["txtEnd"]))
        return answers["szse"]

    monkeypatch.setattr(source.exchange_http, "get", get)
    monkeypatch.setattr(source.exchange_http, "impersonated_get", impersonated_get)
    answers["asked"] = asked
    return answers


def shares(frame: pl.DataFrame) -> dict[str, float]:
    return dict(frame.select("symbol", "total_shares").iter_rows())


def test_a_day_is_all_three_lists_in_shares(exchanges):
    frame, missing = EtfShares(None, NEXT).day(DAY)

    assert missing == []
    assert shares(frame) == {
        "159915.SZ": 20_925_835.0,
        "510300.SH": 89_673_759_500.0,
        "511880.SH": 1_255_883_100.0,
        # Not a prefix the bar universe knows; the exchange says it is an ETF.
        "551000.SH": 100_000.0,
    }
    assert frame["trade_date"].unique().to_list() == [DAY]


def test_the_day_itself_is_not_asked_about(exchanges):
    frame, missing = EtfShares(None, DAY).day(DAY)

    assert frame.is_empty() and missing == [] and exchanges["asked"] == []


def test_szses_padded_codes_hold_the_whole_day_back(exchanges):
    exchanges["szse"] = szse([(DAY.isoformat(), "159915  ", "1.00")])

    frame, missing = EtfShares(None, NEXT).day(DAY)

    assert frame.is_empty() and missing == []


def test_padding_on_an_old_day_is_only_padding(exchanges):
    exchanges["szse"] = szse([(DAY.isoformat(), "159915  ", "1.00")])

    frame, missing = EtfShares(None, date(2027, 1, 20)).day(DAY)

    assert missing == [] and shares(frame)["159915.SZ"] == 1.0


@pytest.mark.parametrize("name", [SSE_ETF, SSE_MONEY, "szse"])
def test_a_list_without_the_day_delays_it_then_leaves_it_partial(exchanges, name):
    exchanges[name] = szse([]) if name == "szse" else sse([])

    recent, waiting = EtfShares(None, NEXT).day(DAY)
    old, missing = EtfShares(None, date(2027, 1, 20)).day(DAY)

    assert recent.is_empty() and waiting == []
    assert not old.is_empty()
    assert missing == [{SSE_ETF: "sse_etf", SSE_MONEY: "sse_money"}.get(name, name)]


def test_a_list_is_asked_only_from_its_first_session(exchanges):
    day = date(2012, 6, 1)
    exchanges[SSE_ETF] = sse([("510010", "467052.44")], day=day)

    frame, missing = EtfShares(None, NEXT).day(day)

    assert missing == [] and shares(frame) == {"510010.SH": 4_670_524_400.0}
    assert exchanges["asked"] == [(SSE_ETF, "2012-06-01")]


def test_a_backfill_reads_szse_a_month_at_a_time(exchanges):
    exchanges["szse"] = szse([("2026-12-23", "159915", "1"), ("2026-12-24", "159915", "2")])
    reader = EtfShares(None, NEXT, by_month=True)

    got = []
    for day in (date(2026, 12, 23), DAY):
        exchanges[SSE_ETF] = sse([("510300", "1")], day=day)
        exchanges[SSE_MONEY] = sse([("511880", "1")], day=day)
        got.append(shares(reader.day(day)[0])["159915.SZ"])

    assert got == [1.0, 2.0]
    assert [a for a in exchanges["asked"] if a[0] == "szse"] == [
        ("szse", "2026-12-01", "2026-12-25")
    ]


@pytest.mark.parametrize(
    "answer",
    [
        "<html>",
        json.dumps({"pageHelp": None}),
        sse([("510300", "1")], total=2),
        sse([("510300", "1")], day=NEXT),
        sse([("510300", "--")]),
        sse([("510300", "nan")]),
        sse([("510300", "1"), ("510300", "1")]),
    ],
)
def test_an_sse_answer_that_is_not_the_whole_day_is_refused(exchanges, answer):
    exchanges[SSE_ETF] = answer

    with pytest.raises(SourcePayloadError):
        EtfShares(None, NEXT).day(DAY)


def test_szses_error_row_and_other_days_are_refused(exchanges):
    for rows in (
        [("查询异常，请稍后再试。", None, None)],
        [("2026-12-23", "159915", "1")],
    ):
        exchanges["szse"] = szse(rows)
        with pytest.raises(SourcePayloadError):
            EtfShares(None, NEXT).day(DAY)


def test_an_early_empty_answer_never_settles_a_day():
    from datetime import timedelta

    from cnequity.domain.datasets import DATASETS

    coverage = DATASETS["etf_shares"].coverage
    # Final from the first day the reader no longer waits, and not before.
    assert coverage.settle == timedelta(days=source.GRACE_DAYS)
    # A window's last day is owed like any other, so a backfill asks for it.
    assert coverage.lag == timedelta(0)
