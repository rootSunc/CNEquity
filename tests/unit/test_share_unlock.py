"""share_unlock_schedule on the core source protocol.

EastMoney's datacenter rejected range comparisons on date columns once
("参数预处理错误: org.antlr.v4.runtime.InputMismatchException", code=9501), which
broke this step every run with no change on our side. Re-measured 2026-09-17 the
predicate is honoured again, so the window is asked for and the walk is kept as
the fallback — these pin both halves, and that only the documented refusal earns
the slow path.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from urllib.parse import parse_qs, urlparse

import pytest

from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
from cnequity.datasets.share_unlock_schedule import source as su


class _Reply:
    def __init__(self, payload: dict):
        self.status_code = 200
        self.content = json.dumps(payload).encode()


class _Client:
    """Answers each request with ``answer(query)``; records the queries."""

    def __init__(self, answer):
        self.answer = answer
        self.queries: list[dict] = []
        self.config = None

    def get(self, url, **kwargs):
        query = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        self.queries.append(query)
        return _Reply(self.answer(query))

    def close(self):
        pass


def _page(rows, *, pages=1, count=None):
    count = len(rows) if count is None else count
    return {"success": True, "result": {"pages": pages, "count": count, "data": rows}}


def _row(code: str, day: date, exch_suffix: str = "SH") -> dict:
    return {
        "SECURITY_CODE": code,
        "SECURITY_TYPE_CODE": "058001001",
        "SECUCODE": f"{code}.{exch_suffix}",
        "FREE_DATE": f"{day.isoformat()} 00:00:00",
        "ABLE_FREE_SHARES": 1000.0,
        "FREE_RATIO": 0.01,
        "FREE_SHARES_TYPE": "首发原股东限售股份",
        "CURRENT_FREE_SHARES": 1000.0,
    }


def test_the_window_is_asked_for_rather_than_walked():
    """A year comes back in three pages when asked for; the walk reads 2010..2035."""
    client = _Client(lambda q: _page([]))
    su.fetch_share_unlock_schedule(date(2026, 8, 7), client=client)

    (query,) = client.queries
    assert query["filter"] == "(FREE_DATE>='2026-08-07')(FREE_DATE<='2027-02-03')"
    # The code breaks ties inside a day, so a page boundary cannot drop rows.
    assert query["sortColumns"] == "FREE_DATE,SECURITY_CODE"
    assert query["sortTypes"] == "-1,1"


def test_a_refused_range_falls_back_to_walking_the_report():
    """This upstream has broken this way before; a slow answer beats none."""
    start = date(2026, 8, 7)
    full = [_row("600001", start + timedelta(days=10))] * 500
    past = [_row("600002", start + timedelta(days=1)), _row("600003", start - timedelta(days=1))]
    past += [_row("600004", start - timedelta(days=30))] * 498

    def answer(q):
        if "filter" in q:
            return {"success": False, "message": "参数预处理错误", "code": 9501}
        return _page(full if q["pageNumber"] == "1" else past, pages=60, count=30000)

    client = _Client(answer)
    df = su.fetch_share_unlock_schedule(start, client=client)

    walked = client.queries[1:]
    assert [q["pageNumber"] for q in walked] == ["1", "2"], "stops at the page that ends early"
    assert all("filter" not in q for q in walked)
    assert sorted(df["symbol"].to_list()) == ["600001.SH", "600002.SH"]


def test_an_unrelated_rejection_is_not_swallowed():
    """Only the documented refusal earns the slow path."""
    client = _Client(
        lambda q: {"success": False, "message": "FREE_RATIO返回字段不存在", "code": 9999}
    )
    with pytest.raises(EastMoneyDatacenterError, match="9999"):
        su.fetch_share_unlock_schedule(date(2026, 8, 7), client=client)
    assert len(client.queries) == 1


def test_window_is_applied_client_side():
    d = date(2026, 8, 7)
    rows = [
        _row("600001", d - timedelta(days=1)),  # before the window
        _row("600002", d),  # first day, inclusive
        _row("600003", d + timedelta(days=90)),
        _row("600004", d + timedelta(days=180)),  # last day, inclusive
        _row("600005", d + timedelta(days=181)),  # past the horizon
    ]
    df = su.fetch_share_unlock_schedule(d, horizon_days=180, client=_Client(lambda q: _page(rows)))
    assert sorted(df["symbol"].to_list()) == ["600002.SH", "600003.SH", "600004.SH"]


def test_source_ten_thousand_shares_are_normalized_to_shares():
    """Issuer notices give shares; the EastMoney report gives 万股."""
    row = _row("300338", date(2018, 5, 9), "SZ")
    row["ABLE_FREE_SHARES"] = 1050.6138
    df = su.fetch_share_unlock_schedule(date(2018, 5, 1), client=_Client(lambda q: _page([row])))
    assert df["unlock_shares"][0] == 10_506_138


def test_a_short_page_inside_the_window_is_refused():
    """Truncation is still refused when the read is not meant to stop early."""
    rows = [_row("600001", date(2026, 9, 1))]
    client = _Client(lambda q: _page(rows, pages=3, count=1001))
    with pytest.raises(EastMoneyDatacenterError, match="expected 500"):
        su.fetch_share_unlock_schedule(date(2026, 8, 7), client=client)
