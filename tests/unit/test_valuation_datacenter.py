"""valuation_metrics from RPT_VALUEANALYSIS_DET on the core source protocol."""

from __future__ import annotations

import json
from datetime import date
from urllib.parse import parse_qs, urlparse

import pytest

from cnequity.datasets.valuation_metrics import eastmoney_datacenter as vd


class _Reply:
    def __init__(self, payload: dict):
        self.status_code = 200
        self.content = json.dumps(payload).encode()


class _Client:
    def __init__(self, rows: list[dict]):
        self.rows = rows
        self.queries: list[dict] = []
        self.config = None

    def get(self, url, **kwargs):
        query = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        self.queries.append(query)
        return _Reply(
            {"success": True, "result": {"pages": 1, "count": len(self.rows), "data": self.rows}}
        )

    def close(self):
        pass


def _row(secucode: str, day: str, pe: float = 10.0) -> dict:
    return {
        "SECUCODE": secucode,
        "TRADE_DATE": f"{day} 00:00:00",
        "PE_TTM": pe,
        "PB_MRQ": 1.5,
        "PS_TTM": 2.0,
        "TOTAL_MARKET_CAP": 1e10,
        "NOTLIMITED_MARKETCAP_A": 8e9,
    }


def test_a_window_is_one_sorted_query_in_large_pages():
    client = _Client([_row("600519.SH", "2026-11-27")])
    vd.fetch_valuation_datacenter(date(2026, 11, 20), date(2026, 11, 27), client=client)

    (query,) = client.queries
    assert query["filter"] == "(TRADE_DATE>='2026-11-20')(TRADE_DATE<='2026-11-27')"
    # A security has one row per session: the date orders a code's rows.
    assert (query["sortColumns"], query["sortTypes"]) == ("SECUCODE,TRADE_DATE", "1,1")
    assert query["pageSize"] == "5000"


def test_rows_outside_the_window_or_the_a_share_universe_are_dropped():
    client = _Client(
        [  # the server's order: by code, then date
            _row("000001.SZ", "2026-11-28"),  # after the window
            _row("600519.SH", "2026-11-26"),
            _row("600519.SH", "2026-11-27"),
            _row("830799.BJ", "2026-11-27"),
            _row("900901.SH", "2026-11-27"),  # B share
        ]
    )
    df = vd.fetch_valuation_datacenter(date(2026, 11, 27), client=client)
    assert sorted(df["symbol"].to_list()) == ["600519.SH", "830799.BJ"]
    assert set(df["trade_date"].to_list()) == {date(2026, 11, 27)}
    assert df["pe_ttm"].to_list() == [10.0, 10.0]


def test_an_undated_row_is_an_error_not_a_guess():
    row = _row("600519.SH", "2026-11-27")
    row["TRADE_DATE"] = None
    with pytest.raises(RuntimeError, match="no TRADE_DATE"):
        vd.fetch_valuation_datacenter(date(2026, 11, 27), client=_Client([row]))
