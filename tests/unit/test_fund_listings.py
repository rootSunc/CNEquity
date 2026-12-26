import io
import json
from datetime import date

import httpx
import pandas as pd
import polars as pl
import pytest

from cnequity.config import Config
from cnequity.datasets.instruments.exchange_funds import (
    parse_sse_fund_listings,
    parse_szse_fund_listings,
)
from cnequity.steps.reference import _enrich_fund_list_dates_from_exchange


def test_sse_listings_include_lof_and_reit_without_classifying_research_eligibility():
    rows = [
        {"fundCode": "501001", "fundType": "10", "listingDate": "20150925"},
        {"fundCode": "513000", "fundType": "00", "listingDate": "20260105"},
        {"fundCode": "508000", "fundType": "50", "listingDate": "20210105"},
    ]
    payload = json.dumps({"result": rows, "pageHelp": {"total": 3}}).encode()
    assert parse_sse_fund_listings(payload) == {
        "501001.SH": date(2015, 9, 25),
        "513000.SH": date(2026, 1, 5),
        "508000.SH": date(2021, 1, 5),
    }
    with pytest.raises(ValueError, match="incomplete"):
        parse_sse_fund_listings(json.dumps({"result": rows, "pageHelp": {"total": 4}}).encode())


def test_szse_listing_dates_come_from_the_fund_and_reit_directories(tmp_path):
    from cnequity.datasets.instruments import exchange_funds

    def workbook(code, kind, listed):
        stream = io.BytesIO()
        row = {"基金代码": code, "基金类别": kind, "上市日期": listed}
        pd.DataFrame([row]).to_excel(stream, index=False)
        return stream.getvalue()

    def answer(request):
        if request.url.params["CATALOGID"] == "reits_fund_list":
            return httpx.Response(200, content=workbook("180101", "不动产基金", "2021-06-21"))
        return httpx.Response(200, content=workbook("159920", "ETF", "2012-10-22"))

    with httpx.Client(transport=httpx.MockTransport(answer)) as client:
        dates, wire = exchange_funds.fetch_exchange_fund_listings(
            Config(data_root=tmp_path / "lake"), exchanges={"SZ"}, client=client
        )
    assert dates == {"159920.SZ": date(2012, 10, 22), "180101.SZ": date(2021, 6, 21)}
    assert len(wire) == 2


def test_szse_listings_include_lof_and_reject_duplicate_codes():
    rows = [
        {"基金代码": "160105", "基金类别": "LOF", "上市日期": "2004-12-20"},
        {"基金代码": "159920", "基金类别": "ETF", "上市日期": "2012-10-22"},
    ]

    def payload(values):
        stream = io.BytesIO()
        pd.DataFrame(values).to_excel(stream, index=False)
        return stream.getvalue()

    assert parse_szse_fund_listings(payload(rows)) == {
        "160105.SZ": date(2004, 12, 20),
        "159920.SZ": date(2012, 10, 22),
    }
    with pytest.raises(ValueError, match="duplicates"):
        parse_szse_fund_listings(payload(rows + rows[:1]))


def test_exchange_dates_fill_only_null_funds_and_do_not_activate_future_listings(
    tmp_path, monkeypatch
):
    cfg = Config(data_root=tmp_path / "lake")
    df = pl.DataFrame(
        {
            "symbol": ["501001.SH", "159920.SZ", "159921.SZ", "600001.SH"],
            "asset_type": ["etf", "etf", "etf", "stock"],
            "list_date": [None, date(2012, 10, 22), None, None],
        },
        schema_overrides={"list_date": pl.Date},
    )
    monkeypatch.setattr(
        "cnequity.datasets.instruments.exchange_funds.fetch_exchange_fund_listings",
        lambda *args, **kwargs: (
            {
                "501001.SH": date(2015, 9, 25),
                "159920.SZ": date(2020, 1, 1),
                "159921.SZ": date(2026, 10, 12),
                "600001.SH": date(2000, 1, 1),
            },
            [],
        ),
    )
    result, findings = _enrich_fund_list_dates_from_exchange(cfg, df, date(2026, 10, 11), "test")
    assert result["list_date"].to_list() == [date(2015, 9, 25), date(2012, 10, 22), None, None]
    assert findings == []


def _rows(root):
    """The rows of a published root, whether a directory or a catalog revision."""
    from cnequity.query.parquet_scan import scan_folder

    return scan_folder(root).collect()
