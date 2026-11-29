"""``shareholder_counts`` from ``RPT_F10_EH_HOLDERNUM`` on the core protocol."""

from __future__ import annotations

from datetime import date

import pytest
from tests.eastmoney_fakes import Datacenter

from cnequity.adapters.eastmoney import shareholders as sh
from cnequity.datasets.shareholder_counts import source

WIN_START, WIN_END = date(2025, 1, 1), date(2025, 12, 31)
NOTICE = "2025-08-23 00:00:00"


def _row(code="000001.SZ", **more):
    return {
        "SECUCODE": code,
        "END_DATE": "2025-06-30 00:00:00",
        "HOLDER_TOTAL_NUM": 443583,
        "TOTAL_NUM_RATIO": -12.0341,
        "AVG_FREE_SHARES": 43747,
        "AVG_HOLD_AMT": 517077.94,
        "NOTICE_DATE": NOTICE,
        **more,
    }


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda _s: None)


def test_maps_the_concentration_inputs():
    client = Datacenter([_row()])
    row = source.fetch_shareholder_counts(WIN_START, WIN_END, client=client).row(0, named=True)
    assert row["holder_count"] == 443583
    assert row["holder_count_change_pct"] == -12.0341
    assert row["avg_float_shares"] == 43747
    assert row["avg_holding_value"] == 517077.94
    assert row["count_date"] == date(2025, 6, 30)
    assert row["announce_date"] == date(2025, 8, 23)
    assert "reportName=RPT_F10_EH_HOLDERNUM" in client.urls[0]
    assert "END_DATE>='2025-01-01'" in client.filters()[0]


def test_undated_counts_are_dropped_from_pit_data():
    client = Datacenter([_row(), _row("600000.SH", NOTICE_DATE=None)])
    df = source.fetch_shareholder_counts(WIN_START, WIN_END, client=client)
    assert df["symbol"].to_list() == ["000001.SZ"]


def test_a_daily_window_is_on_the_notice_date():
    client = Datacenter([])
    source.fetch_shareholder_counts(
        date(2025, 8, 1), date(2025, 8, 31), by=sh.NOTICE_DATE, client=client
    )
    (expr,) = client.filters()
    assert "NOTICE_DATE>='2025-08-01'" in expr and "END_DATE" not in expr


def test_valid_pages_are_kept_when_a_later_one_fails():
    page = [_row(f"{600000 + i:06d}.SH") for i in range(500)]
    progress = sh.ShareholderProgress()
    df = source.fetch_shareholder_counts(
        WIN_START, WIN_END, client=Datacenter(page, "busy", count=1000), progress=progress
    )
    assert df.height == 500
    assert progress.failed_report == source.REPORT and progress.valid_pages == 1
