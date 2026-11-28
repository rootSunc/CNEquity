"""``share_structure`` from ``RPT_F10_EH_EQUITY`` on the core protocol (``sources.eastmoney_dc``)."""

from __future__ import annotations

import json
import re
from datetime import date
from types import SimpleNamespace
from urllib.parse import unquote

import pytest

from cnequity.adapters.eastmoney import shareholders as sh
from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
from cnequity.config import Config
from cnequity.datasets.share_structure import source
from cnequity.steps.http_common import verify_raw_archive
from cnequity.storage.raw_archive import begin_capture

WIN_START, WIN_END = date(2025, 1, 1), date(2025, 12, 31)
NOTICE = "2025-08-23 00:00:00"


def _row(code="000001.SZ", end="2025-06-30 00:00:00", **more):
    return {
        "SECUCODE": code,
        "END_DATE": end,
        "TOTAL_SHARES": 19405918198,
        "UNLIMITED_SHARES": 19405600653,
        "LIMITED_SHARES": 317545,
        "LISTED_A_SHARES": 19405600653,
        "FREELIQCI_SHARES": 8160481215,
        "CHANGE_REASON": "高管股份变动",
        "NOTICE_DATE": NOTICE,
        **more,
    }


class _Client:
    """A datacenter answering *pages* (row lists, or an exception/"busy" per page)."""

    def __init__(self, *pages, count=None):
        self.pages = list(pages)
        lists = [p for p in pages if isinstance(p, list)]
        self.count = count if count is not None else sum(len(p) for p in lists)
        self.urls: list[str] = []
        self.config = None

    def get(self, url):
        self.urls.append(url)
        page = int(re.search(r"pageNumber=(\d+)", url).group(1))
        answer = self.pages[page - 1] if page <= len(self.pages) else []
        if isinstance(answer, Exception):
            raise answer
        if answer == "busy":
            body = {"success": False, "message": "服务器繁忙", "code": 9999}
        elif not self.count:
            body = {"success": False, "message": "返回数据为空", "code": 9201}
        else:
            body = {
                "success": True,
                "result": {"pages": len(self.pages), "count": self.count, "data": answer},
            }
        return SimpleNamespace(status_code=200, content=json.dumps(body).encode())

    def close(self):
        return None

    def filters(self):
        return [unquote(re.search(r"filter=([^&]*)", u).group(1)) for u in self.urls]


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda _s: None)


def test_maps_the_four_share_counts():
    df = source.fetch_share_structure(WIN_START, WIN_END, client=_Client([_row()]))
    row = df.row(0, named=True)
    assert row["symbol"] == "000001.SZ"
    assert row["change_date"] == date(2025, 6, 30)
    assert row["total_shares"] == 19405918198
    assert row["float_shares"] == 19405600653
    assert row["restricted_shares"] == 317545
    assert row["float_a_shares"] == 19405600653
    # free float is not the same number as float — an index weights on this one.
    assert row["free_float_shares"] == 8160481215
    assert row["change_reason"] == "高管股份变动"
    assert row["announce_date"] == date(2025, 8, 23)


def test_is_swept_by_date_window_sorted_by_code():
    """END_DATE here is the date the share count changed, not a report period."""
    client = _Client([])
    source.fetch_share_structure(WIN_START, WIN_END, client=client)
    (expr,) = client.filters()
    assert "END_DATE>='2025-01-01'" in expr and "END_DATE<='2025-12-31'" in expr
    assert "END_DATE=2025" not in expr, "an equality filter would be the period-sweep bug"
    assert "reportName=RPT_F10_EH_EQUITY" in client.urls[0]
    assert "sortColumns=SECUCODE&sortTypes=1" in client.urls[0]


def test_can_window_on_the_announcement_date_instead():
    client = _Client([])
    source.fetch_share_structure(
        date(2025, 8, 1), date(2025, 8, 31), by=sh.NOTICE_DATE, client=client
    )
    (expr,) = client.filters()
    assert "NOTICE_DATE>='2025-08-01'" in expr
    assert "END_DATE" not in expr


def test_can_be_refreshed_for_named_securities():
    client = _Client([])
    source.fetch_share_structure(
        WIN_START, WIN_END, client=client, symbols=["603014.SH", "600601.SH"]
    )
    assert client.filters()[0].endswith('(SECUCODE in ("600601.SH","603014.SH"))')


def test_rejects_rows_outside_the_requested_window():
    client = _Client([_row(end="2024-12-31 00:00:00")])
    with pytest.raises(RuntimeError, match="END_DATE row for 2025-01-01..2025-12-31"):
        source.fetch_share_structure(WIN_START, WIN_END, client=client)


def test_walks_every_page():
    pages = [[_row(f"{600000 + i:06d}.SH") for i in range(500)], [_row("000002.SZ")]]
    df = source.fetch_share_structure(WIN_START, WIN_END, client=_Client(*pages))
    assert df.height == 501


def test_keeps_valid_pages_as_partial_positive_facts():
    page = [_row(f"{600000 + i:06d}.SH") for i in range(500)]
    client = _Client(page, "busy", count=1000)
    progress = sh.ShareholderProgress()
    frame = source.fetch_share_structure(WIN_START, WIN_END, client=client, progress=progress)
    assert frame.height == 500
    assert progress.failed_report == source.REPORT
    assert progress.valid_pages == 1
    # A busy page is asked again under the sweep's patience before it fails.
    assert len(client.urls) == 1 + source.ATTEMPTS


def test_a_failure_without_progress_or_rows_raises():
    page = [_row(f"{600000 + i:06d}.SH") for i in range(500)]
    with pytest.raises(EastMoneyDatacenterError, match="RPT_F10_EH_EQUITY"):
        source.fetch_share_structure(WIN_START, WIN_END, client=_Client(page, "busy", count=1000))
    with pytest.raises(EastMoneyDatacenterError):
        source.fetch_share_structure(
            WIN_START, WIN_END, client=_Client("busy"), progress=sh.ShareholderProgress()
        )


def test_a_dead_route_is_raised_as_it_is():
    import httpx

    from cnequity.sources.eastmoney_dc import RouteDown

    client = _Client(httpx.ConnectError("refused"))
    with pytest.raises(RouteDown):
        source.fetch_share_structure(
            WIN_START, WIN_END, client=client, progress=sh.ShareholderProgress()
        )


def test_answers_go_into_the_steps_run_capture(tmp_path):
    config = Config(data_root=tmp_path / "lake", raw_archive_datasets=["share_structure"])
    scope = "change_date:2025-01-01:2025-12-31"
    nonce = begin_capture(
        config, "share_structure", "run-1", source="eastmoney", request_scope=scope
    )
    capture = sh.ShareholderCapture("share_structure", "run-1", "eastmoney", scope, nonce)
    frame = source.fetch_share_structure(
        WIN_START, WIN_END, client=_Client([_row()]), config=config, archive_context=capture
    )
    assert frame.height == 1
    evidence = verify_raw_archive(
        config, "share_structure", "run-1", source="eastmoney", request_scope=scope
    )
    assert evidence.record_keys
