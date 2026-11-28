"""Paginated snapshot fetches must fail loud, never silently truncate."""

import httpx
import pytest

from cnequity.adapters.eastmoney import clist
from cnequity.adapters.eastmoney.clist import fetch_clist_pages
from cnequity.orchestrator.outcomes import step_outcome


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def _clist_payload(codes, total):
    return {"data": {"total": total, "diff": [{"f12": c, "f13": 1} for c in codes]}}


def test_clist_raises_when_all_hosts_fail(monkeypatch):
    monkeypatch.setattr(clist.time, "sleep", lambda *_: None)

    class AllFail:
        def get(self, url, **kwargs):
            raise RuntimeError("connection reset")

    with pytest.raises(RuntimeError, match="failed on all hosts"):
        fetch_clist_pages(AllFail(), fields="f12,f13")


def test_clist_raises_on_midpagination_truncation(monkeypatch):
    monkeypatch.setattr(clist.time, "sleep", lambda *_: None)

    class FailSecondPage:
        def __init__(self):
            self.calls = 0

        def get(self, url, **kwargs):
            self.calls += 1
            # page 1 returns a full page (total forces a second page); page 2 dies.
            if "pn=2" in url or self.calls > 1:
                raise RuntimeError("read timeout on page 2")
            return _Resp(_clist_payload([f"{600000 + i}" for i in range(5000)], total=10000))

    with pytest.raises(RuntimeError, match="page 2 failed"):
        fetch_clist_pages(FailSecondPage(), fields="f12,f13", page_size=5000)


@pytest.mark.parametrize("failed_page", [1, 2])
@pytest.mark.parametrize(
    ("failure", "reason", "execution"),
    [
        (httpx.RemoteProtocolError("disconnected"), "source_transient", "completed"),
        (RuntimeError("bad computation"), "execution_error", "failed"),
    ],
)
def test_clist_pagination_keeps_failure_category(
    monkeypatch, failed_page, failure, reason, execution
):
    monkeypatch.setattr(clist.time, "sleep", lambda *_: None)
    monkeypatch.setattr(clist, "_clist_hosts", lambda _: ("https://push2.eastmoney.com",))
    calls = []

    class Client:
        def get(self, url):
            calls.append(url)
            if f"pn={failed_page}&" in url:
                raise failure
            return _Resp(_clist_payload(["600000", "600001"], total=4))

    with pytest.raises(clist.EastMoneyClistError, match=f"page {failed_page} failed") as exc:
        fetch_clist_pages(Client(), fields="f12,f13", page_size=2)

    outcome = step_outcome("failed", error=exc.value)
    assert outcome.reason_code == reason
    assert outcome.execution_status == execution
    assert exc.value.__cause__.__cause__ is failure
    if reason == "source_transient":
        assert outcome.coverage_status == "partial"
        assert len(calls) == failed_page


def test_clist_raises_on_empty_page_before_reported_total():
    class EmptySecondPage:
        def get(self, url, **kwargs):
            if "pn=1" in url:
                return _Resp(_clist_payload(["600000", "600001"], total=4))
            return _Resp(_clist_payload([], total=4))

    with pytest.raises(RuntimeError, match="empty before reported total"):
        fetch_clist_pages(EmptySecondPage(), fields="f12,f13", page_size=2)


def test_clist_raises_on_short_page_before_reported_total():
    class ShortFirstPage:
        def get(self, url, **kwargs):
            if "pn=1" in url:
                return _Resp(_clist_payload(["600000"], total=3))
            return _Resp(_clist_payload(["600001", "600002"], total=3))

    with pytest.raises(RuntimeError, match="potentially truncated result"):
        fetch_clist_pages(ShortFirstPage(), fields="f12,f13", page_size=2)


def test_clist_deduplicates_boundary_rows_before_counting_total():
    class RepeatedBoundary:
        def get(self, url, **kwargs):
            if "pn=1" in url:
                return _Resp(_clist_payload(["600000", "600001"], total=3))
            return _Resp(_clist_payload(["600001", "600002"], total=3))

    rows = fetch_clist_pages(RepeatedBoundary(), fields="f12,f13", page_size=2)

    assert [row["f12"] for row in rows] == ["600000", "600001", "600002"]


def test_clist_rejects_a_full_repeated_page_before_looping():
    class RepeatedFullPage:
        def get(self, url, **kwargs):
            return _Resp(_clist_payload(["600000", "600001"], total=4))

    with pytest.raises(RuntimeError, match="pagination did not advance"):
        fetch_clist_pages(RepeatedFullPage(), fields="f12,f13", page_size=2)


def test_clist_rejects_success_without_data_object():
    class Malformed:
        def get(self, url, **kwargs):
            return _Resp({"success": True})

    with pytest.raises(RuntimeError, match="no data object"):
        clist._fetch_clist_page(
            Malformed(),
            host="https://push2.eastmoney.com",
            fields="f12,f13",
            fs="m:1",
            page=1,
            page_size=10,
            max_retries=1,
            retry_backoff_seconds=0,
        )


def test_clist_rejects_non_list_diff():
    class Malformed:
        def get(self, url, **kwargs):
            return _Resp({"success": True, "data": {"total": 0, "diff": {}}})

    with pytest.raises(RuntimeError, match="diff is not a list"):
        clist._fetch_clist_page(
            Malformed(),
            host="https://push2.eastmoney.com",
            fields="f12,f13",
            fs="m:1",
            page=1,
            page_size=10,
            max_retries=1,
            retry_backoff_seconds=0,
        )


def test_clist_rejects_non_object_diff_rows():
    class Malformed:
        def get(self, url, **kwargs):
            return _Resp({"success": True, "data": {"total": 1, "diff": [None]}})

    with pytest.raises(RuntimeError, match="contains a non-object row"):
        clist._fetch_clist_page(
            Malformed(),
            host="https://push2.eastmoney.com",
            fields="f12,f13",
            fs="m:1",
            page=1,
            page_size=10,
            max_retries=1,
            retry_backoff_seconds=0,
        )


def test_clist_rejects_non_integer_total():
    class Malformed:
        def get(self, url, **kwargs):
            return _Resp({"success": True, "data": {"total": 1.5, "diff": []}})

    with pytest.raises(RuntimeError, match="total is not a non-negative integer"):
        clist._fetch_clist_page(
            Malformed(),
            host="https://push2.eastmoney.com",
            fields="f12,f13",
            fs="m:1",
            page=1,
            page_size=10,
            max_retries=1,
            retry_backoff_seconds=0,
        )


def test_clist_rejects_missing_total_when_rows_are_present():
    class MissingTotal:
        def get(self, url, **kwargs):
            return _Resp({"data": {"diff": [{"f12": "600519", "f13": 1}]}})

    with pytest.raises(RuntimeError, match="without a reported total"):
        clist._fetch_clist_page(
            MissingTotal(),
            host="https://push2.eastmoney.com",
            fields="f12,f13",
            fs="m:1",
            page=1,
            page_size=10,
            max_retries=1,
            retry_backoff_seconds=0,
        )
