"""A datacenter timeout: one retry right after a success, otherwise a dead route.

A blocked egress times out from its first request and must still fail at once
(``commodity_bars`` once spent 151 s a run retrying one). A live route drops a
page now and then, and one timeout must not end a six-hour sweep.
"""

from __future__ import annotations

import json

import httpx
import pytest

from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher


class _Client:
    """Plays *script*, one entry per request: ``"ok"``, ``"timeout"`` or a status code."""

    def __init__(self, script):
        self.script = list(script)
        self.events: list[str | None] = []
        self.config = None

    def get(self, url, **kwargs):
        self.events.append(kwargs.get("_request_event"))
        step = self.script.pop(0)
        if step == "timeout":
            raise httpx.ReadTimeout("The read operation timed out")
        status = 200 if step == "ok" else int(step)
        body = {"success": True, "result": {"pages": 1, "count": 1, "data": [{"SECUCODE": "a"}]}}
        return type("R", (), {"status_code": status, "content": json.dumps(body).encode()})()


@pytest.fixture(autouse=True)
def _no_pause(monkeypatch):
    monkeypatch.setattr(eastmoney_dc, "TIMEOUT_RETRY_PAUSE_SECONDS", 0.0)


def _read(client, key="k"):
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(client)})
    request = eastmoney_dc.report_request("RPT_X", "SECUCODE", key=key)
    pages, failure = eastmoney_dc.walk_kept(fetcher, request)
    return pages, failure


def test_a_timeout_after_a_success_is_asked_once_more():
    client = _Client(["ok", "timeout", "ok"])
    assert _read(client, "first")[1] is None
    pages, failure = _read(client, "second")
    assert failure is None and len(pages) == 1
    assert client.events == [None, None, "retry"]


def test_a_first_request_that_times_out_is_a_dead_route():
    client = _Client(["timeout"])
    _, failure = _read(client)
    assert isinstance(failure, eastmoney_dc.RouteDown)
    assert client.events == [None]


def test_a_second_timeout_in_a_row_is_a_dead_route():
    client = _Client(["ok", "timeout", "timeout", "timeout"])
    _read(client, "first")
    _, failure = _read(client, "second")
    assert isinstance(failure, eastmoney_dc.RouteDown)
    # The retry timed out too; the next request fails at once, without one.
    _, failure = _read(client, "third")
    assert isinstance(failure, eastmoney_dc.RouteDown)
    assert client.events == [None, None, "retry", None]


def test_a_refusal_does_not_earn_the_next_timeout_a_retry():
    client = _Client(["403", "timeout"])
    _read(client, "refused")
    _, failure = _read(client, "after")
    assert isinstance(failure, eastmoney_dc.RouteDown)
    assert client.events == [None, None]


class _Report:
    """A sorted report served two rows a page; the calls in *timeouts* time out."""

    KEYS = ["a", "a", "b", "b", "c", "c"]

    def __init__(self, timeouts):
        self.timeouts = timeouts
        self.calls = 0
        self.filters: list[str] = []
        self.config = None

    def get(self, url, **kwargs):
        from urllib.parse import parse_qs, urlparse

        self.calls += 1
        if (
            self.calls >= self.timeouts
            if isinstance(self.timeouts, int)
            else self.calls in self.timeouts
        ):
            raise httpx.ReadTimeout("The read operation timed out")
        query = {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}
        flt = query.get("filter", "")
        self.filters.append(flt)
        bound = flt.split('SECUCODE>"', 1)[1].split('"', 1)[0] if 'SECUCODE>"' in flt else ""
        rows = [{"SECUCODE": key, "N": i} for i, key in enumerate(self.KEYS) if key > bound]
        page, size = int(query["pageNumber"]), int(query["pageSize"])
        data = rows[(page - 1) * size : page * size]
        pages = -(-len(rows) // size)
        body = {"success": True, "result": {"pages": pages, "count": len(rows), "data": data}}
        return type("R", (), {"status_code": 200, "content": json.dumps(body).encode()})()


@pytest.fixture
def _no_resume_pause(monkeypatch):
    monkeypatch.setattr(eastmoney_dc, "RESUME_PAUSE_SECONDS", 0.0)


def _walk(client):
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(client)})
    return eastmoney_dc.walk_anchored(
        fetcher,
        "RPT_X",
        "SECUCODE,N",
        key="k",
        base_filter="",
        keyset_column="SECUCODE",
        page_size=2,
    )


@pytest.mark.usefixtures("_no_resume_pause")
def test_a_timeout_mid_window_resumes_after_the_last_whole_key():
    # Page 3 and its retry time out; the walk re-anchors after "a".
    client = _Report({3, 4})
    rows, _, failure = _walk(client)
    assert failure is None
    assert [row["N"] for row in rows] == [0, 1, 2, 3, 4, 5]
    assert client.filters[-1] == '(SECUCODE>"a")'


@pytest.mark.usefixtures("_no_resume_pause")
def test_a_walk_that_read_nothing_does_not_resume():
    client = _Report({1})
    rows, _, failure = _walk(client)
    assert isinstance(failure, eastmoney_dc.RouteDown)
    assert rows == [] and client.calls == 1


@pytest.mark.usefixtures("_no_resume_pause")
def test_spent_resumes_keep_every_row_read():
    client = _Report(3)  # every call from the third on times out
    rows, _, failure = _walk(client)
    assert isinstance(failure, eastmoney_dc.RouteDown)
    # Page 3 + its retry, then one request per resume.
    assert client.calls == 4 + eastmoney_dc.RESUMES
    assert [row["N"] for row in rows] == [0, 1, 2, 3]
