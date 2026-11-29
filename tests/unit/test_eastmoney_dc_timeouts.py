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
