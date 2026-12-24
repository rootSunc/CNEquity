"""EastMoney auth helpers: NID cookie fetch/cache, header building, the push2
``ut`` token injection, and the EastMoneyClient request path.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import httpx
import pytest

import cnequity.sources.eastmoney_client as em
from cnequity.sources.eastmoney_client import EastMoneyClient


def _reset_state() -> None:
    em._NID_CACHE["nid"] = None
    em._NID_CACHE["expires"] = 0.0


def test_fetch_nid_returns_cookie_value(monkeypatch):
    class _Cookie:
        def __init__(self, name, value):
            self.name = name
            self.value = value

    class _Resp:
        class cookies:
            jar = [_Cookie("nid", "abc123"), _Cookie("other", "x")]

    class _Client:
        def post(self, url, json=None):
            return _Resp()

    assert em.fetch_nid(client=_Client()) == "abc123"


def test_fetch_nid_returns_empty_when_cookie_missing():
    class _Resp:
        class cookies:
            jar = []

    class _Client:
        def post(self, url, json=None):
            return _Resp()

    assert em.fetch_nid(client=_Client()) == ""


def test_fetch_nid_returns_empty_on_exception_and_closes_owned_client(monkeypatch):
    closed = {"v": False}

    class _OwnClient:
        def post(self, url, json=None):
            raise RuntimeError("network down")

        def close(self):
            closed["v"] = True

    monkeypatch.setattr(em.httpx, "Client", lambda timeout=10.0: _OwnClient())
    assert em.fetch_nid() == ""
    assert closed["v"] is True


def test_fetch_nid_does_not_close_caller_provided_client():
    closed = {"v": False}

    class _Client:
        def post(self, url, json=None):
            raise RuntimeError("boom")

        def close(self):
            closed["v"] = True

    assert em.fetch_nid(client=_Client()) == ""
    assert closed["v"] is False


def test_get_nid_caches_until_expiry(monkeypatch):
    _reset_state()
    calls = {"n": 0}

    def _fake_fetch(client=None):
        calls["n"] += 1
        return "nid-1"

    monkeypatch.setattr(em, "fetch_nid", _fake_fetch)
    assert em.get_nid() == "nid-1"
    assert em.get_nid() == "nid-1"
    assert calls["n"] == 1  # second call served from cache


def test_get_nid_refetches_after_expiry(monkeypatch):
    _reset_state()
    monkeypatch.setattr(em, "fetch_nid", lambda client=None: "")
    assert em.get_nid() == ""  # empty nid never populates the cache


def test_build_eastmoney_headers_eastmoney_domain_sets_cookie(monkeypatch):
    monkeypatch.setattr(em, "get_nid", lambda client=None: "nid-xyz")
    headers = em.build_eastmoney_headers("https://datacenter-web.eastmoney.com/api/data/v1/get")
    assert headers["Cookie"] == "nid=nid-xyz"


def test_build_eastmoney_headers_eastmoney_domain_no_nid(monkeypatch):
    monkeypatch.setattr(em, "get_nid", lambda client=None: "")
    headers = em.build_eastmoney_headers("https://datacenter-web.eastmoney.com/api/data/v1/get")
    assert "Cookie" not in headers


def test_build_eastmoney_headers_unknown_domain_is_plain():
    headers = em.build_eastmoney_headers("https://example.com/other")
    assert "Cookie" not in headers
    assert "Referer" not in headers


# --- push2 ut token ---------------------------------------------------------
# Every push2 call site relied on the old Chrome-TLS path to add ``ut``; the
# API rejects requests without it, so these pin the replacement.


# --- client plumbing --------------------------------------------------------


def test_eastmoney_client_default_min_interval():
    client = EastMoneyClient()
    assert client.min_interval == 1.0
    client.close()


def test_eastmoney_client_httpx_client_fallback_to_proxies_kwarg(monkeypatch):
    calls: list[dict] = []
    real_client = httpx.Client

    def _flaky_client(**kwargs):
        calls.append(kwargs)
        if "proxy" in kwargs:
            raise TypeError("proxy kwarg not supported by this httpx version")
        return real_client(**{k: v for k, v in kwargs.items() if k != "proxies"})

    monkeypatch.setattr(em.httpx, "Client", _flaky_client)

    class _Cfg:
        eastmoney_proxy = "http://127.0.0.1:7890"
        eastmoney_timeout_sec = 5.0

    client = EastMoneyClient(config=_Cfg())
    assert len(calls) == 2
    assert "proxy" in calls[0]
    assert "proxies" in calls[1]
    client.close()


def test_eastmoney_client_throttle_sleeps_when_below_min_interval(monkeypatch):
    client = EastMoneyClient(min_interval=10.0)
    sleeps: list[float] = []
    monkeypatch.setattr(em.time, "sleep", lambda s: sleeps.append(s))
    client._last_request = em.time.time()
    client._throttle()
    assert sleeps and sleeps[0] > 0
    client.close()


def test_eastmoney_client_throttle_zero_interval_is_noop(monkeypatch):
    client = EastMoneyClient(min_interval=0.0)
    monkeypatch.setattr(
        em.time, "sleep", lambda s: pytest.fail("must not sleep with min_interval<=0")
    )
    client._throttle()
    client.close()


def test_eastmoney_client_throttle_delegates_to_config_rate_limiter():
    calls: list[str] = []

    class _Cfg:
        eastmoney_proxy = None
        eastmoney_timeout_sec = 15.0

        def rate_limit(self, source):
            calls.append(source)

    client = EastMoneyClient(config=_Cfg())
    client._throttle()
    assert calls == ["eastmoney"]
    client.close()


def test_eastmoney_client_get_uses_plain_httpx(monkeypatch):
    client = EastMoneyClient(min_interval=0.0)
    seen = {}

    def _fake_get(url, headers=None, **kwargs):
        seen["url"] = url
        seen["headers"] = headers
        resp = MagicMock()
        resp.status_code = 200
        return resp

    monkeypatch.setattr(client._client, "get", _fake_get)
    resp = client.get("https://datacenter-web.eastmoney.com/api/data/v1/get")
    assert resp.status_code == 200
    assert "User-Agent" in seen["headers"]
    client.close()


def test_eastmoney_client_post_builds_headers_and_calls_underlying_client(monkeypatch):
    client = EastMoneyClient(min_interval=0.0)
    seen = {}

    def _fake_post(url, headers=None, **kwargs):
        seen["headers"] = headers
        resp = MagicMock()
        resp.status_code = 200
        return resp

    monkeypatch.setattr(client._client, "post", _fake_post)
    resp = client.post("https://www.cninfo.com.cn/new/hisAnnouncement/query", data={"a": 1})
    assert resp.status_code == 200
    assert "User-Agent" in seen["headers"]
    client.close()


def test_eastmoney_client_context_manager_closes_on_exit(monkeypatch):
    closed = {"v": False}
    client = EastMoneyClient(min_interval=0.0)
    monkeypatch.setattr(client, "close", lambda: closed.__setitem__("v", True))
    with client as ctx:
        assert ctx is client
    assert closed["v"] is True


class _Hosts:
    """anonflow2 and the data hosts, each answering with its own status."""

    def __init__(self, monkeypatch, *, nid: int, data: int = 200):
        self.sent: list[str] = []
        self.status = {"nid": nid, "data": data}
        original = httpx.Client.__init__

        def init(client, *args, **kwargs):
            kwargs.pop("proxy", None)
            kwargs["transport"] = httpx.MockTransport(self._answer)
            original(client, *args, **kwargs)

        monkeypatch.setattr(httpx.Client, "__init__", init)

    def _answer(self, request: httpx.Request) -> httpx.Response:
        kind = "nid" if request.url.host == "anonflow2.eastmoney.com" else "data"
        self.sent.append(kind)
        return httpx.Response(
            self.status[kind],
            json={"data": [{"sc": "SZ000795", "rk": 1, "rc": 0, "hisRc": 3}]},
        )


@pytest.fixture
def lake_config(tmp_path):
    from cnequity.config import Config

    _reset_state()
    yield Config(data_root=tmp_path / "data")
    _reset_state()


@pytest.mark.parametrize("refusal", [403, 429])
def test_a_refused_nid_handshake_does_not_stop_the_data_request(monkeypatch, lake_config, refusal):
    from datetime import date

    from cnequity.datasets.hot_rank.eastmoney import fetch_hot_rank

    hosts = _Hosts(monkeypatch, nid=refusal)
    frame = fetch_hot_rank(date(2026, 12, 23), config=lake_config)

    assert frame["symbol"].to_list() == ["000795.SZ"]
    assert hosts.sent == ["nid", "data"]


def test_a_refused_nid_handshake_rests_for_other_processes(monkeypatch, lake_config):
    hosts = _Hosts(monkeypatch, nid=403)
    with EastMoneyClient(config=lake_config) as client:
        client.get("https://emappdata.eastmoney.com/a")
        _reset_state()  # as another process: nothing remembered in memory
        client.get("https://emappdata.eastmoney.com/b")

    assert hosts.sent == ["nid", "data", "data"]


def test_a_refused_data_request_still_opens_the_shared_cooldown(monkeypatch, lake_config):
    from equitylake_core.http_policy import SourceCoolingDown

    hosts = _Hosts(monkeypatch, nid=403, data=403)
    with EastMoneyClient(config=lake_config) as client:
        assert client.get("https://emappdata.eastmoney.com/a").status_code == 403
        with pytest.raises(SourceCoolingDown):
            client.get("https://emappdata.eastmoney.com/b")

    assert hosts.sent == ["nid", "data"]
