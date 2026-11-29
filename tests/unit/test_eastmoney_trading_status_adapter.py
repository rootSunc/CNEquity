"""EastMoney suspension trading status adapter (full offline coverage)."""

from __future__ import annotations

from datetime import date

import pytest

import cnequity.datasets.trading_status.eastmoney as ts


class _FakeResponse:
    status_code = 200

    def __init__(self, payload: dict):
        self._payload = payload

    @property
    def content(self) -> bytes:
        import json

        return json.dumps(self._payload).encode()

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


class _FakeClient:
    def __init__(self, payload: dict | None = None, *, get_raises: Exception | None = None):
        self.payload = payload or {}
        self.get_raises = get_raises
        self.closed = False

    def get(self, url, **kwargs):
        if self.get_raises is not None:
            raise self.get_raises
        return _FakeResponse(self.payload)

    def close(self):
        self.closed = True


def test_exchange_from_code_all_branches():
    assert ts._exchange_from_code("600519") == "SH"
    assert ts._exchange_from_code("688111") == "SH"
    assert ts._exchange_from_code("920001") == "BJ"
    assert ts._exchange_from_code("830001") == "BJ"
    assert ts._exchange_from_code("000001") == "SZ"


def test_fetch_suspended_symbols_parses_result_rows():
    payload = {
        "result": {
            "data": [
                {
                    "SECURITY_CODE": "600519",
                    "TRADE_MARKET": "SH",
                    "STOP_DATE": "2024-06-27",
                    "RESUME_DATE": "null",
                },
                {
                    "SECURITY_CODE": "810001",
                    "TRADE_MARKET": "SH",
                    "STOP_DATE": "2024-06-27",
                    "RESUME_DATE": "null",
                },  # excluded, not all_a
            ]
        }
    }
    client = _FakeClient(payload)
    out = ts._fetch_suspended_symbols(client, date(2024, 6, 28))
    assert out == {"600519.SH"}


def test_fetch_suspended_symbols_uses_public_market_date_feed():
    payload = {
        "success": True,
        "result": {
            "data": [
                {
                    "SECURITY_CODE": "600519",
                    "SECUCODE": "600519.SH",
                    "SUSPEND_START_DATE": "2024-06-27 00:00:00",
                    "SUSPEND_END_TIME": None,
                }
            ]
        },
    }

    class _CapturingClient(_FakeClient):
        def __init__(self):
            super().__init__(payload)
            self.url = None
            self.params = None

        def get(self, url, **kwargs):
            self.url = url
            self.params = kwargs.get("params")
            return super().get(url, **kwargs)

    client = _CapturingClient()
    assert ts._fetch_suspended_symbols(client, date(2024, 6, 28)) == {"600519.SH"}
    assert client.url == f"{ts._SUSPEND_LIST_URL}?mkt=1&st=SUSPEND_START_DATE&sr=-1&fd=2024-06-28"


def test_fetch_suspended_symbols_raises_on_transport_failure(monkeypatch):
    client = _FakeClient(get_raises=RuntimeError("network down"))
    with pytest.raises(RuntimeError, match="network down"):
        ts._fetch_suspended_symbols(client, date(2024, 6, 28))


def test_fetch_suspended_symbols_reads_all_rows_from_public_feed():
    payload = {
        "success": True,
        "result": {
            "data": [
                {
                    "SECURITY_CODE": "600519",
                    "STOP_DATE": "2024-06-27",
                    "RESUME_DATE": "null",
                },
                {
                    "SECURITY_CODE": "000001",
                    "STOP_DATE": "2024-06-28",
                    "RESUME_DATE": "2024-07-01",
                },
            ]
        },
    }
    client = _FakeClient(payload)
    out = ts._fetch_suspended_symbols(client, date(2024, 6, 28))

    assert out == {"600519.SH", "000001.SZ"}


def test_fetch_suspended_symbols_rejects_rows_outside_requested_interval():
    client = _FakeClient(
        {
            "result": {
                "data": [
                    {
                        "SECURITY_CODE": "600519",
                        "STOP_DATE": "2024-06-01",
                        "RESUME_DATE": "2024-06-27",
                    }
                ]
            }
        }
    )

    with pytest.raises(RuntimeError, match="2024-06-28"):
        ts._fetch_suspended_symbols(client, date(2024, 6, 28))


def test_fetch_suspended_symbols_raises_on_malformed_response():
    client = _FakeClient({})
    with pytest.raises(RuntimeError, match="without a result object"):
        ts._fetch_suspended_symbols(client, date(2024, 6, 28))


def test_fetch_suspended_symbols_rejects_non_object_rows():
    client = _FakeClient({"result": {"data": [None]}})
    with pytest.raises(RuntimeError, match="non-object row"):
        ts._fetch_suspended_symbols(client, date(2024, 6, 28))


def test_fetch_trading_status_eastmoney_labels_suspended_and_normal(monkeypatch):
    monkeypatch.setattr(ts, "_fetch_suspended_symbols", lambda client, trade_date: {"600519.SH"})
    trade_date = date(2024, 6, 28)
    client = _FakeClient()
    df = ts.fetch_trading_status_eastmoney(
        ["600519.SH", "000002.SZ", "000001.SZ"], trade_date, client=client
    )
    assert client.closed is False  # caller-owned client must survive
    rows = {r["symbol"]: r for r in df.iter_rows(named=True)}
    assert rows["600519.SH"]["status"] == "suspended"
    assert rows["600519.SH"]["is_trading"] is False
    assert rows["000002.SZ"]["status"] == "normal"
    assert rows["000002.SZ"]["is_trading"] is True
    # The ST board was push2's: this source does not know risk warning.
    assert {row["risk_warning"] for row in rows.values()} == {None}


def test_fetch_trading_status_eastmoney_dedupes_input_symbols(monkeypatch):
    monkeypatch.setattr(ts, "_fetch_suspended_symbols", lambda client, trade_date: set())
    df = ts.fetch_trading_status_eastmoney(
        ["000001.SZ", "000001.SZ"], date(2024, 6, 28), client=_FakeClient()
    )
    assert df.height == 1


def test_fetch_trading_status_eastmoney_owns_and_closes_default_client(monkeypatch):
    created: list[_FakeClient] = []

    def _factory(**kwargs):
        client = _FakeClient()
        created.append(client)
        return client

    monkeypatch.setattr(ts, "EastMoneyClient", _factory)
    monkeypatch.setattr(ts, "_fetch_suspended_symbols", lambda client, trade_date: set())
    df = ts.fetch_trading_status_eastmoney(["000001.SZ"], date(2024, 6, 28))
    assert df.row(0, named=True)["status"] == "normal"
    assert created[0].closed is True


def test_fetch_trading_status_eastmoney_closes_owned_client_on_failure(monkeypatch):
    created: list[_FakeClient] = []

    def _factory(**kwargs):
        client = _FakeClient()
        created.append(client)
        return client

    monkeypatch.setattr(ts, "EastMoneyClient", _factory)

    def _boom(_client, _trade_date):
        raise RuntimeError("suspension list unavailable")

    monkeypatch.setattr(ts, "_fetch_suspended_symbols", _boom)
    with pytest.raises(RuntimeError, match="suspension list unavailable"):
        ts.fetch_trading_status_eastmoney(["000001.SZ"], date(2024, 6, 28))
    assert created[0].closed is True
