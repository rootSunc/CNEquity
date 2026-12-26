"""TDX connects outside the request lease, so discovery cannot wait on its own caller.

Issue #67: at a TDX cap of one (``workers = 1``, what ``cne init --profile
demo`` writes), the first instruments page held the only lease and then
connected. With no cached server the connect ran discovery, whose probe
threads each asked for that same lease, and ``cne init`` hung forever.
"""

from __future__ import annotations

import struct
import threading

import pytest

from cnequity.config import load_config
from cnequity.config.bootstrap import path_for_toml
from cnequity.sources import tdx, tdx_lists
from cnequity.sources.tdx_protocol import client as tdx_client

_PRE_CLOSE_10 = 0x41200000  # TDX's packed float for 10.0


def _list_body(codes: list[str]) -> bytes:
    out = bytearray(struct.pack("<H", len(codes)))
    for code in codes:
        out += struct.pack(
            "<6sH8s4sBI4s", code.encode(), 100, b"NAME", b"\0" * 4, 2, _PRE_CLOSE_10, b"\0" * 4
        )
    return bytes(out)


def _answers() -> dict[bytes, bytes]:
    lists = {1: ["600000"], 0: ["000001"]}
    answers = {}
    for market, codes in lists.items():
        answers[tdx_lists.count_request(market).body] = struct.pack("<H", len(codes))
        answers[tdx_lists.list_request(market, 0).body] = _list_body(codes)
    return answers


@pytest.fixture
def cap_one_config(tmp_path):
    path = tmp_path / "cap-one.toml"
    path.write_text(
        f"""
[data]
root = "{path_for_toml(tmp_path / "data")}"

[orchestrator]
workers = 1
source_concurrency = {{ tdx_protocol = 1 }}

[tdx_protocol]
enabled = true
allow_mock = false
servers = "auto"
min_interval_ms = 0
""",
        encoding="utf-8",
    )
    return load_config(path)


def test_instruments_discovers_a_server_at_a_tdx_cap_of_one(cap_one_config, monkeypatch):
    from cnequity.datasets.instruments.tdx import fetch_instruments

    assert cap_one_config.tdx_rate_limit_spec().concurrency_limit == 1
    answers = _answers()
    probed: list[str] = []

    def probe(host, port, timeout):
        # The real ``_probe_one`` around this still takes the TDX lease in a
        # pool thread; only the network check itself is faked.
        probed.append(threading.current_thread().name)
        return "ok"

    monkeypatch.setattr(tdx_client, "_TDX_SERVER_CACHE", None)
    monkeypatch.setattr(tdx_client, "_probe", probe)
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory", lambda **kwargs: object()
    )
    monkeypatch.setattr("cnequity.sources.tdx_protocol.session.close_quotes_client", lambda q: None)
    monkeypatch.setattr(tdx, "send", lambda quotes, packet, *_: tdx.frame(answers[bytes(packet)]))

    outcome: dict = {}

    def run():
        try:
            outcome["frame"] = fetch_instruments(config=cap_one_config)
        except BaseException as exc:  # noqa: BLE001 — reported by the assertion below
            outcome["error"] = exc

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(30)

    assert not worker.is_alive(), "fetch_instruments deadlocked on its own TDX lease"
    assert "error" not in outcome, outcome.get("error")
    assert probed, "discovery did not run, so the test did not cover the deadlock"
    assert sorted(outcome["frame"]["symbol"].to_list()) == ["000001.SZ", "600000.SH"]


def test_a_server_that_refuses_the_connection_is_not_handed_out(monkeypatch):
    """The wire client returns False on a failed connect; the factory must raise.

    Otherwise a dead cached server looks connected, every request on it times
    out, and ``_connect_with_retry`` never clears the cache to pick another.
    """
    from cnequity.sources.tdx_protocol import quotes

    monkeypatch.setattr(quotes.TdxWireClient, "connect", lambda self, *a, **k: False)
    with pytest.raises(ConnectionError, match="10.255.255.1:7709"):
        quotes.Quotes.factory(server=("10.255.255.1", 7709), timeout=1)


def test_a_dead_cached_server_is_replaced_by_discovery(cap_one_config, monkeypatch):
    from cnequity.datasets.instruments.tdx import fetch_instruments
    from cnequity.sources.tdx_protocol import quotes

    answers = _answers()
    connected: list[tuple[str, int]] = []

    def connect(self, host, port, time_out=10):
        connected.append((host, port))
        return host != "10.255.255.1" and self

    monkeypatch.setattr(quotes.TdxWireClient, "connect", connect)
    monkeypatch.setattr(tdx_client, "_TDX_SERVER_CACHE", ("10.255.255.1", 7709))
    monkeypatch.setattr(tdx_client, "_CONNECT_RETRY_BACKOFF_SEC", 0.0)
    monkeypatch.setattr(tdx_client, "_candidate_servers", lambda config: [("192.0.2.7", 7709)])
    monkeypatch.setattr(tdx_client, "_probe", lambda host, port, timeout: "ok")
    monkeypatch.setattr("cnequity.sources.tdx_protocol.session.close_quotes_client", lambda q: None)
    monkeypatch.setattr(tdx, "send", lambda quotes, packet, *_: tdx.frame(answers[bytes(packet)]))

    frame = fetch_instruments(config=cap_one_config)

    assert connected[0] == ("10.255.255.1", 7709)
    assert ("192.0.2.7", 7709) in connected
    assert sorted(frame["symbol"].to_list()) == ["000001.SZ", "600000.SH"]


def test_the_probe_asks_for_a_whole_daily_bars_page():
    from cnequity.sources.tdx_bars import PAGE_SIZE

    assert tdx_client._TDX_PROBE_BARS == PAGE_SIZE


def test_an_unreadable_bars_page_is_asked_again_on_a_new_server(monkeypatch):
    """A degraded server answers a page with its count and no bars behind it."""
    from datetime import date

    from cnequity.datasets.daily_bars import tdx as daily

    servers = iter(["degraded", "healthy"])
    sessions: list[str] = []
    replaced: list[str] = []

    class _Quotes:
        def __init__(self):
            self.name = next(servers)
            sessions.append(self.name)

    def send(quotes, packet, *_):
        if quotes.name == "degraded":
            return tdx.frame(struct.pack("<H", daily.tdx_bars.PAGE_SIZE))
        return tdx.frame(struct.pack("<H", 0))

    monkeypatch.setattr(tdx, "send", send)
    monkeypatch.setattr("cnequity.sources.tdx_protocol.session.close_quotes_client", lambda q: None)
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.client.reset_tdx_server_cache",
        lambda: replaced.append("reset"),
    )
    session = tdx.Session(None, connect=_Quotes)
    from equitylake_core.source import Fetcher

    fetcher = Fetcher({tdx.SOURCE: session.policy()}, sleep=lambda s: None)
    walk = daily.DailyBars(
        date(2026, 11, 1), date(2026, 11, 30), on_unreadable=session.replace_server
    )
    pages = walk.answer(fetcher, daily.page_request("600519.SH", 0))

    assert sessions == ["degraded", "healthy"]
    assert replaced == ["reset"]
    assert pages == []  # the healthy server had no bars in range: a clean answer
