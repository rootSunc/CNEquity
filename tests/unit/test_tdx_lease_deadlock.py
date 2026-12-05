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
        return True

    monkeypatch.setattr(tdx_client, "_TDX_SERVER_CACHE", None)
    monkeypatch.setattr(tdx_client, "_probe", probe)
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory", lambda **kwargs: object()
    )
    monkeypatch.setattr("cnequity.sources.tdx_protocol.session.close_quotes_client", lambda q: None)
    monkeypatch.setattr(tdx, "send", lambda quotes, packet: tdx.frame(answers[bytes(packet)]))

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
