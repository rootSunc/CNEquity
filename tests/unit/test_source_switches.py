"""One rule says whether a source may be asked, and everything that asks one obeys it."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from cnequity.config import Config, load_config
from cnequity.config.keyed_sources import KEYED_SOURCES
from cnequity.domain.source_defaults import OPT_IN_SOURCES
from cnequity.domain.source_routes import (
    disabled_reason,
    keyed_source_ready,
    require_source,
    source_enabled,
)
from cnequity.orchestrator.outcomes import SourceUnavailableError, error_kind
from cnequity.realtime import Client
from cnequity.sources import leased, sina, tdx
from equitylake_core.realtime import RealtimeUnavailable
from equitylake_core.source import Request, SourceDisabled

pytestmark = pytest.mark.real_source_defaults

SRC = Path(__file__).resolve().parents[2] / "src/cnequity"


def config(tmp_path, *, tdx_enabled=True, **sources) -> Config:
    return Config(data_root=tmp_path / "lake", sources=sources, tdx_enabled=tdx_enabled)


@pytest.mark.parametrize(
    ("switches", "source", "enabled"),
    [
        ({}, "exchange", True),
        ({}, "cninfo", True),
        ({}, "tushare", False),
        ({}, "ths_official", False),
        ({"tushare": True}, "tushare", True),
        ({"ths": False}, "ths_pages", False),
        ({"ths_pages": False}, "ths_pages", False),
        ({"ths_pages": False}, "ths", True),
        # An independent keyed service, not a lane of the public site.
        ({"ths": False, "ths_official": True}, "ths_official", True),
        ({"sina": False}, "sina_bars", False),
        ({"eastmoney": False}, "eastmoney_dc", False),
        ({"eastmoney_dc": False}, "eastmoney", True),
        ({"futures_exchange": False}, "futures_exchange_shfe", False),
        ({"tdx_protocol": False}, "tdx_protocol", False),
        ({"tdx_protocol": False}, "tdx_fin", True),
    ],
)
def test_a_lane_is_on_when_it_and_its_vendor_are(tmp_path, switches, source, enabled):
    cfg = config(tmp_path, **switches)
    assert source_enabled(cfg, source) is enabled
    assert (disabled_reason(cfg, source) is None) is enabled


def test_either_tdx_switch_turns_tdx_off(tmp_path):
    assert not source_enabled(config(tmp_path, tdx_enabled=False), "tdx_protocol")
    assert not source_enabled(
        config(tmp_path, tdx_enabled=False, tdx_protocol=True), "tdx_protocol"
    )
    assert source_enabled(None, "tdx_protocol")


def test_the_sources_that_start_off_are_the_ones_that_need_a_credential(tmp_path):
    assert OPT_IN_SOURCES == set(KEYED_SOURCES)
    cfg = config(tmp_path, tushare=True)
    assert not keyed_source_ready("tushare", cfg)
    cfg.tushare_token = "test-token"
    assert keyed_source_ready("tushare", cfg)
    cfg.sources["tushare"] = False
    assert not keyed_source_ready("tushare", cfg)


def test_nothing_else_reads_the_switches():
    """A second reading of ``[sources]`` is how one source came to be on here and off there."""
    reads = re.compile(r"\.sources\.get\(|\.sources\[|(?:config|cfg)\.tdx_enabled\b(?! = )")
    found = [
        f"{path.relative_to(SRC)}:{number}"
        for path in SRC.rglob("*.py")
        if path.name != "source_routes.py"
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if reads.search(line)
    ]
    assert not found, "ask domain.source_routes.source_enabled instead: " + ", ".join(found)


@pytest.mark.parametrize(
    ("switches", "source"),
    [
        ({"tencent": False}, "tencent"),
        ({"sina": False}, "sina_bars"),
        ({"tdx_enabled": False}, "tdx_protocol"),
    ],
)
def test_the_throttle_refuses_a_source_that_is_off(tmp_path, switches, source):
    cfg = config(tmp_path, **switches)
    with pytest.raises(SourceUnavailableError, match=f"{source}: source disabled in config"):
        with cfg.source_request(source):
            pytest.fail("the request was let through")


def test_every_policy_factory_carries_the_switch(tmp_path):
    off = config(tmp_path, tencent=False, sina=False, tdx_protocol=False)
    on = config(tmp_path)

    def policies(cfg):
        return [
            leased.policy(cfg, "tencent", lambda *_: None),
            sina.policy(cfg),
            tdx.Session(cfg).policy(),
        ]

    assert [p.disabled for p in policies(off)] == ["source disabled in config"] * 3
    assert [p.disabled for p in policies(on)] == [None] * 3


def test_no_policy_is_built_without_the_switch():
    found = [
        f"{path.relative_to(SRC)}:{node.lineno}"
        for path in SRC.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "Policy"
        and "disabled" not in {keyword.arg for keyword in node.keywords}
    ]
    assert not found, "pass disabled=disabled_reason(config, lane): " + ", ".join(found)


def test_a_source_that_is_off_is_unavailable_not_a_passing_failure(tmp_path):
    refusal = SourceDisabled(Request("sina", "k", "https://example.test"), "off")
    assert error_kind(refusal) == "source_unavailable"
    with pytest.raises(SourceUnavailableError, match="news: sina source disabled") as caught:
        require_source(config(tmp_path, sina=False), "sina", dataset="news")
    assert error_kind(caught.value) == "source_unavailable"


# --- realtime -----------------------------------------------------------------


@pytest.fixture
def sent(monkeypatch):
    """Hosts asked over HTTP, plus ``tdx`` per connection; none of them answers."""
    hosts: list[str] = []

    def send(self, request, **_options):
        hosts.append(request.url.host)
        raise httpx.ConnectError("blocked", request=request)

    def connect(_config):
        hosts.append("tdx")
        raise OSError("blocked")

    monkeypatch.setattr(httpx.Client, "send", send)
    monkeypatch.setattr("cnequity.sources.tdx_protocol.client._connect_with_retry", connect)
    return hosts


def ask(cfg, call) -> RealtimeUnavailable:
    client = Client(cfg)
    try:
        with pytest.raises(RealtimeUnavailable) as caught:
            call(client)
    finally:
        client.close()
    return caught.value


def test_auto_goes_on_to_the_next_source_that_is_on(tmp_path, sent):
    cfg = config(tmp_path, tencent=False, tdx_enabled=False)
    error = ask(cfg, lambda c: c.quote_with_receipt("600519.SH"))
    assert sent == ["hq.sinajs.cn"]
    assert {a.source: a.skipped for a in error.attempts} == {
        "tencent": "source disabled in config",
        "sina": None,
        "tdx_protocol": "source disabled in config",
    }


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.quote_with_receipt("600519.SH"),
        lambda c: c.quote_with_receipt("600519.SH", source="tencent"),
        lambda c: c.intraday_with_receipt("600519.SH"),
        lambda c: c.ticks_with_receipt("600519.SH"),
        lambda c: c.sectors_with_receipt(),
        lambda c: c.futures_quote_with_receipt(["RB2705"]),
        lambda c: c.options_quote_with_receipt(["10012880"]),
        lambda c: next(iter(c.watch_with_receipt("600519.SH", via="stream", rounds=1))),
    ],
    ids="quote named-source intraday ticks sectors futures options stream".split(),
)
def test_with_every_source_off_nothing_is_sent_and_the_error_says_why(tmp_path, sent, call):
    cfg = config(tmp_path, tencent=False, sina=False, tdx_protocol=False)
    assert "source disabled in config" in str(ask(cfg, call))
    assert sent == []


# --- configs the package writes, and key checks --------------------------------


@pytest.mark.parametrize("research", [False, True])
def test_building_a_demo_asks_few_sources_and_its_config_switches_none_off(tmp_path, research):
    """The docs have the reader derive factors and open the quotes page on these lakes."""
    from cnequity.cli.demo import _load_written_config, _write_demo_toml, _write_sample_toml
    from cnequity.domain.source_defaults import DEFAULT_SOURCE_INTERVALS, OPT_IN_SOURCES

    names = set(DEFAULT_SOURCE_INTERVALS) | {"tdx_protocol"}

    def on(config):
        return {name for name in names if source_enabled(config, name)}

    demo, sample = tmp_path / "demo.toml", tmp_path / "sample.toml"
    _write_demo_toml(demo, tmp_path / "demo")
    _write_sample_toml(sample, tmp_path / "sample")
    building = on(_load_written_config(demo, research=research))
    assert building == {"tdx_protocol", "bse"} | ({"sina"} if research else set())
    assert on(_load_written_config(sample)) == set()
    assert on(load_config(demo)) == names - OPT_IN_SOURCES
    assert on(load_config(sample)) == names - OPT_IN_SOURCES - {"tdx_protocol"}


@pytest.mark.parametrize("source", sorted(KEYED_SOURCES))
def test_a_key_can_be_checked_before_its_source_is_switched_on(tmp_path, source):
    from cnequity.ops.keys import _switched_on

    cfg = config(tmp_path, **{source: False})
    with pytest.raises(SourceUnavailableError):
        with cfg.source_request(source):
            pass
    probe = _switched_on(cfg, source)
    with probe.source_request(source):
        pass
    assert not source_enabled(cfg, source)


def test_a_replaced_config_lets_its_realtime_client_go(monkeypatch):
    from cnequity.mcp_server import realtime

    closed = []
    old, new = SimpleNamespace(), SimpleNamespace()
    monkeypatch.setattr(realtime, "RELEASE_AFTER", 0.0)
    monkeypatch.setattr(
        realtime, "_clients", {id(old): SimpleNamespace(close=lambda: closed.append("old"))}
    )
    timers = []
    start = realtime.threading.Timer.start
    monkeypatch.setattr(
        realtime.threading.Timer, "start", lambda self: (timers.append(self), start(self))
    )
    realtime.release(new)
    assert not timers
    realtime.release(old)
    timers[0].join(timeout=10)
    assert closed == ["old"] and realtime._clients == {}
