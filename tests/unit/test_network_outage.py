"""This machine offline or asleep: requests wait, are sent again, and blame no source."""

from __future__ import annotations

import ast
import errno
import signal
import socket
import threading
import time
from datetime import date, datetime
from pathlib import Path

import httpx
import pytest

from cnequity.config import Config
from cnequity.domain.market_time import SHANGHAI_TZ, live_feed_ends
from cnequity.sources import eastmoney_host_guard as host_guard
from cnequity.sources import network
from cnequity.sources.eastmoney_client import EastMoneyClient
from equitylake_core.rate_limit import source_request
from equitylake_core.source import Fetcher, Policy, Request, Response

# The suite replaces these on the module; the tests of the probe want the real ones.
_REAL_OFFLINE = network.offline
_REAL_HAS_ROUTE = network._has_route

_DATACENTER = "https://datacenter-web.eastmoney.com/api/data/v1/get"


class _Machine:
    """A machine with a fake clock whose network is down during ``[down, up)``."""

    def __init__(self, monkeypatch):
        self.awake = 1000.0  # what time.monotonic() counts
        self.asleep = 0.0
        self.up_at = 0.0
        self.probes = 0
        monkeypatch.setattr(network.time, "monotonic", lambda: self.awake)
        monkeypatch.setattr(network.time, "time", lambda: 1_800_000_000 + self.awake + self.asleep)
        monkeypatch.setattr(network, "offline", self._offline)

    def _offline(self) -> bool:
        self.probes += 1
        return self.is_down

    @property
    def is_down(self) -> bool:
        return self.awake + self.asleep < self.up_at

    def goes_down_for(self, seconds: float) -> None:
        self.up_at = self.awake + self.asleep + seconds

    def sleeps_for(self, seconds: float) -> None:
        self.asleep += seconds


@pytest.fixture
def machine(monkeypatch):
    monkeypatch.delenv(network.WAIT_LIMIT_ENV, raising=False)
    fake = _Machine(monkeypatch)
    real_event = threading.Event

    class _Event(real_event):
        def wait(self, timeout=None):
            fake.awake += timeout or 0
            return self.is_set()

    monkeypatch.setattr(network.threading, "Event", _Event)
    return fake


def _dns_failure() -> httpx.ConnectError:
    try:
        try:
            raise socket.gaierror(8, "nodename nor servname provided, or not known")
        except socket.gaierror as cause:
            raise httpx.ConnectError(str(cause)) from cause
    except httpx.ConnectError as exc:
        return exc


# ---- what a failure means ------------------------------------------------------------


def test_a_failed_lookup_never_left_this_machine_however_it_is_wrapped():
    wrapped = OSError("ConnectError: nodename nor servname provided")
    wrapped.__cause__ = _dns_failure()
    assert network.never_sent(_dns_failure())
    assert network.never_sent(wrapped)


def test_a_refusal_or_a_timeout_is_the_hosts():
    assert not network.never_sent(httpx.ConnectError("[Errno 61] Connection refused"))
    assert not network.never_sent(ConnectionResetError(errno.ECONNRESET, "reset"))
    assert not network.never_sent(httpx.ReadTimeout("slow"))


def test_a_route_error_counts_only_while_there_is_no_route_at_all(monkeypatch):
    unreachable = OSError(errno.ENETUNREACH, "Network is unreachable")
    assert not network.never_sent(unreachable)  # say IPv6 alone is missing
    monkeypatch.setattr(network, "_has_route", lambda: False)
    assert network.never_sent(unreachable)


# ---- is this machine online -----------------------------------------------------------


@pytest.mark.parametrize(
    ("route", "resolves", "proxies", "expected"),
    [
        (True, True, {}, False),
        (True, False, {}, True),
        (False, False, {}, True),
        # Behind a proxy a name that does not resolve here proves nothing.
        (True, False, {"https": "http://127.0.0.1:7897"}, False),
        (False, False, {"https": "http://127.0.0.1:7897"}, True),
        (False, False, {"https": "http://proxy.example:3128"}, False),
    ],
)
def test_offline_needs_positive_evidence(monkeypatch, route, resolves, proxies, expected):
    monkeypatch.setattr(network, "_has_route", lambda: route)
    monkeypatch.setattr(network, "_resolves_any", lambda hosts: resolves)
    monkeypatch.setattr(network.urllib.request, "getproxies", lambda: proxies)
    assert _REAL_OFFLINE() is expected


def test_one_reference_host_resolving_is_enough_and_a_hung_lookup_is_not_waited_for(monkeypatch):
    release = threading.Event()

    def lookup(host, port):
        if host == "bad":
            raise socket.gaierror(8, "unknown")
        if host == "hung":
            release.wait(5)
        return []

    monkeypatch.setattr(network.socket, "getaddrinfo", lookup)
    monkeypatch.setattr(network, "_LOOKUP_TIMEOUT_SECONDS", 0.05)
    try:
        assert network._resolves_any(("bad", "good"))
        assert not network._resolves_any(("bad", "bad"))
        started = time.monotonic()
        assert not network._resolves_any(("bad", "hung"))
        assert time.monotonic() - started < 2
    finally:
        release.set()


def test_no_route_on_either_family_is_no_route(monkeypatch):
    class _Unroutable:
        def __init__(self, *_args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def connect(self, _address):
            raise OSError(errno.ENETUNREACH, "Network is unreachable")

    monkeypatch.setattr(network.socket, "socket", _Unroutable)
    assert _REAL_HAS_ROUTE() is False


# ---- waiting --------------------------------------------------------------------------


def test_a_command_holds_its_requests_until_the_network_is_back(machine):
    machine.goes_down_for(1200)
    with network.wait_out_outages():
        started = machine.awake
        network.before_request()
        assert not machine.is_down
        assert 1200 <= machine.awake - started < 1260
        # Known online: the next request does not look again.
        probes = machine.probes
        network.before_request()
        assert machine.probes == probes


def test_nothing_waits_outside_a_command_that_writes(machine):
    machine.goes_down_for(1200)
    network.before_request()
    assert machine.probes == 0
    assert not network.send_again(_dns_failure(), network.clock_gap(), 1)


def test_only_commands_that_write_the_lake_wait(monkeypatch):
    import click

    from cnequity.cli._root import CneCommand

    monkeypatch.setenv(network.WAIT_LIMIT_ENV, "60")
    seen = {}

    def run(name: str) -> None:
        group = click.Group("cne")
        section, leaf = name.split()
        inner = click.Group(section)
        group.add_command(inner)
        inner.add_command(
            CneCommand(leaf, callback=lambda **_: seen.update({name: network._active is not None}))
        )
        group.main([section, leaf], prog_name="cne", standalone_mode=False)

    run("run daily")
    run("run list")
    assert seen == {"run daily": True, "run list": False}
    assert network._active is None


def test_zero_switches_the_wait_off(machine, monkeypatch):
    monkeypatch.setenv(network.WAIT_LIMIT_ENV, "0")
    machine.goes_down_for(1200)
    with network.wait_out_outages():
        network.before_request()
    assert machine.probes == 0


def test_the_limit_counts_time_awake_and_then_requests_fail(machine):
    machine.goes_down_for(10**9)
    with network.wait_out_outages():
        started = machine.awake
        network.before_request()
        spent = machine.awake - started
        assert network.WAIT_LIMIT_SECONDS <= spent < network.WAIT_LIMIT_SECONDS + 10
        # Given up: the next request is let through at once, to fail as usual.
        network.before_request()
        assert machine.awake - started == spent
        assert not network.send_again(_dns_failure(), network.clock_gap(), 1)


def test_waking_up_makes_the_next_request_look_again(machine):
    with network.wait_out_outages():
        network.before_request()
        machine.sleeps_for(900)
        machine.goes_down_for(7)  # Wi-Fi takes a few seconds after a wake
        network.before_request()
        assert not machine.is_down


def test_ctrl_c_ends_the_wait_of_every_thread(monkeypatch):
    monkeypatch.setenv(network.WAIT_LIMIT_ENV, "60")
    waiting = threading.Event()

    def down() -> bool:
        waiting.set()
        return True

    monkeypatch.setattr(network, "offline", down)
    before = signal.getsignal(signal.SIGINT)
    threads: list[threading.Thread] = []
    started = time.monotonic()
    with pytest.raises(KeyboardInterrupt), network.wait_out_outages():
        threads = [threading.Thread(target=network.before_request) for _ in range(3)]
        for thread in threads:
            thread.start()
        assert waiting.wait(5)
        signal.raise_signal(signal.SIGINT)
        time.sleep(5)
    for thread in threads:
        thread.join(5)
    assert not any(thread.is_alive() for thread in threads)
    assert time.monotonic() - started < 10
    assert signal.getsignal(signal.SIGINT) is before


def test_an_interrupt_the_caller_ignores_does_not_end_the_wait():
    before = signal.signal(signal.SIGINT, lambda *_: None)
    try:
        cancelled = threading.Event()
        with network._cancelled_by_interrupt(cancelled):
            signal.raise_signal(signal.SIGINT)
        assert not cancelled.is_set()
    finally:
        signal.signal(signal.SIGINT, before)


# ---- sending again --------------------------------------------------------------------


def _fetch(send) -> bytes:
    fetcher = Fetcher({"src": Policy("src", attempts=1, transport=network.resending(send))})
    return fetcher.fetch(Request("src", "key", "https://example.test/x", archive=False))


def test_a_request_lost_to_an_outage_costs_no_attempt(machine):
    sent = []

    def send(url, headers, timeout) -> Response:
        network.before_request()
        sent.append(machine.awake)
        if len(sent) == 1:
            machine.goes_down_for(1200)
            raise OSError("ConnectError: dns") from _dns_failure()
        return Response(200, b"ok")

    with network.wait_out_outages():
        assert _fetch(send) == b"ok"
    assert len(sent) == 2
    assert sent[1] - sent[0] >= 1200


def test_a_connection_cut_by_sleep_is_sent_again(machine):
    sent = []

    def send(url, headers, timeout) -> Response:
        sent.append(url)
        if len(sent) == 1:
            machine.sleeps_for(900)
            raise OSError("RemoteProtocolError: server disconnected")
        return Response(200, b"ok")

    with network.wait_out_outages():
        assert _fetch(send) == b"ok"


def test_a_name_that_does_not_exist_is_tried_twice_not_forever(machine):
    sent = []

    def send(url, headers, timeout) -> Response:
        sent.append(url)
        raise OSError("dns") from _dns_failure()

    with network.wait_out_outages(), pytest.raises(Exception, match="dns"):
        _fetch(send)
    assert len(sent) == 2


def test_a_refusal_by_the_host_is_not_sent_again(machine):
    sent = []

    def send(url, headers, timeout) -> Response:
        sent.append(url)
        raise ConnectionResetError("reset by peer")

    with network.wait_out_outages(), pytest.raises(Exception, match="reset"):
        _fetch(send)
    assert len(sent) == 1


def test_every_core_transport_is_wrapped():
    """A new source must not quietly go without: its requests would fail in an outage."""
    root = Path(network.__file__).parents[1]
    bare = []
    for path in root.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Policy"):
                continue
            for keyword in node.keywords:
                if keyword.arg == "transport" and "resending(" not in ast.unparse(keyword.value):
                    bare.append(path.relative_to(root).as_posix())
    # These two send through EastMoneyClient, which does it itself.
    assert sorted(bare) == ["sources/eastmoney_app.py", "sources/eastmoney_dc.py"]


# ---- EastMoney ------------------------------------------------------------------------


def _eastmoney(tmp_path, monkeypatch, answer):
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    config = Config(data_root=tmp_path / "data", source_intervals={"eastmoney_dc": 0.0})
    client = EastMoneyClient(config=config)
    sent: list[str] = []

    def get(url, **_kwargs):
        sent.append(url)
        return answer(url)

    client._client.get = get  # type: ignore[method-assign]
    return config, client, sent


def test_twenty_minutes_offline_costs_eastmoney_no_strike(tmp_path, monkeypatch, machine):
    def answer(url):
        if len(sent) == 1:
            machine.goes_down_for(1200)
            raise _dns_failure()
        return httpx.Response(200, request=httpx.Request("GET", url), json={})

    config, client, sent = _eastmoney(tmp_path, monkeypatch, answer)
    with network.wait_out_outages():
        assert client.get(_DATACENTER).status_code == 200
    client.close()
    section = host_guard.status(config)["datacenter"]
    assert len(sent) == 2
    assert (section["strikes"], section["breaker"]) == (0, None)


def test_offline_without_waiting_fails_at_once_and_still_strikes_nothing(tmp_path, monkeypatch):
    def answer(url):
        raise _dns_failure()

    config, client, sent = _eastmoney(tmp_path, monkeypatch, answer)
    for _ in range(5):
        with pytest.raises(httpx.ConnectError):
            client.get(_DATACENTER)
    client.close()
    section = host_guard.status(config)["datacenter"]
    assert len(sent) == 5
    assert (section["strikes"], section["breaker"]) == (0, None)


# ---- a live feed outlives its session ---------------------------------------------------


def test_a_live_feed_ends_when_the_next_session_opens():
    # Friday's page still describes Friday all weekend.
    assert live_feed_ends(date(2026, 12, 18)) == datetime(2026, 12, 21, 9, 15, tzinfo=SHANGHAI_TZ)


def test_a_sweep_resumed_after_the_next_open_writes_nothing(tmp_path, monkeypatch):
    from cnequity.steps import common

    config = Config(data_root=tmp_path / "data")
    day = date(2026, 12, 18)
    now = [datetime(2026, 12, 18, 20, 0, tzinfo=SHANGHAI_TZ).timestamp()]
    monkeypatch.setattr(network.time, "time", lambda: now[0])
    monkeypatch.setattr(common, "last_closed_session", lambda: day)
    asked = []

    def sweep(_day):
        for page in range(3):
            with source_request(config, "ths"):
                asked.append(page)
            now[0] = datetime(2026, 12, 21, 9, 30, tzinfo=SHANGHAI_TZ).timestamp()
        raise AssertionError("the sweep went on into Monday's session")

    with pytest.raises(network.SessionOver):
        common.fetch_incremental_daily(config, "fund_flow_ths", day, sweep, snapshot_only=True)
    assert asked == [0]


def test_a_request_is_refused_from_the_moment_the_feed_moves_on(tmp_path, monkeypatch):
    config = Config(data_root=tmp_path / "data")
    now = [1_800_000_000.0]
    monkeypatch.setattr(network.time, "time", lambda: now[0])
    with network.only_before(now[0] + 60):
        with source_request(config, "ths"):
            pass
        now[0] += 60
        with (
            pytest.raises(network.SessionOver, match="next session"),
            source_request(config, "ths"),
        ):
            pass
    with source_request(config, "ths"):
        pass


def test_only_snapshots_of_the_closed_session_have_an_end(monkeypatch):
    from cnequity.steps import common

    day = date(2026, 12, 18)
    monkeypatch.setattr(common, "last_closed_session", lambda: day)
    assert common._live_feed_until("fund_flow_ths", day) == live_feed_ends(day).timestamp()
    assert common._live_feed_until("daily_bars", day) is None
    assert common._live_feed_until("flash_news_wire", day) is None
    assert common._live_feed_until("fund_flow_ths", date(2026, 12, 17)) is None
