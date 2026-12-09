import pytest

from cnequity.config import Config
from cnequity.sources.tdx_protocol import client as tdx


def _install_fake_quotes(monkeypatch, *, factory=None, hosts=None):
    """Stub the quotes facade so these stay offline.

    The TDX wire client is vendored now, so there is no external package to
    fake — only our own factory needs intercepting.
    """
    hosts = hosts or [("9.9.9.9", 7709), ("8.8.8.8", 7709)]
    if factory is None:

        def factory(**kwargs):
            return object()

    from cnequity.sources.tdx_protocol import hosts as hosts_mod
    from cnequity.sources.tdx_protocol import quotes as quotes_mod

    monkeypatch.setattr(hosts_mod, "HQ_HOSTS", tuple(hosts))
    monkeypatch.setattr(quotes_mod.Quotes, "factory", staticmethod(factory))


def test_quotes_client_auto_binds_probed_server(monkeypatch):
    seen: dict[str, object] = {}

    def fake_factory(**kwargs):
        seen.update(kwargs)
        return object()

    # auto mode probes a reachable+functional server instead of the slow,
    # flaky bestip scan; stub the probe so the test stays offline.
    _install_fake_quotes(monkeypatch, factory=fake_factory)
    monkeypatch.setattr(
        tdx, "_pick_reachable_server", lambda config=None, timeout=10: ("1.2.3.4", 7709)
    )
    tdx.reset_tdx_server_cache()
    cfg = Config(data_root="/tmp/data")
    cfg.tdx_connect_timeout_sec = 42
    cfg.tdx_servers = "auto"

    tdx._quotes_client(cfg)
    tdx.reset_tdx_server_cache()

    assert seen["timeout"] == 42
    assert seen["server"] == ("1.2.3.4", 7709)
    assert "bestip" not in seen


def test_quotes_client_explicit_server(monkeypatch):
    seen: dict[str, object] = {}

    def fake_factory(**kwargs):
        seen.update(kwargs)
        return object()

    _install_fake_quotes(monkeypatch, factory=fake_factory)
    cfg = Config(data_root="/tmp/data")
    cfg.tdx_servers = "119.147.212.81:7709"
    cfg.tdx_connect_timeout_sec = 15

    tdx._quotes_client(cfg)

    assert seen["server"] == ("119.147.212.81", 7709)
    assert seen["timeout"] == 15
    assert "bestip" not in seen


def test_quotes_client_rejects_invalid_servers(monkeypatch):
    _install_fake_quotes(monkeypatch)
    cfg = Config(data_root="/tmp/data")
    cfg.tdx_servers = "not-a-server"
    with pytest.raises(tdx.TdxSourceError, match="invalid"):
        tdx._quotes_client(cfg)


def test_candidate_servers_prefers_config_pool(monkeypatch):
    _install_fake_quotes(monkeypatch)
    cfg = Config(data_root="/tmp/data")
    cfg.tdx_host_pool = ["1.1.1.1:7709", "2.2.2.2:7709"]
    candidates = tdx._candidate_servers(cfg)
    # configured pool comes first, in order
    assert candidates[0] == ("1.1.1.1", 7709)
    assert candidates[1] == ("2.2.2.2", 7709)
    # bundled hosts appended as fallback
    assert len(candidates) > 2


def test_pick_reachable_server_returns_first_functional(monkeypatch):
    _install_fake_quotes(monkeypatch)
    cfg = Config(data_root="/tmp/data")
    cfg.tdx_host_pool = ["9.9.9.9:7709", "8.8.8.8:7709"]

    # only 8.8.8.8 serves data
    def fake_probe(host, port, timeout):
        return "ok" if host == "8.8.8.8" else "down"

    monkeypatch.setattr(tdx, "_probe", fake_probe)
    monkeypatch.setattr(
        tdx, "_candidate_servers", lambda config: [("9.9.9.9", 7709), ("8.8.8.8", 7709)]
    )
    assert tdx._pick_reachable_server(cfg) == ("8.8.8.8", 7709)


def test_pick_reachable_server_raises_when_none_live(monkeypatch):
    _install_fake_quotes(monkeypatch)
    monkeypatch.setattr(tdx, "_probe", lambda h, p, t: "down")
    monkeypatch.setattr(tdx, "_candidate_servers", lambda config: [("9.9.9.9", 7709)])
    with pytest.raises(tdx.TdxSourceError, match="no TDX server responded") as raised:
        tdx._pick_reachable_server(None)
    assert not isinstance(raised.value, tdx.TdxNoDataError)


def test_pick_reachable_server_names_hosts_that_connect_without_data(monkeypatch):
    """Connected-but-empty is a session problem, not a network one (#72)."""
    _install_fake_quotes(monkeypatch)
    outcomes = {"9.9.9.9": "empty", "8.8.8.8": "down"}
    monkeypatch.setattr(tdx, "_probe", lambda h, p, t: outcomes[h])
    monkeypatch.setattr(
        tdx, "_candidate_servers", lambda config: [("9.9.9.9", 7709), ("8.8.8.8", 7709)]
    )
    with pytest.raises(tdx.TdxNoDataError, match="1 of 2 TDX host"):
        tdx._pick_reachable_server(None)


def _timed_probe(monkeypatch, outcomes: dict[str, tuple[float, str]]):
    import time

    def probe(host, port, timeout):
        delay, outcome = outcomes[host]
        time.sleep(delay)
        return outcome

    monkeypatch.setattr(tdx, "_probe", probe)
    monkeypatch.setattr(tdx, "_candidate_servers", lambda config: [(h, 7709) for h in outcomes])


def test_a_settled_scan_names_empty_hosts_without_waiting_for_dead_ones(monkeypatch):
    """#76: the init preflight timed out as "unreachable" before an empty scan ended."""
    import time

    _install_fake_quotes(monkeypatch)
    _timed_probe(monkeypatch, {"9.9.9.9": (0.0, "empty"), "8.8.8.8": (2.0, "down")})
    started = time.monotonic()
    with pytest.raises(tdx.TdxNoDataError, match="1 of 2 TDX host"):
        tdx._pick_reachable_server(None, settle_after=0.2)
    assert time.monotonic() - started < 1.0


def test_settling_never_cuts_short_a_scan_that_has_seen_no_empty_host(monkeypatch):
    # Slow but healthy networks keep the full scan: only an empty host settles it.
    _install_fake_quotes(monkeypatch)
    _timed_probe(monkeypatch, {"9.9.9.9": (0.4, "ok"), "8.8.8.8": (0.0, "down")})
    assert tdx._pick_reachable_server(None, settle_after=0.1) == ("9.9.9.9", 7709)


def test_a_host_with_data_wins_over_an_empty_one_before_the_scan_settles(monkeypatch):
    _install_fake_quotes(monkeypatch)
    _timed_probe(monkeypatch, {"9.9.9.9": (0.0, "empty"), "8.8.8.8": (0.1, "ok")})
    assert tdx._pick_reachable_server(None, settle_after=1.0) == ("8.8.8.8", 7709)


def test_a_hosts_refusal_reaches_the_no_data_error(monkeypatch):
    from cnequity.sources.tdx_protocol._wire.exceptions import TdxSessionRefused

    _install_fake_quotes(monkeypatch)

    def probe(host, port, timeout):
        if host == "9.9.9.9":
            raise TdxSessionRefused("客户端与行情主站不匹配,不能使用!")
        return "down"

    monkeypatch.setattr(tdx, "_probe", probe)
    monkeypatch.setattr(
        tdx, "_candidate_servers", lambda config: [("9.9.9.9", 7709), ("8.8.8.8", 7709)]
    )
    with pytest.raises(tdx.TdxNoDataError, match="a host said: 客户端") as raised:
        tdx._pick_reachable_server(None)
    assert raised.value.refusal == "客户端与行情主站不匹配,不能使用!"


def test_serves_data_lets_a_refusal_through(monkeypatch):
    from cnequity.sources.tdx_protocol._wire.exceptions import TdxSessionRefused

    def refuse(**kwargs):
        raise TdxSessionRefused("不能使用")

    monkeypatch.setattr("cnequity.sources.tdx_protocol.quotes.Quotes.factory", staticmethod(refuse))
    with pytest.raises(TdxSessionRefused):
        tdx._serves_data("1.2.3.4", 7709, timeout=5)


def test_discover_server_leaves_a_configured_host_alone(monkeypatch, tmp_path):
    def fail(*args, **kwargs):
        raise AssertionError("a configured host is not discovered")

    monkeypatch.setattr(tdx, "_pick_reachable_server", fail)
    config = Config(data_root=tmp_path)
    config.tdx_servers = "1.2.3.4:7709"
    tdx.discover_server(config, settle_after=1.0)


def test_probe_separates_unreachable_from_empty(monkeypatch):
    monkeypatch.setattr(tdx, "_reachable", lambda h, p: h != "down")
    monkeypatch.setattr(tdx, "_serves_data", lambda h, p, t: h == "ok")
    assert [tdx._probe(h, 7709, 5) for h in ("ok", "empty", "down")] == ["ok", "empty", "down"]


def test_serves_data_true_when_a_full_page_returns(monkeypatch):
    asked = {}

    class _Client:
        def bars(self, *args, **kwargs):
            asked.update(kwargs)
            return [{"close": 1.0}] * kwargs["offset"]

        def close(self):
            self.closed = True

    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory",
        staticmethod(lambda **kwargs: _Client()),
    )
    assert tdx._serves_data("1.2.3.4", 7709, timeout=5) is True
    assert asked["offset"] == tdx._TDX_PROBE_BARS == 800


def test_serves_data_false_when_the_page_comes_back_short(monkeypatch):
    """Seen live: one bar answered, every 800-bar page empty but for its count."""

    class _Short:
        def bars(self, *args, **kwargs):
            return [{"close": 1.0}] if kwargs["offset"] == 1 else []

        def close(self):
            pass

    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory",
        staticmethod(lambda **kwargs: _Short()),
    )
    assert tdx._serves_data("1.2.3.4", 7709, timeout=5) is False


def test_serves_data_false_on_empty_or_error(monkeypatch):
    class _Empty:
        def bars(self, *args, **kwargs):
            return []

        def close(self):
            pass

    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory",
        staticmethod(lambda **kwargs: _Empty()),
    )
    assert tdx._serves_data("1.2.3.4", 7709, timeout=5) is False

    def _boom(**kwargs):
        raise OSError("down")

    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.quotes.Quotes.factory",
        staticmethod(_boom),
    )
    assert tdx._serves_data("1.2.3.4", 7709, timeout=5) is False


def test_bundled_hosts_start_with_verified_live_set():
    from cnequity.sources.tdx_protocol.hosts import HQ_HOSTS, VERIFIED_HOSTS

    assert HQ_HOSTS[: len(VERIFIED_HOSTS)] == VERIFIED_HOSTS
    assert len(HQ_HOSTS) > len(VERIFIED_HOSTS)


def test_verified_hosts_are_always_within_the_probed_window():
    """Discovery must not depend on a lucky shuffle.

    Only the first ``_TDX_MAX_CANDIDATES`` entries are probed. When the bundled
    list was shuffled whole, a config without its own host pool — what
    ``cne init --profile demo`` writes — filled every probed slot by random draw, so the
    verified hosts were missed outright on a fifth of runs.
    """
    from cnequity.sources.tdx_protocol.hosts import VERIFIED_HOSTS

    verified = {(host, int(port)) for host, port in VERIFIED_HOSTS}
    for _ in range(50):
        probed = set(tdx._candidate_servers(None)[: tdx._TDX_MAX_CANDIDATES])
        assert verified <= probed


def test_configured_pool_still_outranks_the_verified_hosts(monkeypatch):
    """An operator who lists hosts for their own network is probed first."""

    class _Cfg:
        tdx_host_pool = ["10.0.0.1:7709", "10.0.0.2:7709"]

    candidates = tdx._candidate_servers(_Cfg())

    assert candidates[:2] == [("10.0.0.1", 7709), ("10.0.0.2", 7709)]
    assert len(candidates) == len(set(candidates))


def test_bundled_remainder_is_still_shuffled():
    """Load spreading survives: the tail order varies between calls."""
    tails = {tuple(tdx._candidate_servers(None)[8:]) for _ in range(20)}
    assert len(tails) > 1
