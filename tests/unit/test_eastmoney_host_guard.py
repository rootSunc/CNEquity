"""EastMoney IP protection: the datacenter breaker, budgets and lanes."""

from __future__ import annotations

import json
from datetime import date, datetime

import httpx
import polars as pl
import pytest

from cnequity.config import Config, load_config
from cnequity.config.bootstrap import path_for_toml
from cnequity.sources import eastmoney_host_guard as host_guard
from cnequity.sources.eastmoney_client import EastMoneyClient, is_transport_fail_fast

_DATACENTER = "https://datacenter-web.eastmoney.com/api/data/v1/get"


def _cfg(tmp_path, **kwargs) -> Config:
    kwargs.setdefault("source_intervals", {"eastmoney": 0.0, "eastmoney_dc": 0.0})
    return Config(data_root=tmp_path / "data", **kwargs)


@pytest.fixture(autouse=True)
def _no_nid(monkeypatch):
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")


def _client(cfg, handler) -> tuple[EastMoneyClient, list[str]]:
    client = EastMoneyClient(config=cfg)
    sent: list[str] = []

    def _get(url, **kwargs):
        sent.append(url)
        return handler(url)

    client._client.get = _get  # type: ignore[method-assign]
    return client, sent


def _ok(url, payload=None):
    return httpx.Response(200, request=httpx.Request("GET", url), json=payload or {"data": {}})


# ---- breaker -------------------------------------------------------------------


def test_breaker_can_be_turned_off(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 22))
    cfg = _cfg(tmp_path, eastmoney_datacenter_breaker=False)
    client, sent = _client(cfg, lambda url: httpx.Response(502, request=httpx.Request("GET", url)))
    for _ in range(4):
        client.get(_DATACENTER)
    assert len(sent) == 4
    client.close()


class _Clock:
    """The guard's clock, at 10:00 local time on 2026-12-22 until moved."""

    def __init__(self, monkeypatch):
        self.now = datetime(2026, 12, 22, 10, 0).timestamp()
        monkeypatch.setattr(host_guard, "_now", lambda: self.now)
        monkeypatch.setattr(
            host_guard, "_today", lambda: datetime.fromtimestamp(self.now).astimezone().date()
        )

    def minutes(self, count: float) -> None:
        self.now += count * 60

    def at(self, *when: int) -> None:
        self.now = datetime(*when).timestamp()


@pytest.fixture
def clock(monkeypatch):
    return _Clock(monkeypatch)


def _refuses(sent, client) -> bool:
    """Whether the guard turned the next request away without sending it."""
    before = len(sent)
    with pytest.raises(host_guard.DatacenterBreakerOpenError):
        client.get(_DATACENTER)
    return len(sent) == before


def _answering(status):
    return lambda url: httpx.Response(status[0], request=httpx.Request("GET", url), json={})


def _breaker(cfg):
    return host_guard.status(cfg)["datacenter"]["breaker"]


def test_an_unstable_host_rests_longer_after_each_failed_test(tmp_path, clock):
    status = [502]
    cfg = _cfg(tmp_path)
    client, sent = _client(cfg, _answering(status))
    for _ in range(3):
        client.get(_DATACENTER)
    for rest in (5, 15, 60, 60):
        clock.minutes(rest - 0.1)
        assert _refuses(sent, client)
        clock.minutes(0.1)
        client.get(_DATACENTER)  # the test, refused again
        assert _refuses(sent, client)
    assert len(sent) == 3 + 4

    clock.minutes(60)
    status[0] = 200
    client.get(_DATACENTER)
    assert _breaker(cfg) is None
    client.get(_DATACENTER)
    client.close()


def test_a_refused_ip_is_asked_once_an_hour_later_then_not_until_tomorrow(tmp_path, clock):
    cfg = _cfg(tmp_path)
    url = _DATACENTER
    sent = 0

    def ask() -> bool:
        """One request answered 403, unless the guard turns it away."""
        nonlocal sent
        try:
            host_guard.admit(cfg, url)
        except host_guard.DatacenterBreakerOpenError:
            return False
        sent += 1
        host_guard.note_outcome(cfg, url, status_code=403)
        return True

    assert [ask() for _ in range(3)] == [True] * 3
    asked = 0
    for _ in range(60):
        clock.minutes(1)
        asked += ask()
    assert asked == 1
    # Refused again: the rest of the local day, whatever the hour.
    clock.at(2026, 12, 22, 23, 59)
    assert not ask()
    clock.at(2026, 12, 23, 0, 0)
    assert ask()
    assert sent == 5


def test_only_one_request_tests_the_host_whoever_sends_it(tmp_path, clock):
    cfg = _cfg(tmp_path)
    for _ in range(3):
        host_guard.strike(cfg, _DATACENTER, "ReadError")
    clock.minutes(5)
    # Looking is not testing: headers are fetched after this check.
    host_guard.ensure_open(cfg, _DATACENTER)
    host_guard.admit(cfg, _DATACENTER)
    with pytest.raises(host_guard.DatacenterBreakerOpenError, match="being tested"):
        host_guard.admit(cfg, _DATACENTER)
    # A test that never reports back does not hold the host closed for good.
    clock.minutes(3)
    host_guard.admit(cfg, _DATACENTER)


def test_a_timed_out_test_rests_again_and_a_lost_one_does_not(tmp_path, clock):
    cfg = _cfg(tmp_path)
    for _ in range(3):
        host_guard.strike(cfg, _DATACENTER, "ReadError")
    clock.minutes(5)
    host_guard.admit(cfg, _DATACENTER)
    host_guard.note_outcome(cfg, _DATACENTER, exc=httpx.ReadTimeout("slow"))
    with pytest.raises(host_guard.DatacenterBreakerOpenError, match="not sent before"):
        host_guard.admit(cfg, _DATACENTER)
    clock.minutes(5)
    host_guard.admit(cfg, _DATACENTER)
    host_guard.note_outcome(
        cfg, _DATACENTER, exc=httpx.ReadError("cut while asleep"), lost_here=True
    )
    host_guard.admit(cfg, _DATACENTER)  # at once: that one told nothing


def test_an_answer_sent_before_the_trip_does_not_close_the_breaker(tmp_path, clock):
    cfg = _cfg(tmp_path)
    for _ in range(3):
        host_guard.strike(cfg, _DATACENTER, "ReadError")
    until = _breaker(cfg)["until"]
    host_guard.note_outcome(cfg, _DATACENTER, status_code=200)
    host_guard.note_outcome(cfg, _DATACENTER, status_code=502)
    assert _breaker(cfg)["until"] == until


def test_a_rest_runs_past_midnight_but_strikes_do_not(tmp_path, clock):
    cfg = _cfg(tmp_path)
    clock.at(2026, 12, 22, 23, 58)
    for _ in range(3):
        host_guard.strike(cfg, _DATACENTER, "ReadError")
    clock.at(2026, 12, 23, 0, 1)
    with pytest.raises(host_guard.DatacenterBreakerOpenError):
        host_guard.admit(cfg, _DATACENTER)
    assert host_guard.status(cfg)["datacenter"]["strikes"] == 0
    clock.at(2026, 12, 23, 0, 4)
    host_guard.admit(cfg, _DATACENTER)


def test_a_breaker_from_an_older_version_is_tested_minutes_after_it_tripped(tmp_path, clock):
    cfg = _cfg(tmp_path)
    for _ in range(3):
        host_guard.strike(cfg, _DATACENTER, "ConnectError")
    ledger = cfg.rate_limit_root / "eastmoney_guard.json"
    state = json.loads(ledger.read_text(encoding="utf-8"))
    breaker = state["datacenter"]["breaker"]
    state["datacenter"]["breaker"] = {k: breaker[k] for k in ("at", "reason", "host", "strikes")}
    ledger.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(host_guard.DatacenterBreakerOpenError):
        host_guard.admit(cfg, _DATACENTER)
    clock.minutes(5)
    host_guard.admit(cfg, _DATACENTER)


# ---- budget --------------------------------------------------------------------


def test_daily_budget_is_a_hard_cap_that_resets_at_midnight(tmp_path, monkeypatch):
    today = [date(2026, 9, 22)]
    monkeypatch.setattr(host_guard, "_today", lambda: today[0])
    cfg = _cfg(tmp_path, eastmoney_datacenter_daily_budget=3)
    client, sent = _client(cfg, _ok)
    for _ in range(3):
        client.get(_DATACENTER)
    with pytest.raises(host_guard.DatacenterBudgetExhaustedError) as exc:
        client.get(_DATACENTER)
    assert is_transport_fail_fast(exc.value)
    assert len(sent) == 3

    today[0] = date(2026, 9, 23)
    client.get(_DATACENTER)
    assert len(sent) == 4
    client.close()


def test_budget_is_shared_across_clients(tmp_path, monkeypatch):
    """Separate processes each build their own client; the ledger is on disk."""
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 22))
    cfg = _cfg(tmp_path, eastmoney_datacenter_daily_budget=2)
    first, _ = _client(cfg, _ok)
    second, _ = _client(_cfg(tmp_path, eastmoney_datacenter_daily_budget=2), _ok)
    first.get(_DATACENTER)
    second.get(_DATACENTER)
    with pytest.raises(host_guard.DatacenterBudgetExhaustedError):
        first.get(_DATACENTER)
    first.close()
    second.close()


def test_vendor_budget_caps_every_guarded_request(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 22))
    cfg = _cfg(
        tmp_path,
        eastmoney_daily_budget=2,
        eastmoney_datacenter_daily_budget=0,
    )
    client, sent = _client(cfg, _ok)
    client.get(_DATACENTER)
    client.get(_DATACENTER)
    with pytest.raises(host_guard.EastMoneyHostBlockedError, match="shared daily budget"):
        client.get(_DATACENTER)
    assert len(sent) == 2
    assert host_guard.status(cfg)["vendor"]["requests"] == 2
    client.close()


def test_budget_and_breaker_are_shared_across_lakes_on_one_egress(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setenv("CNE_RATE_LIMIT_ROOT", str(tmp_path / "egress"))
    first_cfg = Config(data_root=tmp_path / "lake-a", eastmoney_datacenter_daily_budget=3)
    second_cfg = Config(data_root=tmp_path / "lake-b", eastmoney_datacenter_daily_budget=2)
    first, first_sent = _client(first_cfg, _ok)
    second, second_sent = _client(second_cfg, _ok)
    first.get(_DATACENTER)
    second.get(_DATACENTER)
    with pytest.raises(host_guard.DatacenterBudgetExhaustedError):
        first.get(_DATACENTER)
    assert len(first_sent) == len(second_sent) == 1

    host_guard.trip(first_cfg, _DATACENTER, "HTTP 502")
    with pytest.raises(host_guard.DatacenterBreakerOpenError):
        second.get(_DATACENTER)
    first.close()
    second.close()


def test_legacy_lake_ledgers_merge_once_without_exposing_paths(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setenv("CNE_RATE_LIMIT_ROOT", str(tmp_path / "egress"))
    a = Config(data_root=tmp_path / "a", eastmoney_datacenter_daily_budget=3)
    b = Config(data_root=tmp_path / "b", eastmoney_datacenter_daily_budget=3)
    for cfg in (a, b):
        path = cfg.meta_root / "state" / "eastmoney_guard.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"day": "2026-09-28", "datacenter": {"requests": 1}}))
    first, _ = _client(a, _ok)
    first.get(_DATACENTER)
    second, sent = _client(b, _ok)
    with pytest.raises(host_guard.DatacenterBudgetExhaustedError):
        second.get(_DATACENTER)
    assert sent == []
    state = host_guard.status(a)
    assert state["datacenter"]["requests"] == 3
    assert str(a.data_root) not in (a.rate_limit_root / "eastmoney_guard.json").read_text()
    first.close()
    second.close()


# ---- own pacing lane -------------------------------------------------------------


# ---- listing dates: baostock first ---------------------------------------------


def _instruments(rows: list[tuple[str, str, date | None]]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": [r[0] for r in rows],
            "asset_type": [r[1] for r in rows],
            "list_date": [r[2] for r in rows],
        },
        schema={"symbol": pl.Utf8, "asset_type": pl.Utf8, "list_date": pl.Date},
    )


def _basics(rows: dict[str, date]) -> pl.DataFrame:
    return pl.DataFrame(
        {"symbol": list(rows), "list_date": list(rows.values())},
        schema={"symbol": pl.Utf8, "list_date": pl.Date},
    )


def test_list_dates_come_from_baostock(tmp_path, monkeypatch):
    from cnequity.datasets.instruments import baostock as bs_inst
    from cnequity.datasets.instruments import list_dates as em_inst

    cfg = _cfg(tmp_path, sources={"eastmoney": True, "baostock": True})
    monkeypatch.setattr(
        bs_inst,
        "fetch_instrument_basics",
        lambda **k: _basics({"600519.SH": date(2001, 8, 27), "510300.SH": date(2012, 5, 28)}),
    )

    df = _instruments([("600519.SH", "stock", None), ("510300.SH", "etf", None)])
    out = em_inst.enrich_instrument_list_dates(cfg, df)
    assert out["list_date"].to_list() == [date(2001, 8, 27), date(2012, 5, 28)]


def test_a_future_baostock_ipo_date_is_not_a_listing(tmp_path, monkeypatch):
    from cnequity.datasets.instruments import baostock as bs_inst
    from cnequity.datasets.instruments import list_dates as em_inst

    cfg = _cfg(tmp_path, sources={"baostock": True, "eastmoney": False})
    monkeypatch.setattr(
        bs_inst, "fetch_instrument_basics", lambda **k: _basics({"603999.SH": date(2099, 1, 1)})
    )
    out = em_inst.enrich_instrument_list_dates(cfg, _instruments([("603999.SH", "stock", None)]))
    assert out["list_date"].to_list() == [None]


# ---- datacenter --------------------------------------------------------------------


def _status(url, code):
    return httpx.Response(code, request=httpx.Request("GET", url))


def test_datacenter_trips_after_three_refusals_in_a_row(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    # Explicit 4xx refusals now enter shared cooldown after the first call;
    # this older consecutive-strike gate still applies to server failures.
    client, sent = _client(_cfg(tmp_path), lambda url: _status(url, 502))
    for _ in range(3):
        assert client.get(_DATACENTER).status_code == 502
    with pytest.raises(host_guard.DatacenterBreakerOpenError) as exc:
        client.get(_DATACENTER)
    assert is_transport_fail_fast(exc.value)
    assert len(sent) == 3
    client.close()


def test_a_datacenter_success_clears_the_strikes(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    codes = iter([502, 502, 200, 502, 502, 200])
    client, sent = _client(_cfg(tmp_path), lambda url: _status(url, next(codes)))
    for _ in range(6):
        client.get(_DATACENTER)
    client.close()
    assert len(sent) == 6  # never three in a row, never tripped


def test_a_slow_datacenter_report_is_not_a_refusal(tmp_path, monkeypatch):
    """RPT_SHAREBONUS_DET timed out on 2026-09-17; that must not close datacenter."""
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")

    def _slow(url):
        raise httpx.ReadTimeout("The read operation timed out")

    client, sent = _client(_cfg(tmp_path), _slow)
    for _ in range(5):
        with pytest.raises(httpx.ReadTimeout):
            client.get(_DATACENTER)
    client.close()
    assert len(sent) == 5


def test_datacenter_rate_limit_envelope_cools_after_one_attempt(tmp_path, monkeypatch):
    from cnequity.sources import eastmoney_dc
    from equitylake_core.http_policy import SourceCoolingDown
    from equitylake_core.source import Fetcher

    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    busy = {"success": False, "message": "请求过于频繁，请稍后再试", "result": None}
    client, sent = _client(_cfg(tmp_path), lambda url: _ok(url, busy))
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(client)})
    _, failure = eastmoney_dc.walk_kept(fetcher, eastmoney_dc.report_request("RPT_X", "A", key="k"))
    assert isinstance(failure, SourceCoolingDown) and "请求过于频繁" in str(failure)
    with pytest.raises(SourceCoolingDown):
        client.get(_DATACENTER)
    client.close()
    assert len(sent) == 1


def test_datacenter_budget_counts_and_caps(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 9, 28))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    counted = _cfg(tmp_path)  # default: count only
    client, _ = _client(counted, _ok)
    for _ in range(4):
        client.get(_DATACENTER)
    client.close()
    assert host_guard.status(counted)["datacenter"]["requests"] == 4

    capped = _cfg(tmp_path, eastmoney_datacenter_daily_budget=5)
    client, _ = _client(capped, _ok)
    client.get(_DATACENTER)
    with pytest.raises(host_guard.DatacenterBudgetExhaustedError):
        client.get(_DATACENTER)
    client.close()


def test_config_gives_datacenter_its_own_lane_and_breaker(tmp_path, monkeypatch):
    path = tmp_path / "cnequity.toml"
    path.write_text(
        f'[data]\nroot = "{path_for_toml(tmp_path / "data")}"\n[sources.eastmoney]\nenabled = true\n',
        encoding="utf-8",
    )
    cfg = load_config(path)
    assert cfg.source_intervals["eastmoney_dc"] == 1.0
    assert cfg.source_concurrency_for("eastmoney_dc") == 2
    assert (cfg.eastmoney_datacenter_breaker, cfg.eastmoney_datacenter_breaker_strikes) == (True, 3)
    assert cfg.eastmoney_datacenter_daily_budget == 0

    from cnequity.sources.throttle import _source_family

    assert _source_family("eastmoney_dc") == "eastmoney_dc"


# ---- a dead local proxy is not EastMoney refusing this IP -----------------------


def _closed_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_a_proxy_that_is_not_running_never_trips_the_breaker(tmp_path, monkeypatch):
    url = _DATACENTER
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 10, 20))
    monkeypatch.setattr("cnequity.sources.eastmoney_client.get_nid", lambda *a, **k: "")
    proxy = f"http://127.0.0.1:{_closed_port()}"
    cfg = _cfg(tmp_path, eastmoney_proxy=proxy)

    def _refused(_url):
        raise httpx.ConnectError("[Errno 61] Connection refused")

    client, sent = _client(cfg, _refused)
    for _ in range(5):
        with pytest.raises(host_guard.EastMoneyProxyUnreachableError) as exc:
            client.get(url)
        assert proxy in str(exc.value)
        assert isinstance(exc.value, httpx.ConnectError)
        assert is_transport_fail_fast(exc.value)

    assert len(sent) == 5
    state = json.loads((cfg.rate_limit_root / "eastmoney_guard.json").read_text())
    assert state["datacenter"]["breaker"] is None
    assert state["datacenter"]["strikes"] == 0
    client.close()


def test_a_refusal_through_a_running_proxy_still_trips_the_breaker(tmp_path, monkeypatch):
    import socket

    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 10, 20))
    cfg_proxy = socket.socket()
    cfg_proxy.bind(("127.0.0.1", 0))
    cfg_proxy.listen()
    try:
        cfg = _cfg(tmp_path, eastmoney_proxy=f"http://127.0.0.1:{cfg_proxy.getsockname()[1]}")

        def _refused(_url):
            raise httpx.ConnectError("[Errno 61] Connection refused")

        client, _ = _client(cfg, _refused)
        # Three refusals in a row trip the datacenter breaker.
        for _ in range(3):
            with pytest.raises(httpx.ConnectError) as exc:
                client.get(_DATACENTER)
            assert not isinstance(exc.value, host_guard.EastMoneyProxyUnreachableError)
        with pytest.raises(host_guard.DatacenterBreakerOpenError):
            client.get(_DATACENTER)
        client.close()
    finally:
        cfg_proxy.close()


def test_a_direct_route_refusal_is_not_relabelled_as_a_proxy_problem(tmp_path, monkeypatch):
    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 10, 20))
    cfg = _cfg(tmp_path)

    def _refused(_url):
        raise httpx.ConnectError("[Errno 61] Connection refused")

    client, _ = _client(cfg, _refused)
    # Three refusals in a row trip the datacenter breaker.
    for _ in range(3):
        with pytest.raises(httpx.ConnectError) as exc:
            client.get(_DATACENTER)
        assert not isinstance(exc.value, host_guard.EastMoneyProxyUnreachableError)
    with pytest.raises(host_guard.DatacenterBreakerOpenError):
        client.get(_DATACENTER)
    client.close()


def test_a_dead_proxy_is_probed_once_per_window_and_cleared_by_a_response(tmp_path, monkeypatch):
    from cnequity.sources import eastmoney_client as em_auth

    monkeypatch.setattr(host_guard, "_today", lambda: date(2026, 10, 20))
    monkeypatch.setattr(em_auth, "get_nid", lambda *a, **k: "")
    monkeypatch.setattr(em_auth, "_proxy_dead_until", {})
    probes: list[str] = []

    def _probe(proxy):
        probes.append(proxy)
        return False

    monkeypatch.setattr(em_auth, "_proxy_accepts_connections", _probe)
    proxy = f"http://127.0.0.1:{_closed_port()}"
    cfg = _cfg(tmp_path, eastmoney_proxy=proxy)
    outcomes = [httpx.ConnectError("[Errno 61] Connection refused")] * 3

    def _send(_url):
        if outcomes:
            raise outcomes.pop()
        return _ok(_url)

    client, _ = _client(cfg, _send)
    for _ in range(3):
        with pytest.raises(host_guard.EastMoneyProxyUnreachableError):
            client.get(_DATACENTER)
    assert len(probes) == 1

    client.get(_DATACENTER)
    assert proxy not in em_auth._proxy_dead_until
    client.close()
