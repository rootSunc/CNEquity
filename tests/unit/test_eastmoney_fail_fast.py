"""EastMoney transport errors must not burn full retry budgets."""

from __future__ import annotations

import httpx

from cnequity.adapters.eastmoney.em_auth import is_transport_fail_fast


def test_is_transport_fail_fast():
    assert is_transport_fail_fast(httpx.TimeoutException("t"))
    assert is_transport_fail_fast(httpx.ConnectError("c"))
    assert is_transport_fail_fast(httpx.RemoteProtocolError("r"))
    # A dead proxy is the overseas equivalent of a dead route: with
    # [sources.eastmoney].proxy set, every retry goes back through it.
    assert is_transport_fail_fast(httpx.ProxyError("p"))
    assert not is_transport_fail_fast(RuntimeError("other"))


def test_read_timeout_is_fail_fast_not_retryable():
    """A read timeout is a dead-route signal here, not a transient to retry.

    Pinned because the predicate reads backwards to anyone expecting a
    generic HTTP client: `httpx.TimeoutException` is the base class of
    `ReadTimeout`, so read timeouts fail fast on purpose. A blocked egress to
    EastMoney times out rather than refusing, and retrying it cost 151 s per
    daily run to return nothing (see `commodity_bars.py`). `bars.py` also
    counts these toward a circuit breaker that only works if a dead route is
    reported dead on the first request.
    """
    assert is_transport_fail_fast(httpx.ReadTimeout("read"))
    assert is_transport_fail_fast(httpx.ConnectTimeout("connect"))
    assert is_transport_fail_fast(httpx.PoolTimeout("pool"))


def test_edge_5xx_fails_fast_but_app_level_busy_does_not():
    """Only the HTTP edge's 5xx is a route failure.

    EastMoney signals throttling in the response *body* with HTTP 200, which
    `sources.eastmoney_dc` asks again; it never reaches this predicate (see
    `test_eastmoney_dc_timeouts.py` for the datacenter's own timeout rule).
    """
    request = httpx.Request("GET", "https://push2.eastmoney.com/api")

    def status_error(code: int) -> httpx.HTTPStatusError:
        return httpx.HTTPStatusError(
            f"{code}", request=request, response=httpx.Response(code, request=request)
        )

    assert is_transport_fail_fast(status_error(503))
    assert is_transport_fail_fast(status_error(500))
    # 4xx is the caller's own bad request, not a dead route: not fail-fast.
    assert not is_transport_fail_fast(status_error(404))
