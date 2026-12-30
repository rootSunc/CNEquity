"""One HTTP request under a source's shared lease: the only place that assembles it.

:func:`ask` takes the lane's pacing lease, sends, and records the answer in the
source health ledger before the lease is released, so a refusal cools every
caller of the vendor. :func:`policy` makes a core :class:`Policy` of it: no
answer at all becomes the ``OSError`` the core fetcher retries, and a request
this machine lost to an outage or to sleep is sent again. A source passes how
to send (:func:`over_httpx`, :func:`over_chrome`, or its own function) and its
retry count; what an answer means stays in the source's module.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

import httpx

from cnequity.domain.source_routes import disabled_reason
from cnequity.sources.network import resending
from equitylake_core import http_policy, rate_limit
from equitylake_core.source import Policy, Response

#: ``send(url, headers, body)`` → a reply with ``status_code`` and ``content``.
Send = Callable[[str, Mapping[str, str], bytes | None], Any]

_FORM = {"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"}


def ask(config, lane: str, send: Callable[[], Any], *, expected_json: bool = False) -> Any:
    """*send*'s reply, asked under *lane*'s lease and recorded before it is released."""
    with rate_limit.source_request(config, lane):
        reply = send()
        http_policy.record_http_response(config, lane, reply, expected_json=expected_json)
    return reply


def policy(
    config,
    lane: str,
    send: Send,
    *,
    attempts: int = 1,
    timeout: float = 60.0,
    lost: type[Exception] = httpx.HTTPError,
    expected_json: Callable[[bytes | None], bool] = lambda _body: False,
    **more: Any,
) -> Policy:
    """How the core fetcher asks *lane*; an error of type *lost* is no answer at all."""

    def transport(
        url: str, headers: Mapping[str, str], _timeout: float, body: bytes | None = None
    ) -> Response:
        def once() -> Any:
            try:
                return send(url, headers, body)
            except lost as exc:
                raise OSError(f"{type(exc).__name__}: {exc}") from exc

        return response_of(ask(config, lane, once, expected_json=expected_json(body)))

    return Policy(
        lane,
        attempts=attempts,
        timeout=timeout,
        transport=resending(transport),
        disabled=disabled_reason(config, lane),
        **more,
    )


def response_of(reply: Any) -> Response:
    """*reply* as the core's response; a client that only decodes gives its text."""
    content = getattr(reply, "content", None)
    if not isinstance(content, bytes | bytearray):
        content = str(getattr(reply, "text", "") or "").encode("utf-8")
    return Response(int(getattr(reply, "status_code", 200)), bytes(content))


def over_httpx(
    client: httpx.Client | None = None, *, headers: Mapping[str, str] | None = None, **options: Any
) -> Send:
    """Sends on *client* with *headers* added, or on a client of its own made with *options*.

    A request with a body is a form POST.
    """

    def on(http: httpx.Client, url: str, body: bytes | None) -> httpx.Response:
        if body is not None:
            return http.post(url, content=body, headers={**_FORM, **(headers or {})})
        return http.get(url, headers=dict(headers)) if headers else http.get(url)

    def send(url: str, _headers: Mapping[str, str], body: bytes | None) -> httpx.Response:
        if client is not None:
            return on(client, url, body)
        with httpx.Client(**options) as own:
            return on(own, url, body)

    return send


def over_chrome(session: Any = None, *, headers: Any = None, timeout: float = 30.0) -> Send:
    """Sends as Chrome (curl_cffi), for hosts that drop a plain TLS handshake.

    *headers* is a mapping, or a function of the URL.
    """

    def send(url: str, _headers: Mapping[str, str], _body: bytes | None) -> Any:
        if session is None:
            from curl_cffi import requests as http
        else:
            http = session
        extra = headers(url) if callable(headers) else headers
        sent = {"headers": dict(extra)} if extra else {}
        return http.get(url, impersonate="chrome", timeout=timeout, **sent)

    return send
