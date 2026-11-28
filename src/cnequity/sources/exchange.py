"""SSE and SZSE history endpoints on the core source protocol: the transport.

The day-K history the SSE quote host serves per security
(``yunhq.sse.com.cn/v1/sh1/dayk/<code>``) and the SZSE 个股日行情 report for a
past date are plain HTTP and need no browser impersonation (unlike the
whole-board reads in ``sources.exchange_boards``). Every request takes the
shared ``exchange`` lease; the core fetcher asks again after a dropped
connection, as the old helper did, and a refusal raises ``FetchError``.
"""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from equitylake_core.source import Policy, Response

#: The core policy name of exchange requests, and their pacing lane.
SOURCE = "exchange"
#: One request and two more after a dropped connection.
ATTEMPTS = 3


def policy(config, client: httpx.Client, *, referer: str | None = None) -> Policy:
    """Exchange GETs on *client* under *config*'s shared lease, with *referer* when given."""
    from cnequity.domain.http_policy import record_http_response
    from cnequity.domain.rate_limit import source_request

    headers = {"Referer": referer} if referer else None

    def transport(url: str, _headers: Mapping[str, str], timeout: float) -> Response:
        with source_request(config, SOURCE):
            try:
                reply = client.get(url, headers=headers)
            except httpx.TransportError as exc:
                raise OSError(f"{type(exc).__name__}: {exc}") from exc
            record_http_response(config, SOURCE, reply)
        return Response(int(reply.status_code), bytes(reply.content))

    return Policy(SOURCE, attempts=ATTEMPTS, timeout=60.0, transport=transport)
