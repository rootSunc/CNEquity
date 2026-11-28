"""Sina's public quote pages on the core protocol: the transport.

Requests go through ``domain.rate_limit.sina_retry``, which keeps the vendor
rules the core fetcher does not: the shared pacing lease, a 429/456 that cools
every Sina lane, the 5xx backoff, and the health record of each answer. The
core policy therefore sends each request once.
"""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from equitylake_core.source import Policy, Response

#: The core policy name, and the pacing lane, of Sina requests.
SOURCE = "sina"
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn"}


def policy(config, client: httpx.Client | None = None) -> Policy:
    """Sina requests under *config*'s shared pacing; *client* for tests."""
    from cnequity.domain.http_policy import record_http_response
    from cnequity.domain.rate_limit import sina_retry

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        own = client is None
        http = client or httpx.Client(timeout=30.0, follow_redirects=True, headers=HEADERS)
        try:

            def get() -> httpx.Response:
                reply = http.get(url)
                record_http_response(config, SOURCE, reply)
                reply.raise_for_status()
                return reply

            try:
                reply = sina_retry(config, SOURCE, get, describe=url.split("?")[0])
            except httpx.HTTPStatusError as exc:
                return Response(exc.response.status_code, bytes(exc.response.content))
            except httpx.HTTPError as exc:
                raise OSError(f"{type(exc).__name__}: {exc}") from exc
            return Response(reply.status_code, bytes(reply.content))
        finally:
            if own:
                http.close()

    return Policy(SOURCE, attempts=1, transport=transport)
