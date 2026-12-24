"""Tencent's public quote host (``qt.gtimg.cn``) on the core protocol: the transport.

The host needs no key and no referer. Requests go under the shared
``tencent`` pacing lease and each answer is recorded in the source health
ledger; a request is sent once, and the realtime client moves to the next
source when it fails. The body is GBK text, one ``v_<code>="..."`` line per
known code.
"""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from cnequity.sources.network import resending
from equitylake_core.source import Policy, Response

#: The core policy name and pacing lane of Tencent requests.
SOURCE = "tencent"
QUOTE_URL = "https://qt.gtimg.cn/q="
HEADERS = {"User-Agent": "Mozilla/5.0"}
TIMEOUT_SECONDS = 10.0


def policy(config, client: httpx.Client | None = None) -> Policy:
    """Tencent requests under *config*'s ``tencent`` lease; *client* for tests."""
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        own = client is None
        http = client or httpx.Client(headers=HEADERS, timeout=TIMEOUT_SECONDS)
        try:
            with source_request(config, SOURCE):
                try:
                    reply = http.get(url)
                except httpx.HTTPError as exc:
                    raise OSError(f"{type(exc).__name__}: {exc}") from exc
                record_http_response(config, SOURCE, reply)
            return Response(reply.status_code, bytes(reply.content))
        finally:
            if own:
                http.close()

    return Policy(SOURCE, attempts=1, transport=resending(transport), timeout=TIMEOUT_SECONDS)
