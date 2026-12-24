"""CNINFO (巨潮资讯) on the core protocol: the transport.

Every request takes the shared CNINFO lease (``domain.rate_limit.source_request``),
so the daily walk, the repairs that read the same site and other processes
never ask at once, and a refusal it records cools every CNINFO caller. The
core policy keeps the retries: a 5xx or a dropped connection is asked again
with its backoff.
"""

from __future__ import annotations

from collections.abc import Mapping

import httpx

from cnequity.sources.network import resending
from equitylake_core.source import Policy, Response

#: The core policy name of CNINFO requests, and its pacing lane.
SOURCE = "cninfo"
HEADERS = {"User-Agent": "Mozilla/5.0"}
_FORM = {"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"}
#: Attempts per request: deep pages of a dense day time out (504) often
#: enough that three tries lost a 16-hour walk; six have held.
ATTEMPTS = 6


def policy(config, client: httpx.Client | None = None) -> Policy:
    """CNINFO requests under *config*'s shared lease; *client* for tests."""
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(
        url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
    ) -> Response:
        own = client is None
        http = client or httpx.Client(timeout=30.0, headers=HEADERS)
        try:
            with source_request(config, SOURCE):
                try:
                    if body is None:
                        reply = http.get(url)
                    else:
                        reply = http.post(url, content=body, headers=_FORM)
                except httpx.HTTPError as exc:
                    raise OSError(f"{type(exc).__name__}: {exc}") from exc
                record_http_response(config, SOURCE, reply, expected_json=True)
            return Response(reply.status_code, bytes(reply.content))
        finally:
            if own:
                http.close()

    return Policy(SOURCE, attempts=ATTEMPTS, timeout=30.0, transport=resending(transport))
