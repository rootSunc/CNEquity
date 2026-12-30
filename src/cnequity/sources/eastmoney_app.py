"""EastMoney's app and news hosts on the core protocol: the transport.

``emappdata`` (the popularity ranking, a JSON POST) and ``np-anotice-stock``
(one stock's news) answer through
:class:`~cnequity.sources.eastmoney_client.EastMoneyClient`, which keeps the
proxy route, the shared pacing and cooldown and the host guard. A request is
sent once, as before: a refusal comes back as a ``FetchError`` carrying its
status, and a dropped connection raises the client's own ``httpx`` error
unchanged.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

from cnequity.domain.source_routes import disabled_reason
from equitylake_core.source import FetchError, Policy, Request, Response

#: The core policy name of these hosts.
SOURCE = "eastmoney_app"
TIMEOUT_SECONDS = 30.0


def policy(client) -> Policy:
    """Requests sent through *client* (an ``EastMoneyClient``)."""

    def transport(
        url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
    ) -> Response:
        # An httpx error is not an OSError, so the core lets it through as is.
        if body is None:
            reply = client.get(url, timeout=TIMEOUT_SECONDS)
        else:
            reply = client.post(
                url,
                content=body,
                headers={"Content-Type": "application/json"},
                timeout=TIMEOUT_SECONDS,
            )
        return Response(reply.status_code, bytes(reply.content))

    return Policy(
        SOURCE,
        attempts=1,
        transport=transport,
        disabled=disabled_reason(getattr(client, "config", None), SOURCE),
    )


def get(url: str, *, key: str) -> Request:
    return Request(SOURCE, key, url)


def post(url: str, payload: Mapping, *, key: str) -> Request:
    return Request(SOURCE, key, url, body=json.dumps(dict(payload)).encode())


def json_object(request: Request, body: bytes) -> dict:
    try:
        decoded = json.loads(body)
    except ValueError as exc:
        raise FetchError(request, f"not JSON: {exc}") from exc
    if not isinstance(decoded, dict):
        raise FetchError(request, "the answer is not a JSON object")
    return decoded
