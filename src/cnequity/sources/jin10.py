"""金十数据's 财经日历 (rili.jin10.com) on the core protocol: the transport.

The calendar host answers the web app only: without its ``x-app-id`` /
``x-version`` headers every request is refused. Requests go under the shared
``jin10`` pacing lease and each answer is recorded in the source health
ledger, as before; a request is sent once, as before (no retry). A body whose
``status`` is not 200 is a refusal, not an empty day.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

import httpx

from cnequity.sources.network import resending
from equitylake_core.source import FetchError, Policy, Request, Response

#: The core policy name and pacing lane of Jin10 requests.
SOURCE = "jin10"
BASE = "https://e0430d16720e4211b5e072c26205c890.z3c.jin10.com"
HEADERS = {
    "x-app-id": "rU6QIu7JHe2gOUeR",
    "x-version": "1.0.0",
    "Referer": "https://rili.jin10.com/",
    "User-Agent": "Mozilla/5.0",
}
TIMEOUT_SECONDS = 20.0


def policy(config, client: httpx.Client | None = None) -> Policy:
    """Jin10 requests under *config*'s ``jin10`` lease; *client* for tests."""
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

    return Policy(SOURCE, attempts=1, transport=resending(transport))


def request(path: str, params: Mapping[str, str], *, key: str) -> Request:
    return Request(SOURCE, key, f"{BASE}{path}", params=tuple(dict(params).items()))


def payload(request: Request, body: bytes) -> list[dict]:
    """The rows of one answer; a refusal (``status`` other than 200) raises."""
    try:
        decoded = json.loads(body)
    except ValueError as exc:
        raise FetchError(request, f"not JSON: {exc}") from exc
    if not isinstance(decoded, dict) or decoded.get("status") != 200:
        status = decoded.get("status") if isinstance(decoded, dict) else None
        raise FetchError(request, f"status {status!r}")
    rows = decoded.get("data") or []
    if not isinstance(rows, list):
        raise FetchError(request, "data is not a list")
    return [row for row in rows if isinstance(row, dict)]


def read(fetcher, request: Request) -> list[dict]:
    """The rows of *request*'s answer; a refusal is not kept as an answer."""
    return payload(request, fetcher.fetch(request, check=lambda body: payload(request, body)))


def fetcher(config, dataset: str, *, run_id: str | None, scope: str, client=None):
    """A fetcher whose answers go into *dataset*'s run capture under *scope*, when archived."""
    from cnequity.sources.archive import PayloadArchive
    from cnequity.sources.raw_capture import configured_archive
    from equitylake_core.source import Fetcher

    kept = configured_archive(config, dataset, run_id=run_id, request_scope=scope, source=SOURCE)
    archive = (
        None
        if kept is None
        else PayloadArchive(kept, dataset, source=SOURCE, run_id=run_id, request_scope=scope)
    )
    return Fetcher({SOURCE: policy(config, client)}, archive=archive)
