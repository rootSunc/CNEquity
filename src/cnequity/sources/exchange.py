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

from cnequity.sources import leased
from equitylake_core.source import Policy

#: The core policy name of exchange requests, and their pacing lane.
SOURCE = "exchange"
#: One request and two more after a dropped connection.
ATTEMPTS = 3


def policy(
    config,
    client: httpx.Client,
    *,
    referer: str | None = None,
    source: str = SOURCE,
    headers: Mapping[str, str] | None = None,
) -> Policy:
    """Exchange GETs on *client* under *config*'s shared lease, with *referer* when given.

    *source* names the pacing lane: ``exchange``, or another official
    publisher's (``cni``, ``sw``), which share this transport.
    """
    sent = {**(headers or {}), **({"Referer": referer} if referer else {})}
    return leased.policy(
        config,
        source,
        leased.over_httpx(client, headers=sent),
        attempts=ATTEMPTS,
        lost=httpx.TransportError,
    )


def full_url(url: str, params: Mapping[str, str] | None = None) -> str:
    """*url* with *params* merged into its query, as it goes on the wire."""
    return str(httpx.URL(url).copy_merge_params(dict(params))) if params else url


def get(
    config,
    url: str,
    *,
    params: Mapping[str, str] | None = None,
    referer: str | None = None,
    client: httpx.Client | None = None,
    source: str = SOURCE,
    headers: Mapping[str, str] | None = None,
    archive=None,
    key: str | None = None,
) -> bytes:
    """The body of one exchange GET on the core protocol; ``FetchError`` on a refusal.

    *archive* keeps the answer (a ``PayloadArchive``) under *key*, the URL by default.
    """
    from equitylake_core.source import Fetcher, Request

    own = client is None
    http = client or httpx.Client(timeout=60.0, headers={"User-Agent": "Mozilla/5.0"})
    try:
        target = full_url(url, params)
        fetcher = Fetcher(
            {source: policy(config, http, referer=referer, source=source, headers=headers)},
            archive=archive,
        )
        return fetcher.fetch(Request(source, key or target, target))
    finally:
        if own:
            http.close()


def impersonated_get(
    config,
    url: str,
    *,
    headers: Mapping[str, str],
    params: Mapping[str, str] | None = None,
    session=None,
    attempts: int = 1,
    timeout: float = 30.0,
    source: str = SOURCE,
) -> bytes:
    """One exchange GET as Chrome (curl_cffi), on the core protocol.

    The pages that drop a plain TLS handshake (the SSE/SZSE list and report
    pages) are sent this way. *session* is a curl_cffi ``Session`` (or the
    ``requests`` module) the caller holds across pages; sent once unless
    *attempts* says otherwise. A refusal raises ``FetchError``.
    """
    from equitylake_core.source import Fetcher, Request

    send = leased.over_chrome(session, headers=headers, timeout=timeout)
    asked = leased.policy(config, source, send, attempts=attempts, timeout=timeout, lost=Exception)
    target = full_url(url, params)
    return Fetcher({source: asked}).fetch(Request(source, target, target))


class Body:
    """A body read on the core protocol, with the accessors the readers used."""

    def __init__(self, content: bytes):
        self.content = content

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", errors="replace")

    def json(self):
        import json

        return json.loads(self.content)
