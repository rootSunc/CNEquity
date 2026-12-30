"""Sina's public quote pages on the core protocol: the transport.

Requests go through :func:`sina_retry`, which keeps the vendor rules the
core fetcher does not: the shared pacing lease, a 429/456 that cools every
Sina lane, the 5xx backoff, and the health record of each answer. The
core policy therefore sends each request once.

The daily K-line has its own lane (``BARS``) and its callers run the retry
themselves — they keep a run-local circuit over it — so :func:`bars_policy`
only takes the lease and sends once; a refusal comes back as a
``FetchError`` carrying its status.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from typing import TypeVar

import httpx

from cnequity.domain.source_routes import disabled_reason
from cnequity.sources import leased
from cnequity.sources.network import resending
from equitylake_core import http_policy, rate_limit
from equitylake_core.source import Policy, Response

logger = logging.getLogger(__name__)
T = TypeVar("T")

#: The core policy name, and the pacing lane, of Sina requests.
SOURCE = "sina"
#: The lane of the daily K-line (``getKLineData``).
BARS = "sina_bars"
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn"}

# Sina's anti-abuse budget, in one place because three different sweeps hit it:
# the live BJ daily-bar fallback, delisted history recovery, and the domestic
# futures board. It answers HTTP 456 — not 429 — and it cools the *vendor*, not
# the endpoint, so a sweep that keeps asking after one strands the other lanes
# too. Anything here that is retried at all is retried after a cooldown, never
# immediately.
SINA_RETRY_STATUS_CODES = frozenset({429, 456, 500, 502, 503, 504})
SINA_RATE_LIMIT_STATUS_CODES = frozenset({429, 456})
SINA_FETCH_ATTEMPTS = 3
SINA_RATE_LIMIT_COOLDOWN_SECONDS = 30.0
SINA_RATE_LIMIT_CIRCUIT_SECONDS = 120.0


def sina_retry(
    config,
    lane: str,
    operation: Callable[[], T],
    *,
    describe: str,
    request_managed: bool = False,
    on_rate_limit: Callable[[int], None] | None = None,
    before_retry: Callable[[], None] | None = None,
) -> T:
    """Run one Sina request under the vendor's retry policy.

    Up to ``SINA_FETCH_ATTEMPTS`` tries. A 429/456 means Sina wants the whole
    vendor to slow down: every Sina lane is cooled for
    ``SINA_RATE_LIMIT_COOLDOWN_SECONDS`` (the next ``source_request`` waits it
    out) and the request is tried again. A 5xx waits ``retry_backoff_seconds``
    times the attempt number, at least one second. Anything else raises at once.

    Four sweeps used to write this loop, each a little differently: the delisted
    recovery answered a 456 by sleeping in its own thread and asking again, and
    two adapters retried a 5xx with no wait at all.

    ``request_managed``: *operation* takes its own ``source_request`` leases (an
    adapter that may make several wire calls); otherwise each try holds one on
    *lane*. ``on_rate_limit(status)`` runs before the cooldown and may raise to
    stop; ``before_retry()`` runs before every further try and may raise too.
    """
    for attempt in range(SINA_FETCH_ATTEMPTS):
        if attempt and before_retry is not None:
            before_retry()
        try:
            with nullcontext() if request_managed else rate_limit.source_request(config, lane):
                return operation()
        except Exception as exc:  # noqa: BLE001 - classified on the HTTP status below
            status = rate_limit.http_status_of(exc)
            if status not in SINA_RETRY_STATUS_CODES or attempt + 1 >= SINA_FETCH_ATTEMPTS:
                raise
            if status in SINA_RATE_LIMIT_STATUS_CODES:
                if on_rate_limit is not None:
                    on_rate_limit(status)
                if config is not None and hasattr(config, "defer_source"):
                    config.defer_source(lane, SINA_RATE_LIMIT_COOLDOWN_SECONDS)
                logger.warning(
                    "%s: Sina HTTP %s; cooling every Sina lane %.0fs before retry %d/%d",
                    describe,
                    status,
                    SINA_RATE_LIMIT_COOLDOWN_SECONDS,
                    attempt + 2,
                    SINA_FETCH_ATTEMPTS,
                )
                continue
            delay = max(float(getattr(config, "retry_backoff_seconds", 5)), 1.0) * (attempt + 1)
            logger.warning(
                "%s: transient Sina HTTP %s; retrying in %.1fs (%d/%d)",
                describe,
                status,
                delay,
                attempt + 2,
                SINA_FETCH_ATTEMPTS,
            )
            time.sleep(delay)
    raise AssertionError("unreachable")


def policy(
    config,
    client: httpx.Client | None = None,
    *,
    headers: Mapping[str, str] | None = None,
    concurrency: int = 1,
) -> Policy:
    """Sina requests under *config*'s shared pacing, on *client* or one each."""
    send = leased.over_httpx(
        client, headers=headers or HEADERS, timeout=30.0, follow_redirects=True
    )

    def transport(url: str, sent: Mapping[str, str], _timeout: float) -> Response:
        def get() -> httpx.Response:
            reply = send(url, sent, None)
            http_policy.record_http_response(config, SOURCE, reply)
            reply.raise_for_status()
            return reply

        try:
            # Each try of the retry takes the lease itself.
            return leased.response_of(sina_retry(config, SOURCE, get, describe=url.split("?")[0]))
        except httpx.HTTPStatusError as exc:
            return leased.response_of(exc.response)
        except httpx.HTTPError as exc:
            raise OSError(f"{type(exc).__name__}: {exc}") from exc

    return Policy(
        SOURCE,
        attempts=1,
        transport=resending(transport),
        concurrency=concurrency,
        disabled=disabled_reason(config, SOURCE),
    )


def bars_policy(
    config, client: httpx.Client, *, headers: Mapping[str, str] | None = None
) -> Policy:
    """K-line requests on the ``BARS`` lane, sent once on *client*; the caller retries."""
    return leased.policy(config, BARS, leased.over_httpx(client, headers=headers or HEADERS))
