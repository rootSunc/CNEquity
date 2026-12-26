"""CNINFO (巨潮资讯) on the core protocol: the transport.

Every request takes the shared CNINFO lease (``domain.rate_limit.source_request``),
so the daily walk, the repairs that read the same site and other processes
never ask at once, and a refusal it records cools every CNINFO caller. The
core policy keeps the retries: a 5xx or a dropped connection is asked again
with its backoff.
"""

from __future__ import annotations

import httpx

from cnequity.sources import leased
from equitylake_core.source import Policy

#: The core policy name of CNINFO requests, and its pacing lane.
SOURCE = "cninfo"
HEADERS = {"User-Agent": "Mozilla/5.0"}
#: Attempts per request: deep pages of a dense day time out (504) often
#: enough that three tries lost a 16-hour walk; six have held.
ATTEMPTS = 6


def policy(config, client: httpx.Client | None = None) -> Policy:
    """CNINFO requests under *config*'s shared lease, on *client* or one each."""
    send = leased.over_httpx(client, headers=HEADERS, timeout=30.0)
    return leased.policy(
        config, SOURCE, send, attempts=ATTEMPTS, timeout=30.0, expected_json=lambda _body: True
    )
