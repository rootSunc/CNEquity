"""Tencent's public quote host (``qt.gtimg.cn``) on the core protocol: the transport.

The host needs no key and no referer. Requests go under the shared
``tencent`` pacing lease and each answer is recorded in the source health
ledger; a request is sent once, and the realtime client moves to the next
source when it fails. The body is GBK text, one ``v_<code>="..."`` line per
known code.
"""

from __future__ import annotations

import httpx

from cnequity.sources import leased
from equitylake_core.source import Policy

#: The core policy name and pacing lane of Tencent requests.
SOURCE = "tencent"
QUOTE_URL = "https://qt.gtimg.cn/q="
HEADERS = {"User-Agent": "Mozilla/5.0"}
TIMEOUT_SECONDS = 10.0


def policy(config, client: httpx.Client | None = None, *, concurrency: int = 1) -> Policy:
    """Tencent requests under *config*'s ``tencent`` lease, on *client* or one each."""
    send = leased.over_httpx(client, headers=HEADERS, timeout=TIMEOUT_SECONDS)
    return leased.policy(config, SOURCE, send, timeout=TIMEOUT_SECONDS, concurrency=concurrency)
