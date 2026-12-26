"""国家外汇管理局 (SAFE) 人民币汇率中间价 on the core protocol.

SAFE republishes the CFETS 9:15 central parity in one HTML table per query.
Measured 2026-12-19: a GET with ``startDate``/``endDate`` returns every row in
the window, newest first (2006..2026 in one 12 MB answer, ~250 rows a year
back to 1994-01-01); a plain client is answered, no challenge. The CFETS
original allows a one-year window and 50 rows a page, and a larger page was
refused with a WAF 403, which is why history comes from here.

Requests are paced under the ``safe`` lane and recorded in the source health
ledger.
"""

from __future__ import annotations

import re
from datetime import date
from urllib.parse import urlencode

from cnequity.sources import leased
from equitylake_core.source import FetchError, Policy, Request

#: The core policy name and pacing lane of SAFE requests.
SOURCE = "safe"
QUERY_URL = "https://www.safe.gov.cn/AppStructured/hlw/RMBQuery.do"
TIMEOUT_SECONDS = 120.0

_ROW_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S)
_CELL_RE = re.compile(r"<t[dh][^>]*>(.*?)</t[dh]>", re.S)
_NOISE_RE = re.compile(r"<[^>]+>|&nbsp;|-->|\s+")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def query_url(lo: date, hi: date) -> str:
    return f"{QUERY_URL}?{urlencode({'startDate': lo.isoformat(), 'endDate': hi.isoformat(), 'queryYN': 'true'})}"


def parse_table(request: Request, body: bytes) -> list[dict[str, str]]:
    """Each dated row as ``{"date": …, <currency header>: <cell>, ...}``.

    The header row names the currencies (``美元``, ``欧元`` …). A body with no
    header is refused, so a changed page cannot pass as an empty window.
    """
    text = body.decode("utf-8", "replace")
    header: list[str] | None = None
    rows: list[dict[str, str]] = []
    for raw in _ROW_RE.findall(text):
        cells = [_NOISE_RE.sub("", cell) for cell in _CELL_RE.findall(raw)]
        if len(cells) < 5:
            continue
        if header is None and "美元" in cells:
            header = cells
            continue
        if header is not None and _DATE_RE.match(cells[0]):
            rows.append({"date": cells[0], **dict(zip(header[1:], cells[1:], strict=False))})
    if header is None:
        raise FetchError(request, "人民币汇率中间价表没有表头")
    return rows


def policy(config) -> Policy:
    """SAFE requests: one attempt each; a failed window is asked on the next run."""
    send = leased.over_httpx(timeout=TIMEOUT_SECONDS, follow_redirects=True)
    return leased.policy(config, SOURCE, send)
