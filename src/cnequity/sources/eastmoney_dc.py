"""EastMoney datacenter reports on the core protocol: request, transport, paging.

The datacenter serves every report from one endpoint, paged by
``pageNumber``. What a page means is judged here, page by page, so a dataset
only says which report it wants and how a row becomes its own:

* ``pageSize`` is capped at 500 (a larger request silently returns 500 rows,
  and the short page would look like the last one).
* The first page's ``pages`` and ``count`` say how much is coming. A later
  page that answers 返回数据为空 before that is not the end of the report but
  a transient refusal (margin_trading 2026-07-02/03 lost rows at a 500×k
  boundary this way), so it is asked again.
* 服务器繁忙 arrives as a 200 and is asked again; 请求过于频繁 is the
  datacenter throttling this IP, which opens the shared cooldown at once.
* A report needing more than 100 pages cannot be read without re-anchoring
  the filter (``pageNumber`` is capped at 100). Datasets that need that still
  use ``cnequity.adapters.eastmoney.datacenter.fetch_datacenter`` until they
  migrate; here it is refused.

Requests go through :class:`~cnequity.adapters.eastmoney.em_auth.EastMoneyClient`,
which keeps what the core fetcher does not: the proxy route, the shared
cross-process pacing and cooldown, the anti-bot cookie. The core policy
therefore paces nothing itself.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any
from urllib.parse import quote

import httpx

from cnequity.adapters.eastmoney.common import DATACENTER_BASE
from cnequity.domain.http_policy import SourceCoolingDown, record_business_refusal
from equitylake_core.source import FetchError, Policy, Request, Response, Retry

#: The core policy name of datacenter requests.
SOURCE = "eastmoney_dc"
MAX_PAGE_SIZE = 500
MAX_PAGE_NUMBER = 100
_EMPTY_RESULT_MESSAGES = frozenset({"返回数据为空"})
_BUSY_MESSAGES = ("服务器繁忙", "系统繁忙", "请求过于频繁")
_THROTTLED = "请求过于频繁"
#: How a busy answer's :class:`Retry` reason starts, so :func:`settle` can find it.
BUSY = "busy"
_PAGE = re.compile(r"pageNumber=(\d+)")
_SIZE = re.compile(r"pageSize=(\d+)")


class RouteDown(RuntimeError):
    """The route to EastMoney is down (refused, timed out, proxy dead, edge 5xx).

    Asking again spends the backoff and fails the same way, so it is not
    retried; see ``em_auth.is_transport_fail_fast``.
    """

    reason_code = "source_unavailable"


def report_request(
    report: str,
    columns: str,
    *,
    key: str,
    filter_expr: str = "",
    page_size: int = MAX_PAGE_SIZE,
    sort_columns: str | None = None,
    sort_types: str | None = None,
    cells: tuple[tuple[str, str], ...] = (),
) -> Request:
    """Page 1 of *report*; :func:`following` names the pages after it.

    The query string is written out rather than left to ``params``: ``>`` and
    ``<`` in a filter must reach the server as ``%3E``/``%3C`` while ``(``,
    ``)`` and ``=`` stay literal, the form the datacenter has always accepted.
    """
    query = (
        f"reportName={report}"
        f"&columns={quote(columns, safe=',')}"
        f"&pageSize={min(page_size, MAX_PAGE_SIZE)}"
        "&pageNumber=1"
    )
    if filter_expr:
        query += f"&filter={quote(filter_expr, safe='()=')}"
    if sort_columns:
        query += f"&sortColumns={sort_columns}&sortTypes={sort_types or '-1'}"
    return Request(SOURCE, f"{key}:p1", f"{DATACENTER_BASE}?{query}", cells=cells)


def page_number(request: Request) -> int:
    return int(_PAGE.search(request.url).group(1))


def _page_size(request: Request) -> int:
    return int(_SIZE.search(request.url).group(1))


def _payload(request: Request, body: bytes) -> dict:
    try:
        payload = json.loads(body)
    except ValueError as exc:
        raise FetchError(request, f"not JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise FetchError(request, "the answer is not a JSON object")
    return payload


def _count(request: Request, result: Mapping[str, Any], field: str) -> int | None:
    value = result.get(field)
    if value is None:
        return None
    if isinstance(value, bool) or not (
        isinstance(value, int) or (isinstance(value, str) and value.strip().isdigit())
    ):
        raise FetchError(request, f"invalid {field}={value!r}")
    return int(value)


def records(request: Request, body: bytes) -> list[dict]:
    """The rows one page holds; an empty answer (返回数据为空) holds none."""
    payload = _payload(request, body)
    if payload.get("success") is False:
        return []
    result = payload.get("result")
    if not isinstance(result, dict):
        raise FetchError(request, "success without a result object")
    data = result.get("data")
    if data is None:
        return []
    if not isinstance(data, list) or any(not isinstance(item, dict) for item in data):
        raise FetchError(request, "result.data is not a list of objects")
    return data


def following(request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
    """The page after *request*, judged against what the first page declared."""
    payload = _payload(request, body)
    page = page_number(request)
    first = payload if not earlier else _payload(request, earlier[0])
    declared = first.get("result") if isinstance(first.get("result"), dict) else {}
    pages = _count(request, declared, "pages") if declared else None
    count = _count(request, declared, "count") if declared else None
    if payload.get("success") is False:
        message = str(payload.get("message") or "")
        if any(token in message for token in _BUSY_MESSAGES):
            raise Retry(f"{BUSY}: {message} on page {page}")
        if message in _EMPTY_RESULT_MESSAGES:
            if earlier and pages is not None and page <= pages:
                raise Retry(f"empty response on page {page}/{pages}")
            return None
        raise FetchError(request, f"rejected: {message} (code={payload.get('code')})")
    batch = records(request, body)
    if batch and (pages == 0 or count == 0):
        raise FetchError(request, "declared no rows but returned some")
    seen = sum(len(records(request, b)) for b in earlier) + len(batch)
    if count is not None and seen > count:
        raise FetchError(request, f"returned {seen} rows, more than the declared {count}")
    size = _page_size(request)
    if pages is not None:
        if page >= pages:
            return None
        if len(batch) < size:
            raise FetchError(
                request, f"page {page}/{pages} returned {len(batch)} rows (expected {size})"
            )
    elif len(batch) < size:
        return None
    if page >= MAX_PAGE_NUMBER:
        raise FetchError(request, f"needs more than {MAX_PAGE_NUMBER} pages (count={count})")
    base = request.key.rsplit(":p", 1)[0]
    return replace(
        request,
        key=f"{base}:p{page + 1}",
        url=_PAGE.sub(f"pageNumber={page + 1}", request.url),
    )


def _throttled(body: bytes) -> bool:
    """Whether *body* is the datacenter's 请求过于频繁 refusal (a small JSON object)."""
    if len(body) > 4096:
        return False
    try:
        payload = json.loads(body)
    except ValueError:
        return False
    return (
        isinstance(payload, dict)
        and payload.get("success") is False
        and _THROTTLED in str(payload.get("message") or "")
    )


def policy(client, *, attempts: int = 3) -> Policy:
    """Datacenter requests sent through *client* (an ``EastMoneyClient``).

    Three attempts by default, as before; a long sweep that would lose many
    pages to one busy answer may ask for more. The client paces and cools
    down across processes, so the core does not pace on top of it.
    """
    from cnequity.adapters.eastmoney.em_auth import is_transport_fail_fast

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        try:
            reply = client.get(url)
        except SourceCoolingDown:
            raise
        except httpx.HTTPError as exc:
            if is_transport_fail_fast(exc):
                raise RouteDown(f"EastMoney datacenter unreachable: {exc}") from exc
            raise OSError(f"{type(exc).__name__}: {exc}") from exc
        if reply.status_code >= 500:
            raise RouteDown(f"EastMoney datacenter edge answered HTTP {reply.status_code}")
        body = bytes(reply.content)
        if reply.status_code == 200 and _throttled(body):
            # Throttling this IP outright: every other process stops too.
            record_business_refusal(getattr(client, "config", None), SOURCE, kind="rate_limited")
            raise SourceCoolingDown("EastMoney datacenter 报告请求过于频繁；共享冷却已开启")
        return Response(reply.status_code, body)

    return Policy(SOURCE, attempts=attempts, transport=transport)


def walk_kept(fetcher, request: Request) -> tuple[list[tuple[Request, bytes]], Exception | None]:
    """Every page of *request* under :func:`following`, and the failure that ended it early.

    Unlike ``Fetcher.walk`` the pages read before a failure are returned with
    it: a sweep that publishes the rows it has while its window stays owed
    needs them. The failure is a ``FetchError``, or the ``RouteDown`` /
    ``SourceCoolingDown`` the transport raised.
    """
    pages: list[tuple[Request, bytes]] = []
    current: Request | None = request
    while current is not None:
        named: dict[str, Request | None] = {}

        def check(body: bytes, page: Request = current, named: dict = named) -> None:
            named["next"] = following(page, body, [earlier for _, earlier in pages])

        try:
            body = fetcher.fetch(current, check=check)
        except (FetchError, RouteDown, SourceCoolingDown) as exc:
            return pages, exc
        pages.append((current, body))
        current = named["next"]
    return pages, None


def settle(client, failed: list[FetchError]) -> None:
    """After a gather: busy through every attempt is throttling, so stop asking for the day."""
    from cnequity.adapters.eastmoney import host_guard

    for failure in failed:
        if failure.status == 200 and str(failure).split(": ", 1)[-1].startswith(f"retry: {BUSY}"):
            host_guard.trip(getattr(client, "config", None), failure.request.url, str(failure))
            return
