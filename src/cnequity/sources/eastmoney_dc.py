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
  the filter (``pageNumber`` is capped at 100): :func:`following` refuses it,
  and :func:`walk_anchored` re-anchors on an ascending key column instead.
* A count that drifts up while a report is paged (rows republished between
  pages) is accepted while the distinct rows still fit it; more distinct rows
  than declared is refused.
* A timeout is a dead route, except right after a request that succeeded: then
  it is asked once more after a short pause (:func:`policy`), and an anchored
  walk that has read a page resumes from its last whole key
  (:func:`walk_anchored`).

Requests go through :class:`~cnequity.sources.eastmoney_client.EastMoneyClient`,
which keeps what the core fetcher does not: the proxy route, the shared
cross-process pacing and cooldown, the anti-bot cookie. The core policy
therefore paces nothing itself.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Mapping
from dataclasses import replace
from typing import Any
from urllib.parse import quote

import httpx

from cnequity.domain.source_routes import disabled_reason
from cnequity.sources.eastmoney_common import DATACENTER_BASE
from equitylake_core.http_policy import SourceCoolingDown, record_business_refusal
from equitylake_core.source import FetchError, Policy, Request, Response, Retry

logger = logging.getLogger(__name__)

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


#: The pause before asking a timed-out page again.
TIMEOUT_RETRY_PAUSE_SECONDS = 5.0
#: How often an anchored walk resumes after a timeout, and the pause before it.
RESUMES = 3
RESUME_PAUSE_SECONDS = 30.0


class RouteDown(RuntimeError):
    """The route to EastMoney is down (refused, timed out, proxy dead, edge 5xx).

    Asking again spends the backoff and fails the same way, so it is not
    retried; see ``em_auth.is_transport_fail_fast``. The one exception is a
    timeout right after a success (:func:`policy`).
    """

    reason_code = "source_unavailable"


def report_request(
    report: str,
    columns: str,
    *,
    key: str,
    filter_expr: str = "",
    page_size: int = MAX_PAGE_SIZE,
    trust_page_size: bool = False,
    sort_columns: str | None = None,
    sort_types: str | None = None,
    quote_columns: str = "",
    cells: tuple[tuple[str, str], ...] = (),
) -> Request:
    """Page 1 of *report*; :func:`following` names the pages after it.

    *page_size* is clamped to :data:`MAX_PAGE_SIZE` unless *trust_page_size*:
    only for a report measured to honour the larger size. One that quietly
    clamps it still fails loudly, since :func:`following` expects full pages
    of the size asked for.

    The query string is written out rather than left to ``params``: ``>`` and
    ``<`` in a filter must reach the server as ``%3E``/``%3C`` while ``(``,
    ``)`` and ``=`` stay literal, the form the datacenter has always accepted.
    """
    query = (
        f"reportName={report}"
        f"&columns={quote(columns, safe=',')}"
        f"&pageSize={page_size if trust_page_size else min(page_size, MAX_PAGE_SIZE)}"
        "&pageNumber=1"
    )
    if filter_expr:
        query += f"&filter={quote(filter_expr, safe='()=')}"
    if sort_columns:
        query += f"&sortColumns={sort_columns}&sortTypes={sort_types or '-1'}"
    if quote_columns:
        query += f"&quoteColumns={quote_columns}"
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
    return _records(request, _payload(request, body))


def _records(request: Request, payload: Mapping[str, Any]) -> list[dict]:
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


def _declared(request: Request, payload: Mapping[str, Any]) -> tuple[int | None, int | None]:
    """The ``pages`` and ``count`` a first page declares."""
    result = payload.get("result")
    if not isinstance(result, dict) or not result:
        return None, None
    return _count(request, result, "pages"), _count(request, result, "count")


class Paging:
    """:func:`following` for one walk, reading each page once.

    A page is judged by how many rows came before it. Parsing the earlier
    bodies again for every page made a walk quadratic: 23 pages of
    ``sector_members`` spent ten times as long on that as on reading them.
    What was read is kept with the body it came from, so a page asked again,
    or another walk's pages, are read afresh rather than miscounted.
    """

    def __init__(self, *, allow_count_overrun: bool = False) -> None:
        self.allow_count_overrun = allow_count_overrun
        self._rows: list[tuple[bytes, int]] = []
        self._first: tuple[bytes, tuple[int | None, int | None]] | None = None

    def _declares(self, request: Request, body: bytes) -> tuple[int | None, int | None]:
        if self._first is None or self._first[0] is not body:
            self._first = (body, _declared(request, _payload(request, body)))
        return self._first[1]

    def _row_count(self, request: Request, index: int, body: bytes) -> int:
        if index < len(self._rows) and self._rows[index][0] is body:
            return self._rows[index][1]
        rows = len(records(request, body))
        self._rows[index:] = [(body, rows)]
        return rows

    def __call__(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        payload = _payload(request, body)
        page = page_number(request)
        if earlier:
            pages, count = self._declares(request, earlier[0])
        else:
            pages, count = _declared(request, payload)
            self._first = (body, (pages, count))
        if payload.get("success") is False:
            message = str(payload.get("message") or "")
            if any(token in message for token in _BUSY_MESSAGES):
                raise Retry(f"{BUSY}: {message} on page {page}")
            if message in _EMPTY_RESULT_MESSAGES:
                if earlier and pages is not None and page <= pages:
                    raise Retry(f"empty response on page {page}/{pages}")
                return None
            raise FetchError(request, f"rejected: {message} (code={payload.get('code')})")
        batch = _records(request, payload)
        if batch and (pages == 0 or count == 0):
            raise FetchError(request, "declared no rows but returned some")
        before = sum(self._row_count(request, index, b) for index, b in enumerate(earlier))
        self._rows[len(earlier) :] = [(body, len(batch))]
        seen = before + len(batch)
        if count is not None and seen > count:
            distinct = {_signature(row) for b in earlier for row in records(request, b)}
            distinct |= {_signature(row) for row in batch}
            if len(distinct) > count and not self.allow_count_overrun:
                raise FetchError(
                    request,
                    f"returned {seen} rows ({len(distinct)} distinct), "
                    f"more than the declared {count}",
                )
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


def following(
    request: Request, body: bytes, earlier: list[bytes], *, allow_count_overrun: bool = False
) -> Request | None:
    """The page after *request*, judged against what the first page declared.

    *allow_count_overrun* accepts more distinct rows than the first page
    declared: a report that grows while it is paged (a peak disclosure day)
    has published more, and nothing is lost by keeping it; a shrinking one is
    still refused by the short-page check.

    This reads every earlier page again; a walk of many pages keeps one
    :class:`Paging` instead.
    """
    return Paging(allow_count_overrun=allow_count_overrun)(request, body, earlier)


def _signature(row: Mapping[str, Any]) -> str:
    return json.dumps(row, sort_keys=True, ensure_ascii=False, default=str, separators=(",", ":"))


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

    A timeout right after a request through *client* succeeded is asked once
    more after :data:`TIMEOUT_RETRY_PAUSE_SECONDS`; any other timeout, and a
    second one in a row, is :class:`RouteDown` at once. A blocked egress times
    out from its first request, so it still fails fast (``commodity_bars``
    once spent 151 s a run retrying one). A live route drops a page now and
    then: one in 9,847 requests over six hours (``top_holders`` backfill,
    2026-11-28), and with a 1 s timeout, 7 of 80 pages, every one answered
    when asked again (1.5-4.4 s). The state lives on *client*, so it lasts
    as long as the client does (one window, for the shareholder sweeps).
    """
    from cnequity.sources.eastmoney_client import is_transport_fail_fast

    def send(url: str, **kwargs):
        try:
            reply = client.get(url, **kwargs)
        except httpx.HTTPError:
            client.datacenter_answered = False
            raise
        # Only a plain 200 shows the route working; a refusal does not.
        client.datacenter_answered = reply.status_code == 200
        return reply

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        try:
            try:
                answered = getattr(client, "datacenter_answered", False)
                reply = send(url)
            except httpx.TimeoutException:
                if not answered:
                    raise
                time.sleep(TIMEOUT_RETRY_PAUSE_SECONDS)
                reply = send(url, _request_event="retry")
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

    return Policy(
        SOURCE,
        attempts=attempts,
        transport=transport,
        disabled=disabled_reason(getattr(client, "config", None), SOURCE),
    )


def walk_kept(
    fetcher, request: Request, judge=None, on_page=None
) -> tuple[list[tuple[Request, bytes]], Exception | None]:
    """Every page of *request* under :func:`following`, and the failure that ended it early.

    Unlike ``Fetcher.walk`` the pages read before a failure are returned with
    it: a sweep that publishes the rows it has while its window stays owed
    needs them. The failure is a ``FetchError``, or the ``RouteDown`` /
    ``SourceCoolingDown`` the transport raised.
    """
    pages: list[tuple[Request, bytes]] = []
    judge = judge or Paging()
    current: Request | None = request
    while current is not None:
        named: dict[str, Request | None] = {}

        def check(body: bytes, page: Request = current, named: dict = named) -> None:
            named["next"] = judge(page, body, [earlier for _, earlier in pages])

        try:
            body = fetcher.fetch(current, check=check)
        except (FetchError, RouteDown, SourceCoolingDown) as exc:
            return pages, exc
        pages.append((current, body))
        if on_page is not None:
            on_page(current, body)
        current = named["next"]
    return pages, None


class _Shard:
    """:func:`following` for one stretch of an anchored walk: page 100 ends it, marked as capped."""

    def __init__(self, *, allow_count_overrun: bool = False) -> None:
        self.capped = False
        self.paging = Paging(allow_count_overrun=allow_count_overrun)

    def __call__(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        if page_number(request) >= MAX_PAGE_NUMBER:
            payload = _payload(request, body)
            first = payload if not earlier else _payload(request, earlier[0])
            pages, _ = _declared(request, first)
            if payload.get("success") is not False and (pages is None or pages > MAX_PAGE_NUMBER):
                try:
                    return self.paging(request, body, earlier)
                except FetchError as exc:
                    if f"needs more than {MAX_PAGE_NUMBER} pages" not in str(exc):
                        raise
                self.capped = True
                return None
        return self.paging(request, body, earlier)


def _string_literal(value: str) -> str:
    """A datacenter string literal: double quotes (single-quoted strings are refused, 9501)."""
    return '"' + str(value).replace('"', '""') + '"'


def walk_anchored(
    fetcher,
    report: str,
    columns: str,
    *,
    key: str,
    base_filter: str,
    keyset_column: str,
    tiebreak: str | None = None,
    on_page=None,
    allow_count_overrun: bool = False,
    page_size: int | None = None,
    resumes: int = RESUMES,
    trust_order: bool = False,
    quote_columns: str = "",
) -> tuple[list[dict], int, Exception | None]:
    """All rows of *report* under *base_filter*, past the 100-page cap.

    Sorted ascending by *keyset_column*; when a stretch reaches page 100 the
    filter is re-anchored on the last key read (``column > key``) and paging
    starts again at page 1. The group of rows sharing that last key may have
    been cut by the cap, so it is read whole on its own (``column = key``) and
    replaces the cut tail. Each stretch must ascend and the next must start
    above the anchor. Predicates are adjacent (``(a)(b)``), never ``AND``: the
    datacenter accepts ``AND`` and silently drops what follows it.

    Returns the rows, the pages read, and the failure that ended the walk
    early (``None`` when complete); rows before a failure are kept, as in
    :func:`walk_kept`. *on_page(pages, rows)* hears each page as it arrives,
    with the totals so far. *allow_count_overrun* is :func:`following`'s.

    *tiebreak* is more ascending sort columns (comma-separated) for a report with several
    rows per key. Sorted by the key alone, the order inside a group is left to
    the server, and an ordinary page boundary that cuts a group can repeat
    one row and drop another: ``RPT_MAIN_ORGHOLD`` (one row per security and
    institution type) lost 12 of 38,229 rows that way over two quarters.

    *trust_order* accepts rows in any order: for saved answers, whose order the
    live read judged, or which an older query asked for unsorted.

    *page_size* asks for pages past :data:`MAX_PAGE_SIZE`, for a report
    measured to honour them (``report_request``'s *trust_page_size*).

    *quote_columns* asks the report to fill columns from its own quote service.

    A timeout after the walk has read a page is resumed up to *resumes* times,
    after :data:`RESUME_PAUSE_SECONDS`: the rows of the last key read may be
    cut, so they are dropped and the walk re-anchors after the key before it.
    One lost page then costs one stretch, not the window. A walk that has read
    nothing still fails at once (a blocked egress).
    """
    sizing = {} if page_size is None else {"page_size": page_size, "trust_page_size": True}
    sort_columns = keyset_column if tiebreak is None else f"{keyset_column},{tiebreak}"
    sort_types = ",".join("1" for _ in sort_columns.split(","))
    rows: list[dict] = []
    pages_read = 0
    seen_rows = 0

    def heard(page: Request, body: bytes) -> None:
        nonlocal pages_read, seen_rows
        pages_read += 1
        seen_rows += len(records(page, body))
        if on_page is not None:
            on_page(pages_read, seen_rows)

    bound: str | None = None
    resumed = 0
    # The rows a resume set aside to read again: kept if it never gets them.
    held: list[dict] = []

    def resume(failure: Exception) -> bool:
        nonlocal resumed
        if resumed >= resumes or not pages_read or not _timed_out(failure):
            return False
        resumed += 1
        logger.warning(
            "%s: resuming after %s (%d/%d): %s",
            key,
            bound or "the start",
            resumed,
            resumes,
            failure,
        )
        time.sleep(RESUME_PAUSE_SECONDS)
        return True

    while True:
        filter_expr = base_filter + (
            f"({keyset_column}>{_string_literal(bound)})" if bound is not None else ""
        )
        stretch_key = key if bound is None else f"{key}:after={bound}"
        if resumed:
            stretch_key += f":resume={resumed}"
        request = report_request(
            report,
            columns,
            key=stretch_key,
            filter_expr=filter_expr,
            sort_columns=sort_columns,
            sort_types=sort_types,
            quote_columns=quote_columns,
            **sizing,
        )
        shard = _Shard(allow_count_overrun=allow_count_overrun)
        pages, failure = walk_kept(fetcher, request, shard, heard)
        batch = [item for page, body in pages for item in records(page, body)]
        keys = [str(item.get(keyset_column) or "") for item in batch]
        problem = None
        if any(not value for value in keys):
            problem = f"a row without {keyset_column}"
        elif not trust_order and keys != sorted(keys):
            problem = f"rows not in ascending {keyset_column}"
        elif bound is not None and keys and keys[0] <= bound:
            problem = f"the stretch after {bound!r} starts at {keys[0]!r}"
        if problem is not None:
            rows.extend(batch)
            return rows, pages_read, FetchError(request, f"anchored walk: {problem}")
        if failure is not None:
            if not resume(failure):
                rows.extend(batch or held)
                return rows, pages_read, failure
            if batch:
                # Keep the keys read whole; the last one may have been cut.
                kept = len(batch) - _tail(keys)
                rows.extend(batch[:kept])
                held = batch[kept:]
                if kept:
                    bound = keys[kept - 1]
            continue
        rows.extend(batch)
        held = []
        if not shard.capped:
            return rows, pages_read, None
        anchor = keys[-1]
        tail = _tail(keys)
        if tail == len(keys):
            return (
                rows,
                pages_read,
                FetchError(
                    request, f"anchored walk: a whole stretch shares {keyset_column}={anchor!r}"
                ),
            )
        group_request = report_request(
            report,
            columns,
            key=f"{key}:at={anchor}",
            filter_expr=base_filter + f"({keyset_column}={_string_literal(anchor)})",
            sort_columns=sort_columns,
            sort_types=sort_types,
            quote_columns=quote_columns,
            **sizing,
        )
        group_pages, group_failure = walk_kept(
            fetcher, group_request, _Shard(allow_count_overrun=allow_count_overrun), heard
        )
        if group_failure is not None:
            if not resume(group_failure):
                return rows, pages_read, group_failure
            # Re-read the group as the head of the next stretch instead.
            held = rows[-tail:]
            del rows[-tail:]
            bound = keys[-tail - 1]
            continue
        group = [item for page, body in group_pages for item in records(page, body)]
        if not group or any(str(item.get(keyset_column) or "") != anchor for item in group):
            return (
                rows,
                pages_read,
                FetchError(
                    group_request,
                    f"anchored walk: the group {keyset_column}={anchor!r} came back wrong",
                ),
            )
        del rows[-tail:]
        rows.extend(group)
        bound = anchor


def _tail(keys: list[str]) -> int:
    """How many of *keys* at the end share the last one."""
    tail = 0
    for value in reversed(keys):
        if value != keys[-1]:
            break
        tail += 1
    return tail


def _timed_out(failure: Exception) -> bool:
    return isinstance(failure, RouteDown) and isinstance(failure.__cause__, httpx.TimeoutException)


def settle(client, failed: list[FetchError]) -> None:
    """After a gather: busy through every attempt is throttling, so stop asking for the day."""
    from cnequity.sources import eastmoney_host_guard as host_guard

    for failure in failed:
        if failure.status == 200 and str(failure).split(": ", 1)[-1].startswith(f"retry: {BUSY}"):
            host_guard.trip(getattr(client, "config", None), failure.request.url, str(failure))
            return
