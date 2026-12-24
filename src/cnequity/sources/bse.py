"""The Beijing Stock Exchange quotation board on the core source protocol.

The BSE quotation page exposes a paginated end-of-day snapshot of the listed
board: 20 rows a page, each with OHLCV, turnover, name and its own session date
(``hqjsrq``). It is a *current* snapshot with no date parameter, so a reader
passes the session it expects and rejects rows stamped for another.

Reading it takes a session: a landing page sets the WAF cookie (it may answer
a same-URL redirect, which is not followed), then each page is a form POST. A
page that answers with a redirect means the cookie was refreshed; the landing
page is asked again and the page once more.

The session impersonates Chrome's TLS handshake (:func:`session`). Since
about 2026-12-16 the site's WAF answers 403 to the landing page for any
python TLS client, whatever its headers (httpx with a browser's full header
set included), while curl_cffi as Chrome walks the whole board (360 rows,
checked 2026-12-20).

``trading_status`` reads the board first in a daily run, then ``daily_bars``
and ``instruments``. Each page is kept in the raw archive
(``meta/raw/exchange_boards``, with the SSE and SZSE boards) and a complete
board for the expected session, every page no older than ``REUSE_SECONDS``,
stands in for a new walk. That replaces the five-minute JSON copy the old
reader kept in ``meta/source_cache/bse``.
"""

from __future__ import annotations

import json
import logging
import re
import urllib.parse
from collections.abc import Mapping
from contextlib import nullcontext
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

from cnequity.domain.symbols import is_all_a_symbol
from cnequity.sources import exchange_boards
from cnequity.sources.network import resending
from equitylake_core.source import Fetcher, FetchError, Policy, Request, Response

logger = logging.getLogger(__name__)

#: The core policy name of BSE requests, and their pacing lane.
SOURCE = "bse"
REUSE_SECONDS = exchange_boards.REUSE_SECONDS

_BASE_URL = "https://www.bse.cn"
_QUOTATION_PAGE = f"{_BASE_URL}/nq/quotation.html"
_QUOTATION_API = f"{_BASE_URL}/nqhqController/nqhq_en.do"
_PAGE_SIZE = 20
_MAX_PAGES = 100
_REDIRECTS = {301, 302, 307, 308}
_CALLBACK_RE = re.compile(r"^[A-Za-z_$][\w$]*\((.*)\);?$", re.DOTALL)
_HEADERS = {
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Referer": _QUOTATION_PAGE,
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
}


class BseMarketDataError(RuntimeError):
    """Raised when the official BSE quotation response is unusable."""


class BseBoardNotKept(BseMarketDataError):
    """A past session was asked for, and no complete board was kept for it."""


def _parse_jsonp(text: str) -> Any:
    payload = text.strip()
    match = _CALLBACK_RE.fullmatch(payload)
    if match:
        payload = match.group(1)
    try:
        return json.loads(payload)
    except json.JSONDecodeError as exc:
        raise BseMarketDataError(
            f"BSE quotation response is not valid JSON/JSONP: {text[:120]!r}"
        ) from exc


def _parse_page(text: str) -> tuple[list[dict[str, Any]], int]:
    payload = _parse_jsonp(text)
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise BseMarketDataError("BSE quotation response has no page object")
    page = payload[0]
    content = page.get("content")
    if content is None:
        raise BseMarketDataError("BSE quotation response is missing content")
    if not isinstance(content, list) or not all(isinstance(row, dict) for row in content):
        raise BseMarketDataError("BSE quotation content is not a list of objects")
    if "totalElements" not in page:
        raise BseMarketDataError("BSE quotation response is missing totalElements")
    try:
        total = int(page["totalElements"])
    except (TypeError, ValueError) as exc:
        raise BseMarketDataError("BSE quotation totalElements is invalid") from exc
    if total < 0 or (content and total == 0):
        raise BseMarketDataError("BSE quotation totalElements contradicts page content")
    return content, total


def parse_date(value: object) -> date | None:
    text = str(value or "").strip()
    if len(text) != 8 or not text.isascii() or not text.isdigit():
        return None
    try:
        return datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        return None


def _request_data(page: int) -> dict[str, object]:
    """One BSE board page; also used by the bounded reachability probe."""
    return {
        "page": page,
        "type_en": '["B"]',
        "sortfield": "hqcjsl",
        "sorttype": "desc",
        "xxfcbj_en": "[2]",
        "zqdm": "",
    }


def page_request(page: int, label: str) -> Request:
    """Board page *page*; *label* names the session it is read for (the archive key)."""
    return Request(
        SOURCE,
        f"bse_board-{label}-p{page}",
        _QUOTATION_API,
        params=(("page", str(page)),),
        body=urllib.parse.urlencode(_request_data(page)).encode(),
    )


def _landing() -> Request:
    return Request(SOURCE, "bse_landing", _QUOTATION_PAGE, archive=False)


def session():
    """A Chrome-impersonating HTTP session that keeps the WAF cookie and follows no redirect."""
    from curl_cffi import requests as cr

    return cr.Session(impersonate="chrome", headers=_HEADERS, timeout=20.0, allow_redirects=False)


def policy(config, client) -> Policy:
    """BSE requests under *config*'s shared lease, on *client* (which keeps the cookie).

    *client* is a :func:`session`, or anything with its ``get(url)`` and
    ``post(url, data=...)`` (an offline test's transport).
    """
    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(
        url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
    ) -> Response:
        # The page parameter travels in the form body; the archive's copy in
        # the URL is only a label.
        url = url.split("?", 1)[0]
        with source_request(config, SOURCE):
            try:
                if body is None:
                    reply = client.get(url)
                else:
                    form = dict(urllib.parse.parse_qsl(body.decode(), keep_blank_values=True))
                    reply = client.post(url, data=form)
            except Exception as exc:  # noqa: BLE001 — no answer: the fetcher decides
                raise OSError(f"{type(exc).__name__}: {exc}") from exc
            record_http_response(config, SOURCE, reply, expected_json=body is not None)
        return Response(int(getattr(reply, "status_code", 200)), bytes(reply.content))

    return Policy(SOURCE, attempts=1, timeout=20.0, transport=resending(transport))


def _distinct_securities(rows: list[dict[str, Any]]) -> bool:
    # Pages are ordered by volume. A symbol repeated at a page boundary
    # can conceal a missing name even when the reported row count agrees.
    codes = {str(row.get("hqzqdm") or "").strip() for row in rows}
    return len(codes) == len(rows) and all(
        code.isascii() and is_all_a_symbol(code, "BJ") for code in codes
    )


def _complete_session(rows: list[dict[str, Any]], total: int, day: date) -> bool:
    return (
        bool(total)
        and len(rows) == total
        and _distinct_securities(rows)
        and all(parse_date(row.get("hqjsrq")) == day for row in rows)
    )


#: How long after its session a board kept for it can still be replayed: one
#: walked the next morning, before the open, or over a long holiday.
REPLAY_DAYS = 8


def _kept_board(
    archive, day: date, *, replay: bool = False
) -> tuple[list[dict[str, Any]], int] | None:
    """A complete board for *day* from kept pages, or ``None``.

    A live read takes pages kept in the last few minutes only. A *replay*
    takes any kept for *day*, from the days after it its walk can have run on.
    """
    if replay:
        now = datetime.combine(day + timedelta(days=REPLAY_DAYS), time.min, tzinfo=timezone.utc)
        max_age = float((REPLAY_DAYS + 1) * 86400)
    else:
        now, max_age = None, float(REUSE_SECONDS)
    rows: list[dict[str, Any]] = []
    total = 0
    for page in range(_MAX_PAGES):
        body = archive.fresh(SOURCE, page_request(page, day.isoformat()).key, max_age, now=now)
        if body is None:
            return None
        try:
            page_rows, page_total = _parse_page(body.decode("utf-8", "replace"))
        except BseMarketDataError:
            return None
        if total and page_total and total != page_total:
            return None
        total = page_total or total
        rows.extend(page_rows)
        if not page_rows or len(rows) >= total:
            break
    return (rows, total) if _complete_session(rows, total, day) else None


def _walk(fetcher: Fetcher, config, label: str) -> tuple[list[dict[str, Any]], int]:
    from equitylake_core.http_policy import record_request_event

    def land() -> None:
        # The landing page sets the WAF cookie. It may answer 302 to the same
        # URL; that redirect loops on some overseas CDNs, and the cookie is
        # enough for the JSONP endpoint.
        try:
            fetcher.fetch(_landing())
        except FetchError as exc:
            if exc.status not in _REDIRECTS:
                raise

    land()
    rows: list[dict[str, Any]] = []
    total = 0
    first_page = True
    page = 0
    while first_page or page * _PAGE_SIZE < total:
        if page >= _MAX_PAGES:
            raise BseMarketDataError("BSE quotation pagination exceeded safety limit")
        request = page_request(page, label)
        try:
            body = fetcher.fetch(request)
        except FetchError as exc:
            if exc.status not in _REDIRECTS:
                raise
            # The site occasionally refreshes its WAF cookie with a same-URL
            # redirect. Re-establish the page cookie once; never follow an
            # arbitrary Location header into another endpoint.
            land()
            record_request_event(config, SOURCE, "retry")
            body = fetcher.fetch(request)
        page_rows, page_total = _parse_page(body.decode("utf-8", "replace"))
        if total and page_total and page_total != total:
            raise BseMarketDataError(
                f"BSE quotation totalElements changed during pagination ({total} -> {page_total})"
            )
        # An empty tail page reports zero; keep the last real figure so it
        # cannot erase the number the walk is being measured against.
        total = page_total or total
        rows.extend(page_rows)
        if not page_rows:
            if page * _PAGE_SIZE < total:
                raise BseMarketDataError(
                    "BSE quotation pagination ended before the advertised total "
                    f"({page * _PAGE_SIZE}/{total} rows)"
                )
            break
        first_page = False
        page += 1
    if len(rows) > total or not _distinct_securities(rows):
        raise BseMarketDataError("BSE quotation board has invalid or duplicate securities")
    return rows, total


def read_board(
    *,
    client=None,
    config=None,
    expected_date: date | None = None,
    replay: bool = False,
) -> tuple[list[dict[str, Any]], int]:
    """Walk the whole quotation board, returning its raw rows and its own total.

    The board is a *current* snapshot with no date parameter, so this takes no
    session: callers filter on ``hqjsrq`` themselves. *expected_date* lets a
    complete kept board for that session stand in for a new walk.

    A walk that ends on an empty page before the advertised total is a
    truncated board and raises here. An *under-filled* page does not: the loop
    paginates by page offset, so it cannot see one. The returned total lets
    consumers enforce completeness before treating an absent security as
    evidence of a halt. A custom *client* is a transport boundary (notably in
    offline tests), so it neither reuses nor keeps answers.

    With *replay*, only a board kept for *expected_date* will do: the live
    board shows the latest session, so a past one with none kept raises
    :class:`BseBoardNotKept` instead of walking it.
    """
    from equitylake_core.http_policy import record_cache_reuse
    from equitylake_core.lock import LockLevel, exclusive_lock

    archive = (
        exchange_boards.archive_for(config, SOURCE)
        if client is None and expected_date is not None
        else None
    )
    label = expected_date.isoformat() if expected_date is not None else "current"
    lock = (
        exclusive_lock(
            config.meta_root / "locks" / exchange_boards.ARCHIVE / f"bse-{label}.lock",
            level=LockLevel.DATA,
        )
        if archive is not None
        else nullcontext()
    )
    with lock:
        if archive is not None:
            kept = _kept_board(archive, expected_date, replay=replay)
            if kept is not None:
                record_cache_reuse(config, SOURCE, "board_snapshot")
                return kept
        if replay:
            raise BseBoardNotKept(f"no complete BSE board kept for {label}")
        own = client is None
        http = client or session()
        try:
            fetcher = Fetcher({SOURCE: policy(config, http)}, archive=archive)
            return _walk(fetcher, config, label)
        finally:
            if own:
                http.close()
