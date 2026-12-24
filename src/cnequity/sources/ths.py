"""同花顺's public pages (10jqka) on the core protocol: the transport and formats.

Three hosts, three lanes, one concurrency family (``ths``):

* ``d.10jqka.com.cn`` K-line files (``ths``): JSONP, unauthenticated.
* ``q.10jqka.com.cn`` board list pages (``ths_pages``), paced slower.
* ``data.10jqka.com.cn`` money-flow pages (``ths_data``): each request needs a
  fresh ``hexin-v`` token (:mod:`cnequity.sources.ths_hexin`), GBK HTML tables.
* ``basic.10jqka.com.cn`` company pages (``ths_bonus``): GB18030 HTML.

Each request takes the lane's shared pacing lease and is recorded in the source
health ledger. 401 and 403 are the token gate: never asked again, and a 401
opens the shared refusal record. 404 is a file that does not exist (a board
younger than the year asked for), also not asked again. A transport error or a
5xx is asked again: K-lines three times with a growing pause, money-flow pages
twice, as before.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from typing import Any

import httpx

from cnequity.sources.network import resending
from equitylake_core.source import Fetcher, FetchError, Policy, Request, Response

SOURCE = "ths"
PAGES = "ths_pages"
DATA = "ths_data"
BONUS = "ths_bonus"
_PAGE_HOST = "q.10jqka.com.cn"
_DATA_HOST = "data.10jqka.com.cn"
_BONUS_HOST = "basic.10jqka.com.cn"
LANES = (SOURCE, PAGES, DATA, BONUS)
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"
)
HEADERS = {"User-Agent": UA, "Referer": "https://q.10jqka.com.cn/"}
TIMEOUT_SECONDS = 20.0


class ThsError(RuntimeError):
    """A 同花顺 request did not get a usable answer."""


class ThsNotFoundError(ThsError):
    """HTTP 404: the file does not exist (e.g. a year before a board was listed)."""


def lane_of(url: str) -> str:
    host = httpx.URL(url).host or ""
    if host == _DATA_HOST:
        return DATA
    if host == _BONUS_HOST:
        return BONUS
    return PAGES if host == _PAGE_HOST else SOURCE


def policy(config, lane: str, *, client: httpx.Client | None = None) -> Policy:
    """Requests on *lane* under *config*'s pacing; *client* for tests."""
    from equitylake_core.http_policy import record_business_refusal, record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        sent = dict(headers)
        if lane == DATA:
            from cnequity.sources.ths_hexin import hexin_v

            token = hexin_v(config)
            # The page's own ranking (``/funds/ggzjl/``) is its referer.
            section = httpx.URL(url).path.split("/")[2]
            sent = {
                "User-Agent": UA,
                "hexin-v": token,
                "Cookie": f"v={token}",
                "Referer": f"http://{_DATA_HOST}/funds/{section}/",
                "X-Requested-With": "XMLHttpRequest",
            }
        elif lane == BONUS:
            sent["Referer"] = f"https://{_BONUS_HOST}/"
        own = client is None
        http = client or httpx.Client(
            timeout=TIMEOUT_SECONDS,
            follow_redirects=True,
            # The money-flow pages always went direct, never via an env proxy.
            trust_env=lane != DATA,
        )
        try:
            with source_request(config, lane):
                try:
                    reply = http.get(url, headers=sent)
                except httpx.HTTPError as exc:
                    raise OSError(f"{type(exc).__name__}: {exc}") from exc
                record_http_response(config, lane, reply)
        finally:
            if own:
                http.close()
        if reply.status_code == 401:
            record_business_refusal(config, lane, kind="public_token_gate")
        return Response(reply.status_code, bytes(reply.content))

    return Policy(
        lane,
        # A bare call (no config) has no shared lease, so it paces itself.
        min_interval=0.0 if config is not None else _BARE_INTERVALS[lane],
        attempts=2 if lane == DATA else 3,
        headers=HEADERS,
        transport=resending(transport),
    )


_BARE_INTERVALS = {SOURCE: 1.0, PAGES: 3.0, DATA: 3.0, BONUS: 3.0}
_bare: Fetcher | None = None


def fetcher(config, *, client: httpx.Client | None = None) -> Fetcher:
    """A fetcher for every lane; one shared by bare calls, so their pacing holds."""
    global _bare
    if config is None and client is None:
        if _bare is None:
            _bare = Fetcher({lane: policy(None, lane) for lane in LANES})
        return _bare
    return Fetcher({lane: policy(config, lane, client=client) for lane in LANES})


def request(url: str, *, key: str | None = None) -> Request:
    return Request(lane_of(url), key or url, url)


def get_bytes(url: str, *, config, fetch: Fetcher | None = None) -> bytes:
    """The body of *url*'s answer; :class:`ThsError` (or :class:`ThsNotFoundError`) otherwise."""
    req = request(url)
    try:
        return (fetch or fetcher(config)).fetch(req)
    except FetchError as exc:
        if exc.status == 404:
            raise ThsNotFoundError(f"{url} -> HTTP 404 (no data for this period)") from exc
        if exc.status in (401, 403):
            raise ThsError(f"{url} -> HTTP {exc.status} (token-gated endpoint)") from exc
        raise ThsError(f"{url} failed: {exc}") from exc


def get_text(url: str, *, config) -> str:
    """*url*'s answer as text: UTF-8 (the K-line files), else GBK (the list pages)."""
    body = get_bytes(url, config=config)
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return body.decode("gbk", errors="replace")


def unwrap_jsonp(text: str) -> dict[str, Any]:
    start, end = text.find("("), text.rfind(")")
    if start < 0 or end <= start:
        raise ThsError("unrecognised JSONP payload")
    return json.loads(text[start + 1 : end])


def finite_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"non-finite numeric value: {value!r}")
    return parsed
