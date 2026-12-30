"""Fetching from a source, in three stages a market fills in two of.

1. **Plan.** The market turns what is missing into :class:`Request` objects:
   plain data, no network.
2. **Fetch.** The :class:`Fetcher` here sends them. Pacing, retries, the
   daily budget, the accounting and the raw archive are the same for every
   source and are done once, here.
3. **Parse.** The market turns a response body into rows: a pure function,
   testable on a saved body and replayable from the archive.

A source that pages says what the next request is from the body it got
(:meth:`Fetcher.pages`, or :meth:`Source.following` under :func:`gather`); the
core does not know any vendor's paging. A source whose requests fan out once
it has seen an answer (a query too large to page through is split by the
total its first page reports) drives that itself (:meth:`DrivenSource.answer`),
still sending every request through the fetcher. A body that arrives with status 200 but
is no answer yet (the server says it is busy, a page it promised comes back
empty) is judged by the source, which raises :class:`Retry` to have it asked
again under the policy's attempts.

A source whose requests need more than a plain GET (a session, a proxy, pacing
shared with other processes) brings its own transport in its :class:`Policy`.

A source that allows it is asked several requests at a time
(:meth:`Fetcher.fetch_all`, ``Policy.concurrency``). Pacing then counts the
moments requests start, whichever thread sends them, so a source never sees
more than one start per ``min_interval``. A fetcher given a ``pacing``
directory counts them across processes too: every fetcher pointed at the same
directory shares one lane per source, and a refusal for asking too often (429)
holds that lane back for all of them.
"""

from __future__ import annotations

import gzip
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Protocol

import polars as pl

from equitylake_core.rate_limit import RateLimiter

__all__ = [
    "Archive",
    "BudgetExhausted",
    "DrivenSource",
    "Fetcher",
    "FetchError",
    "gather",
    "Gathered",
    "http_transport",
    "PagedSource",
    "Policy",
    "ReplayFetcher",
    "Request",
    "Response",
    "Retry",
    "Source",
    "SourceDisabled",
    "Transport",
]

#: Statuses worth asking again for: throttling and the server's own failures.
RETRYABLE = frozenset({408, 425, 429, 500, 502, 503, 504})


class FetchError(RuntimeError):
    """A request did not get a usable answer; nothing was parsed from it."""

    def __init__(self, request: Request, reason: str, status: int | None = None):
        super().__init__(f"{request.source} {request.key}: {reason}")
        self.request = request
        self.status = status


class BudgetExhausted(FetchError):
    """The source's request budget for this run is spent; the rest stays a gap."""


class SourceDisabled(FetchError):
    """The market has switched the source off (``Policy.disabled``); nothing was sent."""


class Retry(Exception):
    """A 200 body that is not an answer yet: ask the same request again.

    Raised by a body check (:meth:`Fetcher.fetch`'s *check*, or
    :meth:`Source.following` under :func:`gather`); once the policy's attempts
    are spent the request ends in :class:`FetchError` with this as its reason.
    """


class Archive(Protocol):
    """Where :class:`Fetcher` keeps every response it receives.

    :class:`equitylake_core.raw.RawArchive` is one; a market with its own
    archive passes an object with this method. An archive that also has
    ``fresh(source, key, max_age) -> bytes | None`` (the newest successful
    answer to *key* no older than *max_age* seconds) lets a request with
    :attr:`Request.reuse_within` be answered without asking the source.
    """

    def put(
        self,
        source: str,
        key: str,
        url: str,
        params: Mapping[str, str],
        status: int,
        body: bytes,
    ) -> Any: ...


@dataclass(frozen=True)
class Request:
    #: Names the :class:`Policy` to send it under.
    source: str
    #: What the request is for, unique within the source: the archive's lookup key.
    key: str
    url: str
    params: tuple[tuple[str, str], ...] = ()
    #: Whether the answer goes into the raw archive. Leave it out only for an
    #: answer that is large, asked for often, and can be asked for again with
    #: the same result (an official publisher's current view of filed documents).
    archive: bool = True
    #: The coverage cells, ``(period, entity)``, this request answers: what is
    #: recorded as answered empty when its rows hold none.
    cells: tuple[tuple[str, str], ...] = ()
    #: Sent as a POST body when given; a GET otherwise. The key must tell two
    #: bodies apart, because the archive records the key, not the body.
    body: bytes | None = None
    #: Seconds an archived answer to this key stays good enough to use instead
    #: of asking again: for a publisher whose pages change slowly and who
    #: should not be asked every run. ``None`` always asks. Pages that
    #: :meth:`Fetcher.walk` follows inherit it.
    reuse_within: float | None = None

    def with_params(self, **changes: str) -> Request:
        merged = {**dict(self.params), **changes}
        return replace(self, params=tuple(merged.items()))


@dataclass(frozen=True)
class Response:
    status: int
    body: bytes


#: ``transport(url, headers, timeout)`` sends a GET. A request with a body is
#: sent as ``transport(url, headers, timeout, body)``, a POST, so a transport
#: that is never given one may take three arguments.
Transport = Callable[..., Response]


@dataclass(frozen=True)
class Policy:
    """How one source may be asked."""

    name: str
    #: Seconds between two requests to the source.
    min_interval: float = 0.0
    #: Sent with every request and never archived: credentials go here.
    headers: Mapping[str, str] = field(default_factory=dict)
    #: Attempts per request, the first included.
    attempts: int = 4
    #: Requests this fetcher may send to the source in its lifetime; ``None`` is no limit.
    budget: int | None = None
    timeout: float = 60.0
    #: Requests that may be in flight at once in :meth:`Fetcher.fetch_all`.
    concurrency: int = 1
    #: How this source's requests are sent; ``None`` is the fetcher's own.
    transport: Transport | None = None
    #: Why the source may not be asked at all (its user switched it off);
    #: ``None`` when it may. A request to it then ends in
    #: :class:`SourceDisabled` before anything is sent, waited for or counted.
    disabled: str | None = None


def http_transport(
    url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
) -> Response:
    """One GET, or a POST of *body*, with the standard library.

    A status the server sent is a response, not an error.
    """
    request = urllib.request.Request(url, data=body, headers={"Accept-Encoding": "gzip", **headers})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            body, status = reply.read(), reply.status
            encoding = reply.headers.get("Content-Encoding")
    except urllib.error.HTTPError as exc:
        body, status, encoding = exc.read(), exc.code, exc.headers.get("Content-Encoding")
    if encoding == "gzip":
        body = gzip.decompress(body)
    return Response(status, body)


class Fetcher:
    """Sends requests under their source's policy and keeps count."""

    def __init__(
        self,
        policies: Mapping[str, Policy],
        *,
        archive: Archive | None = None,
        transport: Transport = http_transport,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        pacing: str | Path | None = None,
    ):
        self.policies = dict(policies)
        self.archive = archive
        #: Where processes asking the same sources share their pacing; ``None``: this fetcher only.
        self.pacing = None if pacing is None else Path(pacing)
        self._transport, self._clock = transport, clock
        self._sleep = sleep or time.sleep
        #: When the last request to each source started, or is booked to start.
        self._last: dict[str, float] = {}
        self._lock = threading.Lock()
        #: Requests sent and bytes received, by source.
        self.requests: dict[str, int] = {}
        self.bytes: dict[str, int] = {}
        #: Requests answered from the archive (``reuse_within``), by source.
        self.reused: dict[str, int] = {}

    def disabled(self, source: str) -> str | None:
        """Why *source* may not be asked; ``None`` when it may, or is not one of this fetcher's."""
        policy = self.policies.get(source)
        return None if policy is None else policy.disabled

    def _start(self, request: Request, policy: Policy) -> None:
        """Wait until this request may start: ``min_interval`` after the source's last start.

        The budget is checked and the request counted in the same step, so
        threads sharing the fetcher never overspend it. With a ``pacing``
        directory the last start is the last one of any process using it.
        """
        with self._lock:
            if policy.budget is not None and self.requests.get(policy.name, 0) >= policy.budget:
                raise BudgetExhausted(request, f"the budget of {policy.budget} requests is spent")
            self.requests[policy.name] = self.requests.get(policy.name, 0) + 1
            lane, delay = None, 0.0
            if self.pacing is not None:
                lane = RateLimiter(policy.name, policy.min_interval, self.pacing)
            else:
                now = self._clock()
                last = self._last.get(policy.name)
                at = now if last is None else max(now, last + policy.min_interval)
                self._last[policy.name] = at
                delay = at - now
        if lane is not None:
            lane.wait()
        elif delay > 0:
            self._sleep(delay)

    def fetch(self, request: Request, check: Callable[[bytes], None] | None = None) -> bytes:
        """The body of a successful answer to *request*; raises :class:`FetchError` otherwise.

        *check* judges a 200 body; raising :class:`Retry` has it asked again.
        """
        policy = self.policies[request.source]
        transport = policy.transport or self._transport
        kept = self._reuse(request, check)
        if kept is not None:
            return kept
        if policy.disabled is not None:
            raise SourceDisabled(request, policy.disabled)
        if request.params:
            sep = "&" if "?" in request.url else "?"
            url = request.url + sep + urllib.parse.urlencode(request.params)
        else:
            url = request.url
        reason, status = "no attempt made", None
        for attempt in range(policy.attempts):
            if attempt:
                self._sleep(min(60.0, 2.0**attempt))
            self._start(request, policy)
            try:
                response = (
                    transport(url, policy.headers, policy.timeout)
                    if request.body is None
                    else transport(url, policy.headers, policy.timeout, request.body)
                )
            except OSError as exc:  # no answer at all: refused, reset, timed out
                reason, status = f"{type(exc).__name__}: {exc}", None
                continue
            with self._lock:
                self.bytes[policy.name] = self.bytes.get(policy.name, 0) + len(response.body)
            if self.archive is not None and request.archive:
                self.archive.put(
                    request.source,
                    request.key,
                    request.url,
                    dict(request.params),
                    response.status,
                    response.body,
                )
            if response.status == 200:
                if check is None:
                    return response.body
                try:
                    check(response.body)
                except Retry as exc:
                    reason, status = f"retry: {exc}", 200
                    continue
                return response.body
            reason, status = f"HTTP {response.status}", response.status
            if response.status not in RETRYABLE:
                break
            if response.status == 429 and self.pacing is not None:
                lane = RateLimiter(policy.name, policy.min_interval, self.pacing)
                lane.defer(min(60.0, 2.0 ** (attempt + 1)))
        raise FetchError(request, reason, status)

    def _reuse(self, request: Request, check: Callable[[bytes], None] | None) -> bytes | None:
        """A fresh archived answer to *request* that passes *check*, if the archive has one."""
        fresh = getattr(self.archive, "fresh", None)
        if request.reuse_within is None or fresh is None:
            return None
        body = fresh(request.source, request.key, request.reuse_within)
        if body is None:
            return None
        if check is not None:
            try:
                check(body)
            except Retry:
                return None
        with self._lock:
            self.reused[request.source] = self.reused.get(request.source, 0) + 1
        return body

    def fetch_all(self, requests: Sequence[Request]) -> list[bytes | FetchError]:
        """Each request's body, or the :class:`FetchError` it ended in, in the order asked.

        Up to the largest ``concurrency`` of the sources asked are in flight
        at once; each source's pacing and budget hold across them. Once a
        budget is spent, the requests still to start end in
        :class:`BudgetExhausted`.
        """

        def one(request: Request) -> bytes | FetchError:
            try:
                return self.fetch(request)
            except FetchError as exc:
                return exc

        return self._each(requests, one)

    def _each(self, requests: Sequence[Request], one: Callable[[Request], Any]) -> list[Any]:
        """``one(request)`` for each request, up to the largest ``concurrency`` at once."""
        workers = max((self.policies[r.source].concurrency for r in requests), default=1)
        if workers <= 1 or len(requests) <= 1:
            return [one(request) for request in requests]
        with ThreadPoolExecutor(max_workers=workers) as pool:
            return list(pool.map(one, requests))

    def walk(
        self,
        request: Request,
        following: Callable[[Request, bytes, list[bytes]], Request | None],
    ) -> list[tuple[Request, bytes]]:
        """Every page of one logical request, judged as each arrives.

        ``following(page, body, earlier)`` gets the bodies before this one,
        names the next page (``None`` after the last), and raises
        :class:`Retry` when *body* must be asked for again. A page that ends
        in :class:`FetchError` ends the walk with it.
        """
        pages: list[tuple[Request, bytes]] = []
        current: Request | None = request
        while current is not None:
            judge = _Judge(following, current, [body for _, body in pages])
            pages.append((current, self.fetch(current, check=judge)))
            current = judge.next
        return pages

    def pages(
        self, request: Request, following: Callable[[Request, bytes], Request | None]
    ) -> Iterator[tuple[Request, bytes]]:
        """*request* and every page after it; *following* reads the next request off a body."""
        current: Request | None = request
        while current is not None:
            body = self.fetch(current)
            yield current, body
            current = following(current, body)


class ReplayFetcher(Fetcher):
    """Answers requests from saved bodies instead of a source: an offline replay.

    *answers* maps a request key to the bodies it got, in the order they were
    captured. A key is answered with its bodies in turn, and the last one
    again once they run out; a body the check refuses (:class:`Retry`) moves
    on to the next, as the source would have been asked again. A key with no
    saved body ends in :class:`FetchError`. Nothing is paced, archived or sent.
    """

    def __init__(self, answers: Mapping[str, Sequence[bytes]]):
        super().__init__({})
        self._answers = {key: list(bodies) for key, bodies in answers.items() if bodies}
        self._served: dict[str, int] = {}

    def fetch(self, request: Request, check: Callable[[bytes], None] | None = None) -> bytes:
        bodies = self._answers.get(request.key)
        if not bodies:
            raise FetchError(request, "no saved answer")
        while True:
            served = self._served.get(request.key, 0)
            body = bodies[min(served, len(bodies) - 1)]
            self._served[request.key] = served + 1
            self.requests[request.source] = self.requests.get(request.source, 0) + 1
            self.bytes[request.source] = self.bytes.get(request.source, 0) + len(body)
            if check is None:
                return body
            try:
                check(body)
            except Retry as exc:
                if served + 1 >= len(bodies):
                    raise FetchError(request, f"retry: {exc}", 200) from None
                continue
            return body

    def _each(self, requests: Sequence[Request], one: Callable[[Request], Any]) -> list[Any]:
        return [one(request) for request in requests]


class _Judge:
    """One page's body check under :meth:`Fetcher.walk`: keeps the page it names next."""

    def __init__(self, following, page: Request, earlier: list[bytes]):
        self.following, self.page, self.earlier = following, page, earlier
        self.next: Request | None = None

    def __call__(self, body: bytes) -> None:
        self.next = self.following(self.page, body, self.earlier)


class Source(Protocol):
    """A market's half of fetching: what to ask for a set of gaps, and what an answer says.

    Both halves are pure: :meth:`plan` reads no network, :meth:`parse` only
    the body it is given, so a source is tested on saved bodies and replayed
    from the raw archive.
    """

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        """Requests that answer *gaps* (``period``, ``entity``: the planner's ``gap`` cells).

        Each request names the cells it answers (:attr:`Request.cells`); a
        cell no request names stays a gap.
        """
        ...

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        """The rows *body* holds, the answer to *request* (one page of it, for a source that pages)."""
        ...


class PagedSource(Source, Protocol):
    """A source whose requests may take several pages: :func:`gather` walks them.

    The pages of one planned request answer its cells together: a page that
    fails fails the request, and the rows of all its pages count as one answer.
    """

    def following(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        """The page after *request*, ``None`` after the last; raise :class:`Retry` to ask again.

        *earlier* holds the bodies of the pages before it, for checks that
        span pages (a total the first page declared). Pure, like :meth:`parse`.
        """
        ...


class DrivenSource(Source, Protocol):
    """A source that decides its next requests from the answers it has seen.

    Some queries cannot be read as one series of pages: the publisher caps how
    deep a query pages, so one that reports more rows is split into narrower
    queries, and a split that does not add up to the reported total is
    replaced by another. :func:`gather` hands such a source the fetcher and
    one planned request; every request it sends still goes through the
    fetcher, so pacing, the budget, retries, the count and the archive hold.
    """

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        """The pages that make up the answer to *request*, each with its body.

        Pages asked for and then set aside (a split that did not add up) are
        left out; they are still archived. Raise :class:`FetchError` when no
        complete answer can be had: the request fails and its cells stay gaps.
        """
        ...


@dataclass
class Gathered:
    """What a source answered for one set of gaps."""

    rows: pl.DataFrame
    #: Cells whose request was answered and held no rows: record them empty.
    empty: list[tuple[str, str]] = field(default_factory=list)
    #: Requests that got no usable answer; their cells stay gaps.
    failed: list[FetchError] = field(default_factory=list)


def gather(fetcher: Fetcher, source: Source, gaps: pl.DataFrame) -> Gathered:
    """Plan *gaps* with *source*, send the requests, and parse the answers.

    The one execution path for a gap whatever asked for it (a daily run, a
    backfill, a repair): the caller writes ``rows`` and records ``empty`` in
    the same snapshot, and leaves ``failed`` for the next plan to find. A
    source raises :class:`FetchError` from ``parse``, ``following`` or
    ``answer`` for an answer it cannot read; that request fails and the others
    stand. A source with ``answer`` (:class:`DrivenSource`) drives its own
    requests; one with ``following`` is walked page by page.
    """
    requests = source.plan(gaps)
    following = getattr(source, "following", None)
    driven = getattr(source, "answer", None)

    def answer(request: Request) -> list[tuple[Request, bytes]] | FetchError:
        try:
            if driven is not None:
                return driven(fetcher, request)
            if following is None:
                return [(request, fetcher.fetch(request))]
            return fetcher.walk(request, following)
        except FetchError as exc:
            return exc

    frames: list[pl.DataFrame] = []
    out = Gathered(pl.DataFrame())
    for request, pages in zip(requests, fetcher._each(requests, answer), strict=True):
        if isinstance(pages, FetchError):
            out.failed.append(pages)
            continue
        try:
            parsed = [source.parse(page, body) for page, body in pages]
        except FetchError as exc:
            # An answer the source cannot read fails its request, not the gather.
            out.failed.append(exc)
            continue
        rows = [frame for frame in parsed if not frame.is_empty()]
        if not rows:
            out.empty.extend(request.cells)
        else:
            frames.extend(rows)
    if frames:
        out.rows = pl.concat(frames, how="diagonal_relaxed")
    return out
