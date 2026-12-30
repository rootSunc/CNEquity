"""TDX (通达信) quote servers on the core protocol: the transport.

A TDX request is a binary packet sent on a TCP connection, and its answer is
the frame that comes back: a 16-byte header and a body, zlib-compressed when
the header says so. A core :class:`~equitylake_core.source.Request` carries
the packet as its ``body``; its ``url`` only names the request. The transport
sends the packet as it is and returns the frame as it is, so the archive keeps
exactly what the server said and a dataset parses it offline the same way.

A :class:`Session` shares connections between the threads that send through
it. A server answers one connection in order, so up to
:data:`IN_FLIGHT_PER_CONNECTION` requests overlap on it instead of each waiting
a round trip (``PipelinedSocket``). A source fills the configured in-flight cap
without connections or lanes of its own: ``gather`` through
:meth:`Session.policy`, or :meth:`Session.in_order` for work that is more than
one request. Each packet takes the shared TDX pacing lease, so datasets and
other processes together never exceed the configured rate or cap. A connection
that fails is dropped; the request that failed uses up an attempt, the others
that were waiting on it are only asked again.
"""

from __future__ import annotations

import struct
import threading
import time
import zlib
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager

from cnequity.domain.source_routes import disabled_reason
from cnequity.read_trace import carry
from cnequity.sources import network
from equitylake_core.source import FetchError, Policy, Request, Response

#: The core policy name of TDX requests.
SOURCE = "tdx_protocol"
#: Attempts per packet: a dropped connection is reopened once before the
#: request fails.
ATTEMPTS = 2
#: Requests that overlap on one connection before a session opens another.
IN_FLIGHT_PER_CONNECTION = 16
#: Times a request lost through another's failure is asked again in one attempt.
_RESENDS = 3
_HEADER = struct.Struct("<IIIHH")


class _Line:
    """One connection of a session, opened on first use and replaced when it fails."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.quotes: object | None = None
        self.in_flight = 0


class Session:
    """TDX connections for one fetch, shared by the threads that send, closed together."""

    def __init__(
        self,
        config,
        *,
        rate_limit=None,
        connect: Callable[[], object] | None = None,
        metrics: dict | None = None,
    ):
        from cnequity.sources.tdx_protocol.client import _connect_with_retry

        self.rate_limit = rate_limit
        #: Request timings and failures (``source_request_slot_spec``), when given.
        self.metrics = metrics
        if self.rate_limit is None and config is not None:
            self.rate_limit = config.tdx_rate_limit_spec()
        self._disabled = disabled_reason(config, SOURCE)
        self._connect = connect or (lambda: _connect_with_retry(config))
        self._lock = threading.Lock()
        self._lines: list[_Line] = []
        self._closed = False
        #: The connection each thread's last answer came from (``replace_server``).
        self._local = threading.local()

    @property
    def in_flight(self) -> int:
        """The most requests the pacing lease lets this machine have in flight at once."""
        return max(1, getattr(self.rate_limit, "concurrency_limit", None) or 1)

    @contextmanager
    def _line(self) -> Iterator[_Line]:
        """The least busy connection's place, or a new one once every connection is full."""
        with self._lock:
            line = min(self._lines, key=lambda held: held.in_flight, default=None)
            if line is None or line.in_flight >= IN_FLIGHT_PER_CONNECTION:
                line = _Line()
                self._lines.append(line)
            line.in_flight += 1
        try:
            yield line
        finally:
            with self._lock:
                line.in_flight -= 1

    def _client(self, line: _Line):
        with line.lock:
            if self._closed:
                raise ConnectionError("this TDX session is closed")
            if line.quotes is None:
                line.quotes = self._connect()
            self._local.quotes = line.quotes
            return line.quotes

    def _drop(self, quotes: object | None) -> bool:
        """Close *quotes*; ``False`` when another request on it already did."""
        from cnequity.sources.tdx_protocol.session import close_quotes_client

        if quotes is None:
            return False
        with self._lock:
            line = next((held for held in self._lines if held.quotes is quotes), None)
            if line is None:
                return False
            line.quotes = None
        close_quotes_client(quotes)
        return True

    def transport(
        self, url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
    ) -> Response:
        from cnequity.sources.tdx_protocol._wire.exceptions import ConnectionLost

        if body is None:
            raise ValueError(f"a TDX request carries its packet as the body: {url}")
        network.before_request()
        for resends in range(_RESENDS, -1, -1):
            try:
                return Response(200, self._exchange(body, timeout))
            except ConnectionLost as exc:
                if not resends or self._closed:
                    raise OSError(f"{type(exc).__name__}: {exc}") from exc
        raise AssertionError("unreachable")

    def _exchange(self, body: bytes, timeout: float) -> bytes:
        from cnequity.sources.tdx_protocol._wire.exceptions import ConnectionLost
        from equitylake_core.lock import LockIOError, LockUnavailable
        from equitylake_core.rate_limit import source_request_slot_spec, wait_spec

        quotes = None
        measured: dict = {}
        try:
            with self._line() as line:
                # Connect before taking the lease: a connect can run server
                # discovery, whose probe threads take this same lease. Held here,
                # at a cap of one they waited on it forever (issue #67).
                quotes = self._client(line)
                with source_request_slot_spec(self.rate_limit, metrics=measured):
                    wait_spec(self.rate_limit)
                    return send(quotes, body, timeout)
        except (LockIOError, LockUnavailable):
            raise
        except ConnectionLost:
            self._drop(quotes)
            raise
        except Exception as exc:  # noqa: BLE001 — a socket in an unknown state is not reused
            self._drop(quotes)
            raise OSError(f"{type(exc).__name__}: {exc}") from exc
        finally:
            self._record(measured)

    def _record(self, measured: dict) -> None:
        if self.metrics is None:
            return
        with self._lock:
            for name, value in measured.items():
                held = self.metrics.get(name, 0) or 0
                self.metrics[name] = (
                    max(held, value) if name == "concurrency_peak" else held + value
                )

    def replace_server(self) -> None:
        """Drop the connection this thread last read from and forget the cached server.

        For an answer that arrived but cannot be read: the server is up and
        degraded, so the next attempt must re-run discovery, not reconnect
        to it. Requests that shared the connection find it already replaced.
        """
        from cnequity.sources.tdx_protocol.client import reset_tdx_server_cache

        if self._drop(getattr(self._local, "quotes", None)):
            reset_tdx_server_cache()

    def open(self) -> None:
        """Connect now, so a source that is down fails before any request."""
        with self._line() as line:
            self._client(line)

    def policy(self, *, concurrency: int | None = None) -> Policy:
        """The core policy; *concurrency* narrows how much of the in-flight cap is used."""
        return Policy(
            SOURCE,
            attempts=ATTEMPTS,
            transport=network.resending(self.transport),
            disabled=self._disabled,
            concurrency=max(1, self.in_flight if concurrency is None else concurrency),
        )

    def in_order(
        self, work: Callable, items: Iterable, *, concurrency: int | None = None
    ) -> Iterator[tuple[object, Future]]:
        """``work(item)`` for each of *items*, several at once; each future, in the order given.

        Only a few items ahead of the reader are started. Leaving the loop
        cancels what has not started and waits for the rest, unless the
        session was closed first to abandon a request that is stuck.
        """
        workers = max(1, self.in_flight if concurrency is None else concurrency)
        started: deque[tuple[object, Future]] = deque()
        pool = ThreadPoolExecutor(workers, thread_name_prefix="tdx")
        try:
            for item in items:
                started.append((item, pool.submit(carry(work), item)))
                if len(started) >= 2 * workers:
                    yield started.popleft()
            while started:
                yield started.popleft()
        finally:
            pool.shutdown(wait=not self._closed, cancel_futures=True)

    def close(self) -> None:
        """Close every connection; a request still waiting on one fails at once."""
        with self._lock:
            self._closed = True
            open_ = [line.quotes for line in self._lines]
        for quotes in open_:
            self._drop(quotes)

    def __enter__(self) -> Session:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


def send(quotes, packet: bytes, timeout: float | None = None) -> bytes:
    """Send *packet* on *quotes*' connection; the exact frame that answers it."""
    wire_client = getattr(quotes, "_client", quotes)
    wire_client.last_ack_time = time.time()  # traffic is its own heartbeat
    return wire_client.client.exchange(packet, timeout)


def body_of(request: Request, frame: bytes) -> bytes:
    """The decompressed body of a TDX response *frame*; :class:`FetchError` if it is not one."""
    if len(frame) < _HEADER.size:
        raise FetchError(request, f"a {len(frame)}-byte frame is shorter than its header")
    *_, zipped, unzipped = _HEADER.unpack(frame[: _HEADER.size])
    body = frame[_HEADER.size :]
    if len(body) != zipped:
        raise FetchError(request, f"the frame holds {len(body)} body bytes, its header {zipped}")
    if zipped == unzipped:
        return body
    try:
        out = zlib.decompress(body)
    except zlib.error as exc:
        raise FetchError(request, f"the body does not decompress: {exc}") from None
    if len(out) != unzipped:
        raise FetchError(request, f"the body decompresses to {len(out)} bytes, not {unzipped}")
    return out


def frame(body: bytes) -> bytes:
    """An uncompressed response frame holding *body*: what a test server sends."""
    return _HEADER.pack(0, 0, 0, len(body), len(body)) + body
