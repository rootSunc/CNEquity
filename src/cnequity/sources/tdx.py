"""TDX (通达信) quote servers on the core protocol: the transport.

A TDX request is a binary packet sent on a TCP connection, and its answer is
the frame that comes back: a 16-byte header and a body, zlib-compressed when
the header says so. A core :class:`~equitylake_core.source.Request` carries
the packet as its ``body``; its ``url`` only names the request. The transport
sends the packet as it is and returns the frame as it is, so the archive keeps
exactly what the server said and a dataset parses it offline the same way.

A :class:`Session` holds one connection per thread that sends through it,
opened on first use with the server choice and handshake the TDX client
already makes, and closed together. Each packet takes the shared TDX pacing
lease, so lanes and other processes never exceed the configured rate. A
connection that fails is dropped and the next attempt opens a new one.
"""

from __future__ import annotations

import struct
import threading
import time
import zlib
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager

from cnequity.sources import network
from equitylake_core.source import FetchError, Policy, Request, Response

#: The core policy name of TDX requests.
SOURCE = "tdx_protocol"
#: Attempts per packet: a dropped connection is reopened once before the
#: request fails.
ATTEMPTS = 2
_HEADER = struct.Struct("<IIIHH")


class Session:
    """TDX connections for one fetch, one per sending thread, closed together."""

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
        self._connect = connect or (lambda: _connect_with_retry(config))
        self._local = threading.local()
        self._open: list[object] = []
        self._lock = threading.Lock()

    def _client(self):
        quotes = getattr(self._local, "quotes", None)
        if quotes is None:
            quotes = self._connect()
            self._local.quotes = quotes
            with self._lock:
                self._open.append(quotes)
        return quotes

    def _drop(self) -> None:
        from cnequity.sources.tdx_protocol.session import close_quotes_client

        quotes = getattr(self._local, "quotes", None)
        self._local.quotes = None
        if quotes is not None:
            with self._lock:
                if quotes in self._open:
                    self._open.remove(quotes)
            close_quotes_client(quotes)

    def transport(
        self, url: str, headers: Mapping[str, str], timeout: float, body: bytes | None = None
    ) -> Response:
        from equitylake_core.lock import LockIOError, LockUnavailable
        from equitylake_core.rate_limit import source_request_slot_spec, wait_spec

        if body is None:
            raise ValueError(f"a TDX request carries its packet as the body: {url}")
        network.before_request()
        try:
            # Connect before taking the lease: a connect can run server
            # discovery, whose probe threads take this same lease. Held here,
            # at a cap of one they waited on it forever (issue #67).
            quotes = self._client()
            with source_request_slot_spec(self.rate_limit, metrics=self.metrics):
                wait_spec(self.rate_limit)
                with request_deadline(quotes, timeout):
                    wire = send(quotes, body)
        except (LockIOError, LockUnavailable):
            raise
        except Exception as exc:  # noqa: BLE001 — a socket in an unknown state is not reused
            self._drop()
            raise OSError(f"{type(exc).__name__}: {exc}") from exc
        return Response(200, wire)

    def replace_server(self) -> None:
        """Drop this thread's connection and forget the cached server.

        For an answer that arrived but cannot be read: the server is up and
        degraded, so the next attempt must re-run discovery, not reconnect
        to it.
        """
        from cnequity.sources.tdx_protocol.client import reset_tdx_server_cache

        self._drop()
        reset_tdx_server_cache()

    def open(self) -> None:
        """Connect the calling thread now, so a source that is down fails before any request."""
        self._client()

    def policy(self, *, concurrency: int = 1) -> Policy:
        """The core policy; *concurrency* threads send at once, each on its own connection."""
        return Policy(
            SOURCE,
            attempts=ATTEMPTS,
            transport=network.resending(self.transport),
            concurrency=max(1, concurrency),
        )

    def close(self) -> None:
        from cnequity.sources.tdx_protocol.session import close_quotes_client

        with self._lock:
            open_, self._open = self._open, []
        for quotes in open_:
            close_quotes_client(quotes)

    def __enter__(self) -> Session:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


@contextmanager
def request_deadline(quotes, timeout: float | None) -> Iterator[None]:
    """Bound the whole exchange on *quotes*' socket to *timeout* seconds.

    The socket's own timeout bounds each read, so a server that trickles a
    byte every few seconds never trips it. The wire parser checks this
    deadline before every read instead.
    """
    wire_client = getattr(quotes, "_client", quotes)
    sock = getattr(wire_client, "client", None)
    if timeout is None or sock is None:
        yield
        return
    sock.request_deadline = time.monotonic() + max(float(timeout), 0.0)
    try:
        yield
    finally:
        sock.request_deadline = None


def send(quotes, packet: bytes) -> bytes:
    """Send *packet* on *quotes*' connection; the exact frame that answers it."""
    from cnequity.sources.tdx_protocol._wire.parser.raw_parser import RawParser

    wire_client = getattr(quotes, "_client", quotes)
    command = RawParser(wire_client.client, lock=wire_client.lock)
    command.setParams(bytearray(packet))
    command.call_api()
    frame = command.last_response_wire
    if not isinstance(frame, bytes):
        raise OSError("the TDX connection returned no response frame")
    return frame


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
