"""Tell this machine being offline apart from a source refusing it, and wait it out.

A laptop with its lid closed wakes every quarter of an hour for a few seconds,
before Wi-Fi is back. A run in progress carried on in those windows: on
2026-12-23 each one failed another step on DNS, three of them read as
EastMoney refusing this IP, and its breaker then stayed closed for the day.

Three things here, all used by :mod:`cnequity.sources.throttle` and the
transports:

- :func:`never_sent` recognises a failure that never left this machine.
- Inside :func:`wait_out_outages` (a command that writes the lake),
  :func:`before_request` holds a request until the machine is online, and
  :func:`resending` sends again one that was lost to an outage or to sleep.
- :func:`only_before` stops asking a live feed once it describes another day.

Outside :func:`wait_out_outages` nothing waits: a read, the console and the
MCP server fail at once, as they should. Nor do the worker processes of the
daily-bar pool, which the parent kills when they go quiet.
"""

from __future__ import annotations

import contextlib
import errno
import functools
import logging
import os
import queue
import signal
import socket
import threading
import time
import urllib.request
from collections.abc import Callable, Iterator
from contextvars import ContextVar
from typing import Any, TypeVar
from urllib.parse import urlparse

from cnequity.i18n import N_
from cnequity.progress import hms, wait_scope

logger = logging.getLogger(__name__)

T = TypeVar("T")

#: How long one outage may hold a command, in seconds awake: a closed lid costs
#: only the seconds it was woken for. ``CNE_OFFLINE_WAIT_SECONDS`` overrides it;
#: 0 never waits.
WAIT_LIMIT_SECONDS = 1800.0
WAIT_LIMIT_ENV = "CNE_OFFLINE_WAIT_SECONDS"

_POLL_SECONDS = 5.0
_LOOKUP_TIMEOUT_SECONDS = 3.0
#: The wall clock running this far ahead of the monotonic one is a sleep. The
#: monotonic clock stops during sleep on macOS and Linux; on Windows it does
#: not, so there only the failures themselves show an outage.
_SLEPT_SECONDS = 10.0
#: Sends of one request beyond the first that a lost one may cost.
_RESENDS = 5
#: Looked up, never connected to: three unrelated operators, so one of them
#: having DNS trouble does not read as this machine being offline.
_REFERENCE_HOSTS = ("www.sse.com.cn", "www.szse.cn", "www.sina.com.cn")
#: Documentation addresses: a route is looked up for them, nothing is sent.
_ROUTE_PROBES = ((socket.AF_INET, "192.0.2.1"), (socket.AF_INET6, "2001:db8::1"))
_LOCAL_ERRNOS = frozenset(
    {errno.ENETUNREACH, errno.ENETDOWN, errno.EHOSTUNREACH, errno.EADDRNOTAVAIL}
)
_CURL_COULD_NOT_RESOLVE = 6


class SessionOver(RuntimeError):
    """A live feed no longer describes the session it was asked for."""

    reason_code = "source_unavailable"


# ---- what a failure means ----------------------------------------------------------


def _chain(exc: BaseException) -> Iterator[BaseException]:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def never_sent(exc: BaseException) -> bool:
    """Whether *exc* is a name lookup or a route failing here: no host was reached.

    Transports wrap what the socket said (httpx, curl_cffi, the ``OSError`` the
    fetch core expects), so the whole chain is read. A route error counts only
    while there is no route at all: a host refused over IPv4 and then tried
    over an IPv6 this machine lacks reports the second error alone.
    """
    for link in _chain(exc):
        if isinstance(link, socket.gaierror):
            return True
        if isinstance(link, OSError) and link.errno in _LOCAL_ERRNOS and not _has_route():
            return True
        if (
            type(link).__module__.startswith("curl_cffi")
            and getattr(link, "code", None) == _CURL_COULD_NOT_RESOLVE
        ):
            return True
    return False


def clock_gap() -> float:
    """How far the wall clock is ahead of the monotonic one; it grows by each sleep."""
    return time.time() - time.monotonic()


def slept_since(gap: float) -> bool:
    """Whether the machine slept since :func:`clock_gap` returned *gap*."""
    return clock_gap() - gap > _SLEPT_SECONDS


# ---- is this machine online ---------------------------------------------------------


def _has_route() -> bool:
    for family, address in _ROUTE_PROBES:
        try:
            with socket.socket(family, socket.SOCK_DGRAM) as probe:
                # Connecting a datagram socket only picks a route.
                probe.connect((address, 53))
                return True
        except OSError:
            continue
    return False


def _resolves_any(hosts: tuple[str, ...]) -> bool:
    answers: queue.SimpleQueue[bool] = queue.SimpleQueue()

    def look_up(host: str) -> None:
        try:
            socket.getaddrinfo(host, 443)
        except OSError:
            answers.put(False)
        else:
            answers.put(True)

    for host in hosts:
        # A lookup has no timeout of its own, so it is left behind when slow.
        threading.Thread(target=look_up, args=(host,), daemon=True).start()
    deadline = time.monotonic() + _LOOKUP_TIMEOUT_SECONDS
    for _ in hosts:
        try:
            if answers.get(timeout=max(0.0, deadline - time.monotonic())):
                return True
        except queue.Empty:
            return False
    return False


def _loopback(proxy: str) -> bool:
    host = urlparse(proxy if "//" in proxy else f"//{proxy}").hostname or ""
    return host == "localhost" or host == "::1" or host.startswith("127.")


def offline() -> bool:
    """Whether this machine has no network: no route, or no name can be resolved.

    Only positive evidence counts. Behind a proxy names are resolved over
    there, so a failed lookup here says nothing.
    """
    proxies = [value for key, value in urllib.request.getproxies().items() if key != "no" and value]
    if not _has_route():
        return all(_loopback(proxy) for proxy in proxies)
    return not proxies and not _resolves_any(_REFERENCE_HOSTS)


# ---- waiting -----------------------------------------------------------------------


class _Outages:
    """One command's view of the network, shared by all its threads."""

    def __init__(self, limit: float):
        self.limit = limit
        self.cancelled = threading.Event()
        self._lock = threading.Lock()
        # A command often starts in one of those few seconds awake, so its
        # first request checks too.
        self._doubted = True
        self._gap = clock_gap()
        self._waited = 0.0
        self._announced = False

    @property
    def exhausted(self) -> bool:
        return self._waited >= self.limit

    def doubt(self) -> None:
        self._doubted = True

    def _settled(self) -> bool:
        return not self._doubted and not slept_since(self._gap)

    def wait(self) -> None:
        """Return once online, or when the limit is spent or the command cancelled."""
        if self._settled():
            return
        with wait_scope("network"):
            while not self.cancelled.is_set():
                # Threads take turns: one looks and sleeps, the others queue.
                if not self._lock.acquire(timeout=1.0):
                    continue
                try:
                    if self._settled():
                        return
                    self._doubted = True
                    if not offline():
                        self._back_online()
                        return
                    if self.exhausted:
                        return
                    self._pause()
                finally:
                    self._lock.release()

    def _pause(self) -> None:
        if not self._announced:
            self._announced = True
            logger.warning(
                N_(
                    "This machine is offline; waiting up to %s for the network. "
                    "Time asleep does not count, and Ctrl-C stops."
                ),
                hms(self.limit),
            )
        started = time.monotonic()
        self.cancelled.wait(_POLL_SECONDS)
        self._waited += time.monotonic() - started
        if self.exhausted:
            logger.warning(
                N_("Still offline after %s; requests fail until the network is back."),
                hms(self._waited),
            )

    def _back_online(self) -> None:
        if self._announced:
            logger.info(N_("The network is back; continuing."))
        self._doubted, self._announced = False, False
        self._gap, self._waited = clock_gap(), 0.0


_active: _Outages | None = None


def _limit() -> float:
    try:
        return max(0.0, float(os.environ[WAIT_LIMIT_ENV]))
    except (KeyError, ValueError):
        return WAIT_LIMIT_SECONDS


@contextlib.contextmanager
def wait_out_outages() -> Iterator[None]:
    """Hold this process's requests while the machine is offline, instead of failing them."""
    global _active
    limit = _limit()
    if _active is not None or limit <= 0:
        yield
        return
    outages = _active = _Outages(limit)
    try:
        with _cancelled_by_interrupt(outages.cancelled):
            yield
    finally:
        outages.cancelled.set()
        _active = None


@contextlib.contextmanager
def _cancelled_by_interrupt(cancelled: threading.Event) -> Iterator[None]:
    """Let Ctrl-C reach the threads waiting here; the main thread waits for them."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = signal.getsignal(signal.SIGINT)
    if not callable(previous):  # ignored, or left to the system: keep it so
        yield
        return

    def handler(signum: int, frame: Any) -> None:
        try:
            previous(signum, frame)
        except BaseException:
            cancelled.set()  # a handler that ignored it cancels nothing
            raise

    signal.signal(signal.SIGINT, handler)
    try:
        yield
    finally:
        if signal.getsignal(signal.SIGINT) is handler:
            signal.signal(signal.SIGINT, previous)


# ---- around one request --------------------------------------------------------------

_NOT_AFTER: ContextVar[float | None] = ContextVar("cne_live_feed_until", default=None)


@contextlib.contextmanager
def only_before(moment: float | None) -> Iterator[None]:
    """Refuse this step's requests from *moment* (epoch seconds) on; ``None`` never does.

    A live page carries no date. A run that waited, or slept, past the next
    session's open would file that session's numbers under the one before it.
    """
    token = _NOT_AFTER.set(moment)
    try:
        yield
    finally:
        _NOT_AFTER.reset(token)


def before_request() -> None:
    """Called as a request starts, before it takes a slot or a place in the pacing."""
    if _active is not None:
        _active.wait()
    moment = _NOT_AFTER.get()
    if moment is not None and time.time() >= moment:
        raise SessionOver("the next session has opened; this live feed no longer describes the run")


def lost_here(exc: BaseException, gap: float) -> bool:
    """Whether *exc* is this machine's doing: nothing was sent, or it slept meanwhile.

    *gap* is :func:`clock_gap` from just before the request.
    """
    return never_sent(exc) or slept_since(gap)


def send_again(exc: BaseException, gap: float, sent: int) -> bool:
    """Whether to send a request again that ended in *exc* after *sent* sends.

    Only inside :func:`wait_out_outages`. The next send waits in
    :func:`before_request`. A lookup that fails while other names resolve gets
    one more try: that host may simply not exist.
    """
    outages = _active
    if outages is None or outages.cancelled.is_set() or outages.exhausted or sent > _RESENDS:
        return False
    if not lost_here(exc, gap):
        return False
    outages.doubt()
    return slept_since(gap) or sent == 1 or offline()


def resending(send: Callable[..., T]) -> Callable[..., T]:
    """*send*, called again when this machine, not the source, lost the request."""

    @functools.wraps(send)
    def sender(*args: Any, **kwargs: Any) -> T:
        sent = 0
        while True:
            gap = clock_gap()
            try:
                return send(*args, **kwargs)
            except OSError as exc:
                sent += 1
                if not send_again(exc, gap, sent):
                    raise

    return sender
