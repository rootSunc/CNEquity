"""A lease covers one request: nesting is refused and a stuck cap fails loudly."""

from __future__ import annotations

import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from cnequity.domain.rate_limit import LeaseNesting, LeaseStalled, SourceConcurrencyLimiter


def _limiter(tmp_path, name="tdx_protocol", **kwargs) -> SourceConcurrencyLimiter:
    return SourceConcurrencyLimiter(name, 1, tmp_path, **kwargs)


def test_a_pool_task_asking_for_its_parents_lease_is_refused(tmp_path):
    limiter = _limiter(tmp_path)
    with limiter.slot(), ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(lambda: _limiter(tmp_path).slot().__enter__())
        with pytest.raises(LeaseNesting, match="parent held this lease"):
            future.result(timeout=5)


def test_a_thread_asking_for_its_parents_lease_is_refused(tmp_path):
    caught: list[BaseException] = []

    def child():
        try:
            with _limiter(tmp_path).slot():
                pass
        except BaseException as exc:  # noqa: BLE001 — asserted below
            caught.append(exc)

    with _limiter(tmp_path).slot():
        worker = threading.Thread(target=child)
        worker.start()
        worker.join(5)
    assert not worker.is_alive()
    assert len(caught) == 1 and isinstance(caught[0], LeaseNesting)


def test_one_sources_lease_inside_anothers_is_refused(tmp_path):
    with _limiter(tmp_path, "sina").slot():
        with pytest.raises(LeaseNesting, match="bse lease requested while holding the sina"):
            with _limiter(tmp_path, "bse").slot():
                pass


def test_the_same_thread_still_reenters_its_own_lease(tmp_path):
    with _limiter(tmp_path).slot(), _limiter(tmp_path).slot():
        pass


def test_a_cap_held_unchanged_past_the_stall_limit_raises_naming_the_holder(tmp_path):
    held = threading.Event()
    done = threading.Event()

    def holder():
        with _limiter(tmp_path).slot():
            held.set()
            done.wait(10)

    worker = threading.Thread(target=holder)
    worker.start()
    try:
        assert held.wait(5)
        started = time.monotonic()
        with pytest.raises(LeaseStalled, match=r"this process thread \d+ for"):
            _limiter(tmp_path, stall_seconds=0.3).acquire()
        assert time.monotonic() - started < 5
    finally:
        done.set()
        worker.join(5)


def test_a_busy_cap_is_waited_on_not_reported(tmp_path):
    def short():
        with _limiter(tmp_path).slot():
            time.sleep(0.2)

    worker = threading.Thread(target=short)
    worker.start()
    time.sleep(0.05)
    token = _limiter(tmp_path, stall_seconds=5).acquire(timeout=5)
    _limiter(tmp_path).release(token)
    worker.join(5)


class _TricklingSocket:
    """Answers a TDX header, then one body byte every 0.1s: never idle 10s."""

    def __init__(self, body_size: int):
        self.header = struct.pack("<IIIHH", 0, 0, 0, body_size, body_size)
        self.timeout = 10.0
        self.request_deadline = None
        self.send_pkg_num = self.recv_pkg_num = 0
        self.send_pkg_bytes = self.recv_pkg_bytes = 0
        self.last_api_send_bytes = self.last_api_recv_bytes = 0
        self.first_pkg_send_time = None

    def send(self, packet):
        return len(packet)

    def recv(self, size):
        if self.header:
            out, self.header = self.header, b""
            return out
        time.sleep(0.1)
        return b"x"

    def gettimeout(self):
        return self.timeout

    def settimeout(self, value):
        self.timeout = value


def test_a_trickling_tdx_answer_fails_at_the_request_deadline():
    from cnequity.sources import tdx

    sock = _TricklingSocket(body_size=10_000)
    quotes = type("Quotes", (), {"client": sock, "lock": None})()
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="request deadline"):
        with tdx.request_deadline(quotes, 0.5):
            tdx.send(quotes, b"\x0c\x01")
    assert time.monotonic() - started < 3
    assert sock.request_deadline is None
    assert sock.timeout == 10.0
