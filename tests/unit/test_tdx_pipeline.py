"""Overlapping requests on one TDX connection, against a real loopback server."""

from __future__ import annotations

import socket
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from cnequity.sources import tdx
from cnequity.sources.tdx_protocol._wire.socket_client import PipelinedSocket
from equitylake_core.source import Fetcher, FetchError, Request

_PACKET = struct.Struct("<I")


class _Server:
    """Answers each 4-byte packet, in order, with a frame that echoes it."""

    def __init__(self, reply=None):
        self.reply = reply or (lambda conn, number: conn.sendall(tdx.frame(_PACKET.pack(number))))
        self.connections = 0
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.address = self._listener.getsockname()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        with conn:
            try:
                while packet := conn.recv(_PACKET.size, socket.MSG_WAITALL):
                    self.reply(conn, *_PACKET.unpack(packet))
            except OSError:
                pass

    def connect(self) -> _Quotes:
        sock = PipelinedSocket()
        sock.settimeout(5)
        sock.connect(self.address)
        return _Quotes(sock)

    def close(self):
        self._listener.close()


class _Quotes:
    def __init__(self, sock):
        self.client = sock
        self.last_ack_time = 0.0


@pytest.fixture
def serve():
    servers = []

    def start(reply=None) -> _Server:
        servers.append(_Server(reply))
        return servers[-1]

    yield start
    for server in servers:
        server.close()


def _echoed(frame: bytes) -> int:
    return _PACKET.unpack(frame[16:])[0]


def _request(number: int) -> Request:
    return Request(tdx.SOURCE, f"n:{number}", f"tdx://n/{number}", body=_PACKET.pack(number))


def test_every_thread_gets_its_own_answer_from_a_shared_connection(serve):
    server = serve()
    with tdx.Session(None, connect=server.connect) as session:
        fetcher = Fetcher({tdx.SOURCE: session.policy(concurrency=tdx.IN_FLIGHT_PER_CONNECTION)})
        frames = fetcher.fetch_all([_request(n) for n in range(300)])
    assert [_echoed(frame) for frame in frames] == list(range(300))
    assert server.connections == 1


def test_a_request_is_sent_before_the_one_ahead_of_it_is_answered(serve):
    both_asked = threading.Barrier(2)
    asked: list[int] = []

    def reply(conn, number):
        # Nothing is answered until both packets have arrived.
        asked.append(number)
        if len(asked) == 2:
            for held in asked:
                conn.sendall(tdx.frame(_PACKET.pack(held)))

    server = serve(reply)
    quotes = server.connect()

    def ask(number):
        both_asked.wait(5)
        return _echoed(tdx.send(quotes, _PACKET.pack(number), 5))

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(ask, [1, 2])) == [1, 2]


def test_more_requests_than_one_connection_carries_open_another(serve, monkeypatch):
    monkeypatch.setattr(tdx, "IN_FLIGHT_PER_CONNECTION", 2)
    together = threading.Barrier(4)

    def reply(conn, number):
        conn.sendall(tdx.frame(_PACKET.pack(number)))

    server = serve(reply)
    with tdx.Session(None, connect=server.connect) as session:

        def ask(number):
            with session._line() as line:
                quotes = session._client(line)
                together.wait(5)
                return _echoed(tdx.send(quotes, _PACKET.pack(number), 5))

        with ThreadPoolExecutor(4) as pool:
            assert sorted(pool.map(ask, range(4))) == [0, 1, 2, 3]
    assert server.connections == 2


def test_a_lost_connection_fails_every_request_on_it_and_each_is_asked_again(serve):
    lost = threading.Event()

    def reply(conn, number):
        if number == 5 and not lost.is_set():
            lost.set()
            conn.shutdown(socket.SHUT_RDWR)
            return
        conn.sendall(tdx.frame(_PACKET.pack(number)))

    server = serve(reply)
    with tdx.Session(None, connect=server.connect) as session:
        fetcher = Fetcher({tdx.SOURCE: session.policy(concurrency=8)}, sleep=lambda s: None)
        frames = fetcher.fetch_all([_request(n) for n in range(40)])
    assert not [frame for frame in frames if isinstance(frame, FetchError)]
    assert [_echoed(frame) for frame in frames] == list(range(40))
    assert server.connections == 2  # one replacement, shared by everything that failed


def test_no_answer_is_read_after_one_failed(serve):
    """The stream position is lost: a later frame may be another request's."""

    def reply(conn, number):
        if number == 1:
            time.sleep(0.4)
        conn.sendall(tdx.frame(_PACKET.pack(number)))

    quotes = serve(reply).connect()
    with pytest.raises(TimeoutError, match="request deadline|timed out"):
        tdx.send(quotes, _PACKET.pack(1), 0.1)
    with pytest.raises(ConnectionError, match="earlier request"):
        tdx.send(quotes, _PACKET.pack(2), 5)


def test_a_trickling_answer_fails_at_the_request_deadline(serve):
    """Each byte resets the socket's own timeout; the deadline bounds the whole answer."""

    def reply(conn, number):
        conn.sendall(tdx.frame(bytes(10_000))[:16])
        for _ in range(60):
            conn.sendall(b"x")
            time.sleep(0.05)

    quotes = serve(reply).connect()
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        tdx.send(quotes, _PACKET.pack(1), 0.4)
    assert time.monotonic() - started < 2
    assert quotes.client.gettimeout() == 5


def test_only_the_first_reader_of_a_degraded_server_replaces_it(serve, monkeypatch):
    replaced: list[int] = []
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.client.reset_tdx_server_cache", lambda: replaced.append(1)
    )
    server = serve()
    with tdx.Session(None, connect=server.connect) as session:
        fetcher = Fetcher({tdx.SOURCE: session.policy()})
        ready, go = threading.Barrier(3), threading.Event()

        def ask(number):
            fetcher.fetch(_request(number))
            ready.wait(5)
            go.wait(5)
            session.replace_server()

        threads = [threading.Thread(target=ask, args=(n,)) for n in range(2)]
        for thread in threads:
            thread.start()
        ready.wait(5)
        go.set()
        for thread in threads:
            thread.join(5)
    assert replaced == [1]


def test_leaving_the_loop_early_starts_nothing_more(serve):
    server = serve()
    asked: list[int] = []
    with tdx.Session(None, connect=server.connect) as session:
        for item, answer in session.in_order(
            lambda n: asked.append(n) or n, range(1000), concurrency=2
        ):
            assert answer.result() == item
            if item == 3:
                break
        started = len(asked)
        time.sleep(0.05)
    assert started == len(asked) <= 3 + 1 + 2 * 2


def test_a_closed_session_opens_no_new_connection(serve):
    server = serve(lambda conn, number: None)  # never answers
    session = tdx.Session(None, connect=server.connect)
    fetcher = Fetcher({tdx.SOURCE: session.policy()}, sleep=lambda s: None)
    with ThreadPoolExecutor(1) as pool:
        stuck = pool.submit(fetcher.fetch, _request(1))
        while not server.connections:
            time.sleep(0.01)
        time.sleep(0.05)
        session.close()
        with pytest.raises(FetchError):
            stuck.result(timeout=5)
    assert server.connections == 1


def test_a_tick_page_that_fails_is_a_failure_not_a_quiet_day(monkeypatch):
    """The wire client used to turn a lost connection into no records: no trades that day."""
    from datetime import date

    from cnequity.datasets.trade_ticks.tdx import fetch_trade_ticks_batch

    def send(quotes, packet, *_):
        if b"000001" in packet:
            raise ConnectionError("reset by peer")
        if b"000002" in packet:
            return tdx.frame(b"\x05\x00")  # five records announced, none sent
        return tdx.frame(bytes(6))  # no records: the stock did not trade

    monkeypatch.setattr(tdx, "send", send)
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.client._connect_with_retry", lambda config=None: object()
    )
    frame, failed = fetch_trade_ticks_batch(
        ["600519.SH", "000001.SZ", "000002.SZ"], [date(2026, 7, 31)]
    )
    assert frame.is_empty()
    assert failed == ["000001.SZ@2026-07-31", "000002.SZ@2026-07-31"]
