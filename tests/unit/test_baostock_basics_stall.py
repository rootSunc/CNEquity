"""A Baostock server that stops answering mid-listing must fail the query, not hang it.

A daily run once waited 22 hours in ``recv`` while paging ``query_stock_basic``:
the connection stayed ESTABLISHED and nothing timed it out.
"""

from __future__ import annotations

import socket
import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("baostock")

import baostock.common.contants as cons  # noqa: E402
import baostock.common.context as bctx  # noqa: E402
import baostock.util.socketutil as su  # noqa: E402

from cnequity.datasets.instruments import baostock as instruments  # noqa: E402
from cnequity.sources.baostock import session  # noqa: E402


def _server(trickle: bool):
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen()
    stop = threading.Event()

    def serve():
        conns = []
        while not stop.is_set():
            try:
                srv.settimeout(0.1)
                conns.append(srv.accept()[0])
            except OSError:
                pass
            if trickle:
                for conn in conns:
                    try:
                        conn.send(b"x")  # never the terminator, always just in time
                    except OSError:
                        pass
        for conn in conns:
            conn.close()
        srv.close()

    threading.Thread(target=serve, daemon=True).start()
    return srv.getsockname()[1], stop


def _fake_sdk():
    ok = SimpleNamespace(error_code="0", error_msg="")

    class Pages:
        error_code = "0"

        def next(self):  # ResultData.next on page 2: send_msg on the live socket
            return su.send_msg("next page") is not None

        def get_row_data(self):
            return []

    return SimpleNamespace(
        login=lambda *a, **k: (su.SocketUtil().connect("anonymous"), ok)[1],
        query_stock_basic=lambda *a, **k: Pages(),
        logout=lambda *a, **k: ok,
    )


@pytest.fixture
def server(monkeypatch):
    started = []

    def start(*, trickle: bool):
        port, stop = _server(trickle)
        started.append(stop)
        monkeypatch.setattr(cons, "BAOSTOCK_SERVER_IP", "127.0.0.1")
        monkeypatch.setattr(cons, "BAOSTOCK_SERVER_PORT", port)

    monkeypatch.setattr(su, "socket", session._TimedSocketModule(0.5))
    monkeypatch.setattr(bctx, "default_socket", None, raising=False)
    yield start
    for stop in started:
        stop.set()


def test_a_silent_server_fails_the_listing_instead_of_hanging(server):
    server(trickle=False)
    started = time.monotonic()
    with pytest.raises(ConnectionError, match="mid-query"):
        instruments.fetch_instrument_basics(bs=_fake_sdk(), sleep=lambda _s: None)
    assert time.monotonic() - started < 10


def test_a_trickling_server_hits_the_listing_deadline(server, monkeypatch):
    server(trickle=True)
    monkeypatch.setattr(instruments, "_BASICS_DEADLINE_SECONDS", 1.0)
    started = time.monotonic()
    with pytest.raises(ConnectionError, match="deadline"):
        instruments.fetch_instrument_basics(bs=_fake_sdk(), sleep=lambda _s: None)
    assert time.monotonic() - started < 10


def test_every_login_installs_the_socket_timeout(monkeypatch):
    monkeypatch.setattr(su, "socket", socket)
    ok = SimpleNamespace(error_code="0", error_msg="")
    session._login(SimpleNamespace(login=lambda *a, **k: ok), sleep=lambda _s: None)
    assert isinstance(su.socket, session._TimedSocketModule)
