"""Sina's pushed quotes: its messages, its codes, and how a refusal is told."""

from __future__ import annotations

import pytest

from cnequity.realtime.sina_stream import MAX_SYMBOLS, SinaStream

# As received on 2026-12-27 for `sh000001,xx999999`, a closed market.
INDEX = (
    "sh000001=上证指数,3577.8310,3583.7241,3557.7365,3600.3928,3555.5924,0,0,386261986,"
    "556386297557,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2026-12-25,15:35:57,00,"
)
FUTURE = (
    "nf_RB2705=螺纹钢2705,230000,2977.000,2982.000,2972.000,0.000,2978.000,2980.000,2978.000,"
    "0.000,2965.000,38,2541,1813848.000,203120,沪,螺纹钢,2026-12-25,1,,,,,,,,,2977.769,2977.000,"
    "170,2976.000,524,2975.000,167,2974.000,255,2981.000,1115,2982.000,1699,2983.000,1771,"
    "2984.000,1661"
)


def test_a_message_reads_as_the_quote_page_does():
    message = f"{INDEX}\nsys_nxkey=xx999999\n".encode()
    (row,) = SinaStream.stocks(None).parse(message)
    assert (row["symbol"], row["name"], row["last"]) == ("000001.SH", "上证指数", 3557.7365)
    assert row["volume"] == 386261986 and str(row["quote_time"]) == "2026-12-25 15:35:57"


def test_a_futures_message_reads_as_the_futures_page_does():
    (row,) = SinaStream.futures(None).parse(FUTURE.encode())
    assert (row["symbol"], row["last"], row["bid1"]) == ("RB2705.SHF", 2978.0, 2978.0)


def test_only_unknown_codes_is_no_rows():
    assert SinaStream.stocks(None).parse(b"sys_nxkey=xx999999") == []


def test_what_it_covers():
    assert SinaStream.stocks(None).covers("600519.SH")
    assert not SinaStream.stocks(None).covers("RB2705.SHF")
    assert SinaStream.futures(None).covers("RB2705.SHF")
    assert MAX_SYMBOLS <= 256  # where Sina stops answering


@pytest.fixture
def sockets(monkeypatch):
    """curl_cffi's session, answering with what the test sets; the URLs asked for."""
    from curl_cffi import requests

    class Session:
        urls: list[str] = []
        closed = 0
        answer: object = None

        def ws_connect(self, url, **_options):
            Session.urls.append(url)
            if isinstance(Session.answer, Exception):
                raise Session.answer
            return Session.answer

        def close(self):
            Session.closed += 1

    monkeypatch.setattr(requests, "Session", Session)
    return Session


def test_a_connection_names_its_codes_and_passes_messages_on(sockets):
    from curl_cffi.requests.exceptions import RequestException
    from curl_cffi.requests.websockets import WebSocketTimeout

    class Socket:
        script = [(b"x", 1), WebSocketTimeout("quiet"), RequestException("gone")]
        sent: list[bytes] = []

        def recv(self, *, timeout):
            step = self.script.pop(0)
            if isinstance(step, Exception):
                raise step
            return step

        def send(self, payload):
            self.sent.append(payload)

    sockets.answer = Socket()
    line = SinaStream.stocks(None).connect(["600519.SH", "000001.SZ"])
    assert sockets.urls[-1].endswith("list=sh600519,sz000001")
    assert line.receive(1) == b"x"
    assert line.receive(1) is None
    with pytest.raises(OSError, match="gone"):
        line.receive(1)
    line.keepalive()
    assert Socket.sent == [b""]
    line.close()
    assert sockets.closed == 1


@pytest.mark.parametrize(
    ("said", "told"),
    [("Refused WebSocket upgrade: 431", "HTTP 431"), ("Could not resolve host", "resolve")],
)
def test_a_refusal_is_an_oserror_and_leaves_nothing_open(sockets, said, told):
    from curl_cffi.requests.exceptions import RequestException

    sockets.answer, sockets.closed = RequestException(said), 0
    with pytest.raises(OSError, match=told):
        SinaStream.stocks(None).connect(["600519.SH"])
    assert sockets.closed == 1


def test_an_old_curl_cffi_is_named_before_anything_is_sent(sockets, monkeypatch):
    from curl_cffi.requests.websockets import WebSocket

    sockets.urls = []
    monkeypatch.setattr(WebSocket, "recv", lambda self: None)
    with pytest.raises(OSError, match="pip install -U curl_cffi"):
        SinaStream.stocks(None).connect(["600519.SH"])
    assert sockets.urls == []
