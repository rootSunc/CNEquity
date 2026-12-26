"""Sina's pushed quotes (``wss://hq.sinajs.cn/wskt``): the page's own live channel.

The address names the symbols. The first message holds every one of them, each
later one only those that changed, as ``code=fields`` lines whose fields are
those of the ``hq.sinajs.cn`` page (:mod:`.sina`, :mod:`.futures`); unlike the
page, the text is UTF-8.

Measured on 2026-12-27 (a Sunday), with the A-share market closed:

* 100 stocks were answered in full; a request for 400 or 800 was answered for
  its first 256, and one for 1,500 was refused (431).
* A connection that sends nothing is dropped after 75 seconds; one that sends
  an empty message every 30 seconds is not.
* A code Sina does not know comes back as ``sys_nxkey=<code>``.
* Changes were pushed for the codes that trade round the clock. How fast it
  pushes A-shares during a session has not been measured, which is why a
  pushed watch checks itself against asked quotes.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable, Sequence
from types import SimpleNamespace
from typing import Any

from cnequity.realtime import futures, sina
from cnequity.realtime._symbols import prefixed
from cnequity.sources import leased
from cnequity.sources.sina import SOURCE

STREAM_URL = "wss://hq.sinajs.cn/wskt?list="
#: Symbols per connection; the vendor stops at 256.
MAX_SYMBOLS = 250
KEEPALIVE_SECONDS = 30.0
_HEADERS = {"User-Agent": "Mozilla/5.0", "Origin": "https://finance.sina.com.cn"}
_CONNECT_SECONDS = 10.0
_REFUSED = re.compile(r"Refused WebSocket upgrade: (\d{3})")


class _Connection:
    """One WebSocket of curl_cffi's, as the core listens to it."""

    def __init__(self, session: Any, socket: Any) -> None:
        self._session, self._socket = session, socket

    def receive(self, timeout: float) -> bytes | None:
        from curl_cffi.requests.exceptions import RequestException
        from curl_cffi.requests.websockets import WebSocketTimeout

        try:
            message, _flags = self._socket.recv(timeout=timeout)
        except WebSocketTimeout:
            return None
        except RequestException as exc:
            raise OSError(str(exc)) from exc
        return message

    def keepalive(self) -> None:
        self._socket.send(b"")

    def close(self) -> None:
        self._session.close()


class SinaStream:
    """Sina's push for one kind of symbol: its codes, and the reader of its lines."""

    name = SOURCE
    max_symbols = MAX_SYMBOLS
    keepalive_every = KEEPALIVE_SECONDS

    def __init__(
        self,
        config,
        *,
        code: Callable[[str], str],
        read: Callable[[str], list[dict[str, Any]]],
        covers: Callable[[str], bool],
        holds: Sequence[str] = (),
    ) -> None:
        self._config = config
        self._code, self._read, self.covers = code, read, covers
        self.holds = tuple(holds)

    @classmethod
    def stocks(cls, config) -> SinaStream:
        source = sina.SinaQuoteSource()
        return cls(
            config,
            code=prefixed,
            read=sina.quote_rows,
            covers=lambda symbol: source.covers("quote", symbol),
            holds=("name_flag",),
        )

    @classmethod
    def futures(cls, config) -> SinaStream:
        source = futures.SinaFuturesSource()
        return cls(
            config,
            code=futures.sina_code,
            read=futures.quote_rows,
            covers=lambda symbol: source.covers("quote", symbol),
        )

    def connect(self, symbols: Sequence[str]) -> _Connection:
        """Opened under Sina's lease, so a refusal rests every caller of the vendor."""
        from curl_cffi import requests
        from curl_cffi.requests.exceptions import RequestException
        from curl_cffi.requests.websockets import WebSocket

        if "timeout" not in inspect.signature(WebSocket.recv).parameters:
            raise OSError("pushed quotes need curl_cffi 0.17 or later: pip install -U curl_cffi")
        url = STREAM_URL + ",".join(map(self._code, symbols))
        session = requests.Session()

        def send() -> Any:
            try:
                socket = session.ws_connect(url, headers=_HEADERS, timeout=_CONNECT_SECONDS)
            except RequestException as exc:
                refused = _REFUSED.search(str(exc))
                if refused is None:
                    raise OSError(str(exc)) from exc
                return SimpleNamespace(
                    status_code=int(refused.group(1)), content=b"", headers={}, socket=None
                )
            return SimpleNamespace(status_code=101, content=b"", headers={}, socket=socket)

        try:
            reply = leased.ask(self._config, SOURCE, send)
            if reply.socket is None:
                raise OSError(f"Sina refused the stream: HTTP {reply.status_code}")
        except BaseException:
            session.close()
            raise
        return _Connection(session, reply.socket)

    def parse(self, message: bytes) -> list[dict[str, Any]]:
        lines = []
        for line in message.decode("utf-8", errors="replace").splitlines():
            code, found, fields = line.strip().partition("=")
            if found and not code.startswith("sys_"):
                lines.append(f'var hq_str_{code}="{fields}";')
        return self._read("\n".join(lines))
