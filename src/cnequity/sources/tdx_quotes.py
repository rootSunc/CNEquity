"""TDX batch quotes on the core source protocol: the current quote of up to 80 securities.

One ``GetSecurityQuotesCmd`` packet names up to 80 ``(market, code)`` pairs and
the answer holds each one's current quote: last price, the exchange's previous
close (前收盘), open, high, low, volume in lots and turnover. Prices are raw
wire integers, scaled by the security coefficient (1/100 for stocks, 1/1000
for funds and bonds).

Two datasets read it, both only while a session is the current one: the
``daily_bars`` tip (a closed session's bar for most of the market in about a
hundred packets) and ``corporate_actions`` detection (an adjusted previous
close marks an ex-date). A quote is a snapshot, so a request names its batch,
not a time; answers are not archived, as before.
"""

from __future__ import annotations

import struct
from collections.abc import Sequence

from cnequity.sources import tdx
from equitylake_core.source import Fetcher, FetchError, Request

#: Securities per packet: the most the command accepts.
PER_REQUEST = 80


def request_for(pairs: Sequence[tuple[int, str]]) -> Request:
    """The quote request for *pairs* (``(market, code)``, at most ``PER_REQUEST``)."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_security_quotes import (
        GetSecurityQuotesCmd,
    )

    command = GetSecurityQuotesCmd(None)
    command.setParams(list(pairs))
    market, code = pairs[0]
    return Request(
        tdx.SOURCE,
        f"quotes:{market}:{code}+{len(pairs)}",
        f"tdx://quotes/{market}/{code}?count={len(pairs)}",
        params=(("first", f"{market}:{code}"), ("count", str(len(pairs)))),
        archive=False,
        body=bytes(command.send_pkg),
    )


def records(request: Request, frame: bytes) -> list[dict]:
    """The quotes a response *frame* holds; :class:`FetchError` if it cannot be read."""
    from cnequity.adapters.tdx_protocol._wire.parser.std.get_security_quotes import (
        GetSecurityQuotesCmd,
    )

    body = tdx.body_of(request, frame)
    try:
        return list(GetSecurityQuotesCmd(None).parseResponse(body) or [])
    except (struct.error, IndexError, ValueError, UnicodeDecodeError) as exc:
        raise FetchError(request, f"unreadable quotes body: {exc}") from None


def ask(pairs: Sequence[tuple[int, str]], *, config=None, session=None) -> list[dict]:
    """The quotes of every pair, ``PER_REQUEST`` to a packet, in order.

    A packet that gets no readable answer raises :class:`FetchError`: a caller
    that reads the whole market from these quotes leaves it to its fallback.
    """
    if not pairs:
        return []
    own = session is None
    session = session or tdx.Session(config)
    fetcher = Fetcher({tdx.SOURCE: session.policy()})
    out: list[dict] = []
    try:
        for start in range(0, len(pairs), PER_REQUEST):
            request = request_for(pairs[start : start + PER_REQUEST])
            out.extend(records(request, fetcher.fetch(request)))
    finally:
        if own:
            session.close()
    return out
