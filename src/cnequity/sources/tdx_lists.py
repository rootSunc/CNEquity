"""TDX security lists on the core source protocol: every code a market lists.

``GetSecurityCountCmd`` says how many securities a market (0 Shenzhen, 1
Shanghai) lists; ``GetSecurityList`` pages them a thousand at a time from an
offset. A page that comes back empty before the declared count is a failure,
not the end of the list.
"""

from __future__ import annotations

import struct

from cnequity.sources import tdx
from equitylake_core.source import Fetcher, FetchError, Request

#: Securities per list page, as the server answers them.
PAGE = 1000


def count_request(market: int) -> Request:
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_count import (
        GetSecurityCountCmd,
    )

    command = GetSecurityCountCmd(None)
    command.setParams(market)
    return Request(
        tdx.SOURCE,
        f"security_count:{market}",
        f"tdx://security_count/{market}",
        archive=False,
        body=bytes(command.send_pkg),
    )


def list_request(market: int, start: int) -> Request:
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_list import GetSecurityList

    command = GetSecurityList(None)
    command.setParams(market, start)
    return Request(
        tdx.SOURCE,
        f"security_list:{market}:{start}",
        f"tdx://security_list/{market}?start={start}",
        archive=False,
        body=bytes(command.send_pkg),
    )


def _parse(request: Request, frame: bytes, command_cls):
    body = tdx.body_of(request, frame)
    try:
        return command_cls(None).parseResponse(body)
    except (struct.error, IndexError, ValueError, UnicodeDecodeError) as exc:
        raise FetchError(request, f"unreadable body: {exc}") from None


def securities(market: int, *, fetcher: Fetcher) -> list[dict]:
    """Every security *market* lists; raises when a page is missing."""
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_count import (
        GetSecurityCountCmd,
    )
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_list import GetSecurityList

    counted = count_request(market)
    count = int(_parse(counted, fetcher.fetch(counted), GetSecurityCountCmd) or 0)
    out: list[dict] = []
    for start in range(0, count, PAGE):
        request = list_request(market, start)
        page = _parse(request, fetcher.fetch(request), GetSecurityList)
        if not page:
            raise RuntimeError(
                f"TDX security list for market={market} ended at offset={start} "
                f"before declared count={count}"
            )
        out.extend(page)
    return out
