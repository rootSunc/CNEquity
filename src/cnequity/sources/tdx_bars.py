"""TDX K-lines of any period, for stocks or indices: the page, its bars, and the walk back.

A page holds up to :data:`PAGE_SIZE` bars counted back from the newest, so it
is named by its offset, and an offset means something only for the walk that
asked it: a new bar shifts every page by one. :func:`walk` therefore reads one
symbol's pages as one answer (``history_window.window_pages``).
"""

from __future__ import annotations

import struct
from collections.abc import Callable, Sequence
from datetime import date, datetime
from typing import TypeVar

from cnequity.sources import tdx
from cnequity.sources.tdx_protocol.history_window import window_pages
from equitylake_core.source import FetchError, Request

Page = TypeVar("Page")

#: Bars per page: the most the command returns.
PAGE_SIZE = 800
#: How deep a walk may go, in pages; the wire's 16-bit offset stops it sooner.
MAX_PAGES = 1000
#: The daily period; an intraday one is the dataset's to name.
DAILY = 9
MARKETS = {"SH": 1, "SZ": 0, "BJ": 2}


def _command(category: int, index: bool):
    # An index has its own command: the stock one mis-decodes its dates.
    from cnequity.sources.tdx_protocol._wire.parser.std.get_index_bars import GetIndexBarsCmd
    from cnequity.sources.tdx_protocol._wire.parser.std.get_security_bars import (
        GetSecurityBarsCmd,
    )

    command = (GetIndexBarsCmd if index else GetSecurityBarsCmd)(None)
    command.category = category
    return command


def page_request(
    key: str,
    path: str,
    symbol: str,
    offset: int,
    *,
    category: int = DAILY,
    market: int,
    index: bool = False,
    params: tuple[tuple[str, str], ...] = (),
) -> Request:
    """The page of *symbol*'s bars that starts *offset* bars back from the newest."""
    code = symbol.partition(".")[0]
    command = _command(category, index)
    command.setParams(category, market, code, offset, PAGE_SIZE)
    return Request(
        tdx.SOURCE,
        f"{key}:{offset}",
        f"tdx://{path}/{market}/{code}?start={offset}",
        params=(("symbol", symbol), *params, ("start", str(offset))),
        body=bytes(command.send_pkg),
    )


def symbol_of(request: Request) -> str:
    return dict(request.params)["symbol"]


def records(
    request: Request, frame: bytes, *, category: int = DAILY, index: bool = False
) -> list[dict]:
    """The bars a response *frame* holds; :class:`FetchError` if it cannot be read."""
    body = tdx.body_of(request, frame)
    try:
        return list(_command(category, index).parseResponse(body) or [])
    except (struct.error, IndexError, ValueError) as exc:
        kind = "index bars" if index else "bars"
        raise FetchError(request, f"unreadable {kind} body: {exc}") from None


class _WalkError(RuntimeError):
    """``window_pages`` refused the walk (limit, repeat, order, moved tip)."""


def walk(
    request: Request,
    fetch: Callable[[int], Page],
    stamps: Callable[[Page], Sequence[date | datetime | None]],
    start: date,
    end: date,
    *,
    seek: bool,
    label: str,
    limit_message: str,
    page_limit: int = MAX_PAGES,
    strict_limit: bool = True,
    detect_repeats: bool = True,
    on_page: Callable[[], None] | None = None,
) -> list[Page]:
    """The pages holding [*start*, *end*]; a walk that cannot be trusted fails *request*."""
    try:
        return list(
            window_pages(
                fetch,
                stamps,
                start,
                end,
                page_size=PAGE_SIZE,
                page_limit=page_limit,
                seek=seek,
                strict_limit=strict_limit,
                detect_repeats=detect_repeats,
                error=_WalkError,
                label=label,
                limit_message=limit_message,
                on_page=on_page,
            )
        )
    except _WalkError as exc:
        raise FetchError(request, str(exc)) from None
