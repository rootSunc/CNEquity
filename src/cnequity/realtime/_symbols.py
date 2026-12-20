"""Symbol spellings and units the realtime sources share.

The lake's symbols are ``<code>.<SH|SZ|BJ>``; Sina and Tencent spell them
``sh600519``; TDX names a market id and a code. What a security *is* decides
two things a source must get right: the price scale on the TDX wire, and
whether ``volume`` is converted to shares. Stocks and funds are converted
(the lake stores 股, :mod:`cnequity.domain.units`); index volumes keep the
vendor's number, as ``index_bars`` does (all three vendors send the same
value, 139,700,159 for 000300.SH on 2026-12-18).
"""

from __future__ import annotations

from cnequity.domain.symbols import parse_symbol
from cnequity.domain.units import SHARES_PER_LOT

#: TDX market ids.
TDX_MARKETS = {"SZ": 0, "SH": 1}
#: What :func:`asset` answers.
ASSETS = ("stock", "b_stock", "fund", "index", "bond")


def split(symbol: str) -> tuple[str, str]:
    """``(code, exchange)`` of a lake symbol; :class:`ValueError` for another spelling."""
    info = parse_symbol(symbol)
    return info.code, info.exchange


def prefixed(symbol: str) -> str:
    """``600519.SH`` as Sina and Tencent spell it: ``sh600519``."""
    code, exchange = split(symbol)
    return f"{exchange.lower()}{code}"


def from_prefixed(code: str) -> str:
    """``sh600519`` back to ``600519.SH``."""
    return f"{code[2:]}.{code[:2].upper()}"


def asset(symbol: str) -> str | None:
    """What *symbol* is (one of :data:`ASSETS`), or ``None`` when its code says nothing known."""
    from cnequity.sources.tdx_protocol._wire.helper import get_security_type

    try:
        code, exchange = split(symbol)
    except ValueError:
        return None
    if exchange == "BJ":
        return "index" if code.startswith("899") else "stock"
    try:
        kind = get_security_type(TDX_MARKETS[exchange], code)
    except NotImplementedError:
        return None
    return {
        "A_STOCK": "stock",
        "B_STOCK": "b_stock",
        "FUND": "fund",
        "INDEX": "index",
        "BOND": "bond",
    }.get(kind.split("_", 1)[1])


def shares(symbol: str, lots: float | int | None) -> int | None:
    """A volume in lots as the lake stores it: shares, or the vendor's number for an index."""
    if lots is None:
        return None
    if asset(symbol) == "index":
        return int(lots)
    return int(lots) * SHARES_PER_LOT


def positive(value: float | None) -> float | None:
    """*value* when it is a price (> 0); vendors send 0 for "none"."""
    return value if value is not None and value > 0 else None


def number(text: str) -> float | None:
    """A vendor's numeric field, or ``None`` for an empty or unreadable one."""
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if value == value else None
