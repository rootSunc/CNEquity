"""Symbol spellings and units the realtime sources share.

The lake's symbols are ``<code>.<SH|SZ|BJ>``; Sina and Tencent spell them
``sh600519``; TDX names a market id and a code. What a security *is* decides
two things a source must get right: the price scale on the TDX wire, and
how ``volume`` is converted. Stocks and funds go to shares (the lake stores
股, :mod:`cnequity.domain.units`); convertible bonds to 张 (bonds of 100
yuan face), as ``convertible_bond_bars`` stores them; index volumes keep the
vendor's number, as ``index_bars`` does (all three vendors send the same
value, 139,700,159 for 000300.SH on 2026-12-18).

A lot is 100 shares of a stock or fund and 10 张 of a convertible bond:
Tencent and TDX send lots, Sina shares and 张 (111012.SH on 2026-12-18:
977,316 lots on Tencent and TDX, 9,773,160 on Sina, 7,334,624,583 yuan at
about 750 a 张).
"""

from __future__ import annotations

from cnequity.domain.symbols import parse_symbol
from cnequity.domain.units import SHARES_PER_LOT

#: TDX market ids.
TDX_MARKETS = {"SZ": 0, "SH": 1}
#: What :func:`asset` answers.
ASSETS = ("stock", "b_stock", "fund", "index", "convertible_bond", "bond")
#: Code prefixes of the convertible and exchangeable bonds the exchanges trade
#: in public (the 117 / 124 / 145 private placements are left out).
CONVERTIBLE_PREFIXES = {
    "SH": ("110", "111", "113", "118", "132"),
    "SZ": ("120", "123", "127", "128"),
}
#: 张 in a lot of a convertible bond.
BONDS_PER_LOT = 10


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
    if code.startswith(CONVERTIBLE_PREFIXES.get(exchange, ())):
        return "convertible_bond"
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
    """A volume in lots as the lake stores it: shares, 张 for a convertible bond,
    or the vendor's number for an index."""
    if lots is None:
        return None
    kind = asset(symbol)
    if kind == "index":
        return int(lots)
    return int(lots) * (BONDS_PER_LOT if kind == "convertible_bond" else SHARES_PER_LOT)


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
