from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

PREFIX_WHITELIST = {
    "SH": ("60", "68"),
    "SZ": ("00", "30"),
    # 92 = BSE today; 43/83/87 = pre-transfer NEEQ codes that delisted (or still
    # quote) under the old numbering — needed so recovered names enter all_a.
    "BJ": ("92", "43", "83", "87"),
}

EXCLUDED_PREFIXES = tuple(f"{p}" for p in range(81, 90))

# SSE reserves 689xxx for CDRs (存托凭证). They trade on SH and stay in fetch
# scope (is_all_a_symbol), but are not common stock: primary sources (sina adj
# factors, tdx xdxr) have no coverage and the all_a selection universe excludes
# them (see query/universe.py).
CDR_PREFIXES = ("689",)

# Exchange-traded funds / LOFs. Kept in instruments + daily_bars for UI/quotes,
# but NOT in PREFIX_WHITELIST — all_a research universe excludes them.
# Exchange-traded fund products: ETFs and LOFs, both of which quote on-exchange
# with real volume.
#
# SH is enumerated rather than written as "51" because 519xxx is *not* one of
# these — it is the open-end fund code space, sold and redeemed at NAV away from
# the exchange. A "51" prefix swept all 188 of them into the tradable universe,
# and TDX answered with a NAV series: 436,533 rows in `daily_bars` carrying a
# close but zero volume and zero turnover on every single one, against 95-99%
# non-zero volume for every genuine prefix beside it.
SH_LOF_PREFIXES = ("501", "502", "506")

# Listed REITs. They trade and distribute like the funds above and are typed
# ``etf`` with them.
REIT_PREFIXES = {"SH": ("508",), "SZ": ("180", "181")}

# Funds whose trading codes may end in any digit.
_SH_ANY_ENDING = SH_LOF_PREFIXES + REIT_PREFIXES["SH"]

ETF_PREFIXES = {
    "SH": (
        *SH_LOF_PREFIXES,
        *REIT_PREFIXES["SH"],
        "510",
        "511",
        "512",
        "513",
        "514",
        "515",
        "516",
        "517",
        "518",
        "52",
        "53",
        "551",
        "56",
        "58",
    ),
    "SZ": ("15", "16", *REIT_PREFIXES["SZ"]),
}

# Temporary ETF subscription / allotment placeholders that TDX lists as if they
# were securities. They are not tradable equities: a daily instruments compact
# that sees them vanish invents a delist_date, and they inflate the "delisted"
# count with noise like ``认购款``. Drop at ingest; purge from curated.
SUBSCRIPTION_PLACEHOLDER_NAMES = frozenset({"认购款", "申购款"})  # i18n-ignore: vendor names

#: The exchanges' day markers in front of a short name: ex-dividend, ex-rights,
#: both, a new listing's first day (N) and its next days without limits (C).
_NAME_FLAG = re.compile(r"^(XD|XR|DR|N|C)(?=[^\x00-\x7f])")

#: The exchanges' short-name field is eight GBK bytes, so a flag can push the
#: end of a four-character name out of it: ``XD贵州茅`` is 贵州茅台.
SHORT_NAME_BYTES = 8


def split_name_flag(name: str | None) -> tuple[str | None, str | None]:
    """``("贵州茅", "XD")`` from ``"XD贵州茅"``: the name and its day marker, if any."""
    if not name:
        return name, None
    match = _NAME_FLAG.match(name)
    if match is None:
        return name, None
    return name[match.end() :], match.group(1)


def name_may_be_cut(name: str | None, flag: str | None) -> bool:
    """True when *flag* left no room in the short-name field for another character."""
    if not flag or not name:
        return False
    used = len(flag) + len(name.encode("gbk", errors="replace"))
    return used > SHORT_NAME_BYTES - 2


def uncut_name(name: str | None, flag: str | None, known: str | None) -> str | None:
    """*known* where *flag* cost *name* its end, else *name*.

    Only a flagged name is completed: an unflagged one that shortened is a
    rename (``寒武纪-U`` to ``寒武纪``), and the vendor is right about it.
    """
    if flag and name and known and len(known) > len(name) and known.startswith(name):
        return known
    return name


def unflag_names(names: list[str | None], symbols: list[str], known: Mapping[str, str]) -> list:
    """*names* without their day markers, cut ones completed from *known* (symbol to name)."""
    out = []
    for name, symbol in zip(names, symbols, strict=True):
        bare, flag = split_name_flag(name)
        out.append(uncut_name(bare, flag, split_name_flag(known.get(symbol))[0]))
    return out


# Numeric bands the exchanges have actually issued equity codes from, as
# ``(exchange, first, last_exclusive)``. Narrower than PREFIX_WHITELIST, which
# admits e.g. all of 60xxxx — enumerating every prefix would mean 50,000 codes
# where ~14,000 covers the issued space.
#
# This exists because no free source will hand over a list of *delisted* codes.
# Sweeping the space and asking a vendor "did this code ever trade" reconstructs
# the delisted set from the outside, which is the only route to a
# survivorship-free universe once the vendor lists are unavailable. Widen a band
# if a probe finds live codes at its edge; the sweep is cheap enough that erring
# wide costs minutes, while erring narrow silently loses delisted names.
ISSUED_CODE_BANDS: tuple[tuple[str, int, int], ...] = (
    ("SH", 600000, 606000),  # main board: 600/601/603/605
    ("SH", 688000, 689000),  # STAR (689xxx CDRs excluded from all_a)
    ("SZ", 1, 5000),  # main board 000/001, SME 002, 003
    ("SZ", 300000, 302000),  # ChiNext (300) + registration-based (301)
    ("BJ", 920000, 921000),  # BSE current numbering
    # Legacy NEEQ → BSE numbering. Most survivors were renumbered into 92xxxx;
    # the codes that *didn't* transfer are exactly the delisted set the SH/SZ
    # bands miss. ~21k probes, one-time, resumable.
    ("BJ", 430000, 431000),
    ("BJ", 830000, 840000),
    ("BJ", 870000, 880000),
)


# Exchanges the TDX protocol serves. It rejects anything else outright
# ("市场代码错误, 目前只支持沪深市场"), so the Beijing exchange has no TDX route
# at all — which is why the lake carried zero BJ instruments despite
# PREFIX_WHITELIST admitting the prefix, and why `universe="all_a"` silently
# meant "Shanghai and Shenzhen only". BJ bars come from Sina instead.
TDX_EXCHANGES = frozenset({"SH", "SZ"})


def is_tdx_servable(symbol: str) -> bool:
    """Whether the TDX protocol can serve this symbol's quotes."""
    try:
        return parse_symbol(symbol).exchange in TDX_EXCHANGES
    except ValueError:
        return False


def split_by_quote_source(symbols: list[str]) -> tuple[list[str], list[str]]:
    """Partition into ``(tdx_servable, needs_fallback)`` preserving order."""
    tdx, fallback = [], []
    for symbol in symbols:
        (tdx if is_tdx_servable(symbol) else fallback).append(symbol)
    return tdx, fallback


def issued_code_space() -> list[str]:
    """Every equity symbol the exchanges could plausibly have issued, ascending."""
    out: list[str] = []
    seen: set[str] = set()
    for exchange, first, last in ISSUED_CODE_BANDS:
        for num in range(first, last):
            symbol = format_symbol(f"{num:06d}", exchange)
            if symbol not in seen:
                seen.add(symbol)
                out.append(symbol)
    return out


@dataclass(frozen=True)
class SymbolInfo:
    symbol: str
    code: str
    exchange: str


def parse_symbol(symbol: str) -> SymbolInfo:
    if "." not in symbol:
        raise ValueError(f"Invalid symbol format: {symbol}")
    code, exchange = symbol.rsplit(".", 1)
    exchange = exchange.upper()
    if exchange not in ("SH", "SZ", "BJ"):
        raise ValueError(f"Unknown exchange: {exchange}")
    return SymbolInfo(symbol=symbol, code=code, exchange=exchange)


_CODE = re.compile(r"^(?P<code>\d{6})(?:\.(?P<suffix>SH|SZ|BJ|SS))?$", re.IGNORECASE)
_PREFIXED = re.compile(r"^(?P<prefix>SH|SZ|BJ)(?P<code>\d{6})$", re.IGNORECASE)


def infer_symbol(code: str, *, kind: str | None = None) -> str:
    """The lake symbol of a bare six-digit *code*: a stock, fund or bond, or an index."""
    if kind == "index":
        if code.startswith("399"):
            return f"{code}.SZ"
        if code.startswith("899"):
            return f"{code}.BJ"
        return f"{code}.SH"
    if code.startswith(PREFIX_WHITELIST["BJ"]):
        return f"{code}.BJ"
    # 117xxx are Shenzhen's exchangeable bonds; the other 11xxxx, 100xxx, 132xxx
    # and 145xxx convertible and exchangeable bonds are Shanghai's.
    if code.startswith("117"):
        return f"{code}.SZ"
    if code.startswith(("6", "5", "900", "11", "100", "132", "145")):
        return f"{code}.SH"
    return f"{code}.SZ"


def spell_symbol(query: str, *, kind: str | None = None) -> str | None:
    """``600519``, ``sh600519``, ``600519.sh`` or ``600519.SS`` as the lake spells it.

    ``None`` when *query* is none of these: a name, or another market's symbol.
    """
    query = query.strip()
    if match := _CODE.match(query):
        suffix = (match.group("suffix") or "").upper()
        if suffix:
            return f"{match.group('code')}.{'SH' if suffix == 'SS' else suffix}"
        return infer_symbol(match.group("code"), kind=kind)
    if match := _PREFIXED.match(query):
        return f"{match.group('code')}.{match.group('prefix').upper()}"
    return None


def lake_symbols(symbols: str | Iterable[str], *, kind: str | None = None) -> list[str]:
    """*symbols* in the lake's spelling, in order and without repeats.

    Anything with a dot that is not a six-digit code (``CU2501.SHF``) passes
    unchanged. A string without one names no symbol the lake could hold, so it
    raises :class:`ValueError` rather than match nothing.
    """
    queries = [symbols] if isinstance(symbols, str) else list(symbols)
    out: list[str] = []
    for query in queries:
        spelled = spell_symbol(query, kind=kind)
        if spelled is None:
            if "." not in query:
                raise ValueError(
                    f"{query!r} is not a symbol; write it as 600519.SH "
                    "(600519 and sh600519 are accepted too)"
                )
            spelled = query
        out.append(spelled)
    return list(dict.fromkeys(out))


def format_symbol(code: str, exchange: str) -> str:
    return f"{code}.{exchange.upper()}"


def infer_exchange_from_code(code: str) -> str:
    """Infer an exchange from a six-digit equity code when the feed omits it.

    Legacy Beijing/NEEQ codes remain valid universe members, so recognizing
    only today's ``92xxxx`` BSE range silently drops or mislabels ``43/83/87``
    codes in source adapters that do not provide a market field.
    """
    normalized = str(code).strip().zfill(6)
    if normalized.startswith(("60", "68")):
        return "SH"
    if normalized.startswith(PREFIX_WHITELIST["BJ"]):
        return "BJ"
    return "SZ"


#: The stocks Baostock serves daily bars, adjustment factors and history for:
#: SH main board and STAR, SZ main board and ChiNext. Not Beijing, not funds,
#: and not SH ``000xxx``, which are indices there.
BAOSTOCK_STOCK_PREFIXES = {"SH": ("60", "688"), "SZ": ("00", "30")}
_BAOSTOCK_MARKETS = {"SH": "sh", "SZ": "sz", "BJ": "bj"}


def is_baostock_stock(symbol: str) -> bool:
    """Whether Baostock has a stock series for *symbol* (``600519.SH``)."""
    code, _, exchange = str(symbol).partition(".")
    return code.startswith(BAOSTOCK_STOCK_PREFIXES.get(exchange, ()))


def to_baostock_symbol(symbol: str) -> str:
    """``600519.SH`` -> ``sh.600519`` (Baostock's market-prefixed form)."""
    info = parse_symbol(symbol)
    prefix = _BAOSTOCK_MARKETS.get(info.exchange, info.exchange.lower())
    return f"{prefix}.{info.code}"


def from_baostock_symbol(code: str) -> str | None:
    """``sh.600519`` -> ``600519.SH``; None for a market the lake does not model."""
    if not isinstance(code, str) or "." not in code:
        return None
    prefix, num = code.split(".", 1)
    exchange = {v: k for k, v in _BAOSTOCK_MARKETS.items()}.get(prefix.lower())
    if exchange is None or len(num) != 6 or not num.isdigit():
        return None
    return format_symbol(num, exchange)


def is_all_a_symbol(code: str, exchange: str) -> bool:
    if not isinstance(code, str) or len(code) != 6 or not code.isdigit():
        return False
    exchange = exchange.upper()
    # 81–89 is a SH/SZ reservation (bonds etc.); BJ's legacy 83xxxx NEEQ
    # band must not be caught by the same digit check.
    if exchange in ("SH", "SZ") and any(code.startswith(p) for p in EXCLUDED_PREFIXES):
        return False
    prefixes = PREFIX_WHITELIST.get(exchange, ())
    return any(code.startswith(p) for p in prefixes)


def is_cdr_symbol(code: str, exchange: str) -> bool:
    """Whether *code* is a CDR (Chinese Depositary Receipt, SH 689xxx segment)."""
    if not isinstance(code, str) or len(code) != 6 or not code.isdigit():
        return False
    return exchange.upper() == "SH" and any(code.startswith(p) for p in CDR_PREFIXES)


def is_cdr(symbol: str) -> bool:
    """Recognize a depositary receipt by its qualified trading symbol."""
    try:
        info = parse_symbol(symbol)
    except ValueError:
        return False
    return is_cdr_symbol(info.code, info.exchange)


def is_etf_symbol(code: str, exchange: str) -> bool:
    """Whether *code* is an exchange-traded fund, LOF or REIT on SH/SZ."""
    if not isinstance(code, str) or len(code) != 6 or not code.isdigit():
        return False
    prefixes = ETF_PREFIXES.get(exchange.upper(), ())
    if not any(code.startswith(p) for p in prefixes):
        return False
    # SSE ETF secondary-market codes end in 0. Codes ending in 1 and 3
    # identify creation/redemption and subscription respectively, even when
    # TDX gives them the fund's normal name and a padded quote series.
    # This rule does not apply to Shanghai LOFs and REITs or to Shenzhen funds.
    return exchange.upper() != "SH" or code.startswith(_SH_ANY_ENDING) or code.endswith("0")


def is_reit_symbol(symbol: str) -> bool:
    """Whether *symbol* is a listed REIT."""
    code, _, exchange = symbol.partition(".")
    return code.startswith(REIT_PREFIXES.get(exchange, ())) and is_etf_symbol(code, exchange)


def is_subscription_placeholder(name: str | None, symbol: str | None = None) -> bool:
    """TDX allotment / subscription stubs (``认购款``), not tradable securities."""
    if symbol:
        try:
            info = parse_symbol(symbol)
        except ValueError:
            pass
        else:
            if (
                info.exchange == "SH"
                and len(info.code) == 6
                and info.code.isdigit()
                and info.code.startswith(ETF_PREFIXES["SH"])
                and not info.code.startswith(_SH_ANY_ENDING)
                and info.code.endswith(("1", "3"))
            ):
                return True
    if not name:
        return False
    # Some TDX stock-list responses use C-style NUL padding for fixed-width
    # names (for example ``认购款\x00\x00``). Treat that padding as transport
    # noise before matching; otherwise the stub survives compaction and can be
    # mistaken for a real instrument that was delisted on the snapshot date.
    stripped = name.strip().rstrip("\x00").strip()
    if stripped in SUBSCRIPTION_PLACEHOLDER_NAMES:
        return True
    return any(stripped.endswith(marker) for marker in SUBSCRIPTION_PLACEHOLDER_NAMES)


# Ingest scope policies for `[universe].ingest`.  These bound what the daily
# fetch asks the vendors for; they are NOT the research selection universe
# (see `domain/universe_profiles.py`), and they deliberately keep ST,
# suspended, CDR and delisted names — dropping those is the survivorship bias
# the lake exists to avoid.
INGEST_UNIVERSES = frozenset({"all_a", "all_a_sh_sz", "all_instruments"})


def in_ingest_universe(code: str, exchange: str, universe: str = "all_a") -> bool:
    """Whether *code* belongs to the configured ingest scope.

    ``all_instruments`` restores the historical behaviour of fetching every
    code ``instruments`` lists, including the ETF/LOF quote codes.
    """
    if universe == "all_instruments":
        return True
    if not is_all_a_symbol(code, exchange):
        return False
    if universe == "all_a_sh_sz":
        return exchange.upper() != "BJ"
    return True


def filter_ingest_universe(symbols, universe: str = "all_a") -> list[str]:
    """Return *symbols* restricted to the ingest scope, order preserved.

    An unparseable symbol is dropped by every scope except
    ``all_instruments``: the fetch layer cannot route it either way, and
    keeping it only feeds an unfillable key to the coverage gate.
    """
    if universe == "all_instruments":
        return list(symbols)
    kept: list[str] = []
    for symbol in symbols:
        try:
            info = parse_symbol(symbol)
        except ValueError:
            continue
        if in_ingest_universe(info.code, info.exchange, universe):
            kept.append(symbol)
    return kept
