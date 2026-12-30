"""What an A-share code is: its parts, its exchange and the kind of security it names."""

from cnequity.domain.symbols import (
    ETF_PREFIXES,
    PREFIX_WHITELIST,
    SymbolInfo,
    is_all_a_symbol,
    is_cdr_symbol,
    is_etf_symbol,
    parse_symbol,
)

__all__ = [
    "ETF_PREFIXES",
    "PREFIX_WHITELIST",
    "SymbolInfo",
    "is_all_a_symbol",
    "is_cdr_symbol",
    "is_etf_symbol",
    "parse_symbol",
]
