"""This market's vendors: default pacing and in-flight caps.

The limiters in ``domain.rate_limit`` know no vendor; the throttle, the
limits report and the run receipt start from these tables and lay the
config's ``[sources]`` values over them.
"""

from __future__ import annotations

# Code-level defaults for minimal TOML and programmatic Config callers. The
# packaged example may override these per source; omission must not turn a
# network adapter into an unpaced request loop.
DEFAULT_SOURCE_INTERVALS: dict[str, float] = {
    "eastmoney": 0.5,
    "eastmoney_dc": 1.0,
    "eastmoney_nid": 1.0,
    "ths": 1.0,
    "ths_pages": 3.0,
    "ths_bonus": 3.0,
    "ths_data": 3.0,
    "cninfo": 1.0,
    "pboc": 1.0,
    "safe": 2.0,
    "nbs": 1.0,
    "exchange": 1.0,
    "futures_exchange": 1.0,
    "sw": 1.0,
    "cni": 1.0,
    "tdx_fin": 1.0,
    "sina": 0.3,
    "sina_bars": 1.0,
    # Realtime quotes only (cnequity.realtime).
    "tencent": 0.3,
    "bse": 1.0,
    "baostock": 1.0,
    "tushare": 1.0,
    "ths_official": 0.4,
    "jin10": 1.0,
}
# Family-wide in-flight defaults for configs that omit source caps. Aliases
# with a stricter published example cap (THS pages, Sina bars) set the family
# default; explicit source caps still determine the family limit when present.
DEFAULT_SOURCE_CONCURRENCY: dict[str, int] = {
    "eastmoney": 4,
    "eastmoney_dc": 2,
    "eastmoney_nid": 1,
    "ths": 1,
    "cninfo": 2,
    "pboc": 2,
    "safe": 1,
    "nbs": 2,
    "exchange": 2,
    "futures_exchange": 1,
    "sw": 1,
    "cni": 1,
    # Overlapping requests on shared connections, not that many connections.
    "tdx_protocol": 16,
    "tdx_fin": 1,
    "sina": 2,
    "tencent": 2,
    "bse": 2,
    "baostock": 1,
    "tushare": 2,
    "ths_official": 2,
    "jin10": 1,
}

#: Sources that need the user's own credential, and the ``Config`` attribute
#: that holds it. ``config.keyed_sources`` says where each one is read from.
CREDENTIAL_ATTRS = {"tushare": "tushare_token", "ths_official": "ths_official_api_key"}

#: Off until the config switches them on. Every other source is on until switched off.
OPT_IN_SOURCES = frozenset(CREDENTIAL_ATTRS)
