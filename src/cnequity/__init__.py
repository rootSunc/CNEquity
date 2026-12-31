"""cnequity — A-share data ingestion orchestrator."""

from cnequity import _core_hooks  # noqa: F401 - installs the core's callbacks

__version__ = "0.34.0"

#: Realtime quotes at the top level (``cne.quote(...)``), imported on first use
#: so ``import cnequity`` stays light.
_REALTIME = (
    "quote",
    "quote_with_receipt",
    "market",
    "market_with_receipt",
    "sectors",
    "sectors_with_receipt",
    "limit_pool",
    "limit_pool_with_receipt",
    "movers",
    "movers_with_receipt",
    "watch",
    "watch_with_receipt",
    "intraday",
    "intraday_with_receipt",
    "ticks",
    "ticks_with_receipt",
    "bars",
    "load_bars",
    "futures_params",
    "futures_params_with_receipt",
    "futures_cost",
    "futures_cost_with_receipt",
    "futures_quote",
    "futures_quote_with_receipt",
    "futures_market",
    "futures_market_with_receipt",
    "futures_watch",
    "futures_watch_with_receipt",
    "futures_intraday",
    "futures_intraday_with_receipt",
    "options_quote",
    "options_quote_with_receipt",
    "option_chain",
    "option_chain_with_receipt",
)
#: Their asyncio forms (``await cne.aquote(...)``), from :mod:`cnequity.realtime.aio`.
_REALTIME_ASYNC = (
    "AsyncClient",
    "aquote",
    "amarket",
    "asectors",
    "alimit_pool",
    "amovers",
    "awatch",
    "aintraday",
    "aticks",
    "abars",
    "afutures_params",
    "afutures_cost",
    "afutures_quote",
    "afutures_market",
    "afutures_watch",
    "afutures_intraday",
    "aoptions_quote",
    "aoption_chain",
)


#: Unified lake entrypoints (``cne.open_lake(...)``), imported on first use
#: so ``import cnequity`` stays light.
_LAKE = (
    "CNLake",
    "open_lake",
)


def __getattr__(name: str):
    import importlib

    if name in _LAKE:
        return getattr(importlib.import_module("cnequity.query.lake"), name)
    if name in _REALTIME:
        api = importlib.import_module("cnequity.realtime.api")
        return api.bars if name == "load_bars" else getattr(api, name)
    if name in _REALTIME_ASYNC:
        return getattr(importlib.import_module("cnequity.realtime.aio"), name)
    raise AttributeError(f"module 'cnequity' has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted([*globals(), *_LAKE, *_REALTIME, *_REALTIME_ASYNC])
