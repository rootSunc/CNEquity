"""cnequity — A-share data ingestion orchestrator."""

from cnequity import _core_hooks  # noqa: F401 - installs the core's callbacks

__version__ = "0.30.0"

#: Realtime quotes at the top level (``cne.quote(...)``), imported on first use
#: so ``import cnequity`` stays light.
_REALTIME = (
    "quote",
    "quote_with_receipt",
    "market",
    "market_with_receipt",
    "watch",
    "intraday",
    "intraday_with_receipt",
    "ticks",
    "ticks_with_receipt",
    "bars",
    "load_bars",
    "futures_quote",
    "futures_quote_with_receipt",
    "futures_market",
    "futures_market_with_receipt",
    "futures_watch",
)


def __getattr__(name: str):
    if name in _REALTIME:
        import importlib

        api = importlib.import_module("cnequity.realtime.api")
        return api.bars if name == "load_bars" else getattr(api, name)
    raise AttributeError(f"module 'cnequity' has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted([*globals(), *_REALTIME])
