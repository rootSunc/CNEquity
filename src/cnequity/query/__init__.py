from cnequity.domain.adjustment import ExchangeAdjustment
from cnequity.domain.pit import PitMode, PitQuality
from cnequity.domain.universe_profiles import (
    UniverseProfile,
    UniverseProfileError,
    list_universe_profiles,
    profile_scope_hash,
    resolve_universe_profile,
    scope_hash,
    show_universe_profile,
)
from cnequity.query.breadth import (
    MARKET_BREADTH_METRICS,
    compute_market_breadth,
    market_breadth_from_frames,
    market_breadth_symbols,
)
from cnequity.query.lake import CNLake, open_lake
from cnequity.query.market import (
    register_adjustment,
    register_read_scope,
    register_unpublished_rows,
)
from cnequity.query.prior_close import previous_close
from cnequity.query.profile import ProfileError, load_profile
from cnequity.query.reader import (
    dataset_schema,
    list_datasets,
    load,
    read_scope,
    resolve_config,
    scan,
)
from cnequity.query.receipt import ReadReceiptError, ReadResult, load_with_receipt
from cnequity.query.resample import resample_minute_history, resample_trade_bars
from cnequity.query.state import (
    DatasetState,
    RevisionChange,
    dataset_attempt,
    dataset_revisions,
    dataset_state,
)
from cnequity.query.universe import ExchangeReadScope
from cnequity.storage.bar_preview import read_daily_bar_preview

# How this market adjusts prices; the reader asks it for every adjust= load.
register_adjustment(ExchangeAdjustment())
register_read_scope(ExchangeReadScope())
# Daily bars a sweep has sealed per symbol, before the market-wide publish.
register_unpublished_rows("daily_bars", read_daily_bar_preview)

__all__ = [
    "MARKET_BREADTH_METRICS",
    "compute_market_breadth",
    "market_breadth_from_frames",
    "market_breadth_symbols",
    "CNLake",
    "DatasetState",
    "dataset_schema",
    "dataset_state",
    "dataset_revisions",
    "RevisionChange",
    "dataset_attempt",
    "list_datasets",
    "load",
    "load_profile",
    "load_with_receipt",
    "open_lake",
    "previous_close",
    "read_scope",
    "ProfileError",
    "ReadReceiptError",
    "ReadResult",
    "resolve_config",
    "resample_minute_history",
    "resample_trade_bars",
    "scan",
    "PitMode",
    "PitQuality",
    "UniverseProfile",
    "UniverseProfileError",
    "list_universe_profiles",
    "profile_scope_hash",
    "resolve_universe_profile",
    "scope_hash",
    "show_universe_profile",
]
