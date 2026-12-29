"""Total share counts as the lake knows them, for valuation arithmetic.

The daily valuation step and the valuation-basis repair both read them; it
used to live in the repair module.
"""

from __future__ import annotations

from datetime import datetime, timezone

import polars as pl

from cnequity.config import Config
from cnequity.query.parquet_scan import has_dataset


def load_share_counts(config: Config, *, all_vintages: bool = False) -> pl.DataFrame:
    """Latest known total share count per (symbol, change_date), or empty.

    With all_vintages, keep announcement dates for point-in-time valuation.
    Empty only when the lake holds no share history; a history that cannot
    be read is an error, not a reason to keep estimates silently.
    """
    from cnequity.query import load

    schema = {"symbol": pl.Utf8, "change_date": pl.Date}
    if all_vintages:
        schema["announce_date"] = pl.Date
    schema["total_shares"] = pl.Float64
    if not has_dataset(config, "share_structure"):
        return pl.DataFrame(schema=schema)
    frame = load(
        "share_structure",
        as_of=datetime.now(timezone.utc).date(),
        all_vintages=all_vintages,
        config=config,
    )
    return frame.select([name for name in schema if name in frame.columns])
