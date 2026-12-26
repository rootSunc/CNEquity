"""The vendor's sparse factor series, one small Parquet per symbol.

``meta/adj_factors_cache/600519_SH_hfq.parquet`` holds ``trade_date, factor``
as Sina published it; ``…_hfq_baostock.parquet`` is the series of a security
whose factors arbitration moved to baostock. Everything that reads or writes
those files goes through here.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.domain.adjustment import STORED_ADJUST_TYPE
from equitylake_core.files import write_parquet_atomic

#: The declared backup vendor for this dataset. Rows it produced say so.
BACKUP_SOURCE = "baostock"
#: The kind of a series kept for a security switched to the backup vendor.
BACKUP_KIND = f"{STORED_ADJUST_TYPE}_{BACKUP_SOURCE}"

_EMPTY = pl.DataFrame(schema={"symbol": pl.Utf8, "trade_date": pl.Date, "factor": pl.Float64})


def cache_dir(config: Config) -> Path:
    return config.meta_root / "adj_factors_cache"


def cache_path(config: Config, symbol: str, kind: str = STORED_ADJUST_TYPE) -> Path:
    return cache_dir(config) / f"{symbol.replace('.', '_')}_{kind}.parquet"


def load_cache(config: Config, symbol: str, kind: str = STORED_ADJUST_TYPE) -> pl.DataFrame | None:
    path = cache_path(config, symbol, kind)
    if not path.exists():
        return None
    return pl.read_parquet(path).select(["trade_date", "factor"])


def load_caches(
    config: Config, symbols: Iterable[str], kind: str = STORED_ADJUST_TYPE
) -> pl.DataFrame:
    """``symbol, trade_date, factor`` of every cached series among *symbols*, in one scan.

    A symbol whose cache is missing or empty has no row. Opening the ~8,500
    files one at a time took about 20 s of every derive; one scan takes under 1 s.
    """
    root = cache_dir(config)
    if not root.is_dir():
        return _EMPTY.clone()
    present = {entry.name for entry in os.scandir(root)}
    names = {cache_path(config, symbol, kind).name: symbol for symbol in symbols}
    names = {name: symbol for name, symbol in names.items() if name in present}
    if not names:
        return _EMPTY.clone()
    return (
        pl.scan_parquet([root / name for name in names], include_file_paths="_path")
        .select(
            pl.col("_path")
            .str.extract(r"([^/\\]+)$")
            .replace_strict(names, return_dtype=pl.Utf8)
            .alias("symbol"),
            "trade_date",
            "factor",
        )
        .collect()
    )


def save_cache(
    config: Config, symbol: str, factors: pl.DataFrame, kind: str = STORED_ADJUST_TYPE
) -> None:
    if factors.is_empty():
        return
    cache_dir(config).mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(cache_path(config, symbol, kind), factors, compression="zstd")
