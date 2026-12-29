"""Unified :class:`equitylake_core.lake.Lake` entrypoint for A-share data lakes.

Provides the market-neutral core read API (``load``, ``scan``, ``snapshot``,
``columns=``, ``where=``, ``sort=``, ``versions=``, ``strict_adjust=``) plus
an explicit ``eligibility_mask`` query that separates universe/tradability
eligibility from raw price bars without deleting held-position quotes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.config import Config
from cnequity.domain.adjustment import ExchangeAdjustment
from cnequity.domain.core_registry import core_registry
from cnequity.query.reader import resolve_config
from cnequity.query.universe import SUPPORTED_UNIVERSES, _all_a_symbol_expr, _exchange_listing_expr
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core.catalog import CATALOG_FILE, pinned_snapshots
from equitylake_core.lake import Lake as CoreLake

__all__ = ["CNLake", "open_lake"]


class CNLake(CoreLake):
    """A-share lake backed directly by :class:`equitylake_core.lake.Lake`."""

    def __init__(
        self,
        root: str | Path,
        *,
        catalog_options: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(
            root,
            core_registry(),
            adjustment=ExchangeAdjustment(),
            catalog_options=catalog_options,
        )

    def eligibility_mask(
        self,
        start: date | str,
        end: date | str,
        *,
        universe: str = "all_a_sh_sz",
        snapshot: int | None = None,
        symbols: Sequence[str] | None = None,
    ) -> pl.DataFrame:
        """Per-(symbol, trade_date) universe and tradability flags without deleting bars.

        Returns columns: ``symbol``, ``trade_date``, ``in_universe``,
        ``is_listed``, ``is_trading``, ``is_risk_warning``, ``eligible``.
        """
        if universe not in SUPPORTED_UNIVERSES:
            raise ValueError(
                f"unsupported universe: {universe!r} "
                f"(supported: {', '.join(sorted(SUPPORTED_UNIVERSES))})"
            )
        start_d = date.fromisoformat(start) if isinstance(start, str) else start
        end_d = date.fromisoformat(end) if isinstance(end, str) else end
        sym_filter = pl.col("symbol").is_in(list(symbols)) if symbols is not None else None

        with pinned_snapshots():
            pinned = self.snapshot() if snapshot is None else int(snapshot)
            bars = self.load(
                "daily_bars",
                start=start_d,
                end=end_d,
                columns=["symbol", "trade_date", "close", "volume"],
                where=sym_filter,
                snapshot=pinned,
                sort=False,
            )
            if bars.is_empty():
                return pl.DataFrame(
                    schema={
                        "symbol": pl.String,
                        "trade_date": pl.Date,
                        "in_universe": pl.Boolean,
                        "is_listed": pl.Boolean,
                        "is_trading": pl.Boolean,
                        "is_risk_warning": pl.Boolean,
                        "eligible": pl.Boolean,
                    }
                )
            inst = self.load(
                "instruments",
                where=sym_filter,
                snapshot=pinned,
                sort=False,
            )
            status = self.load(
                "trading_status",
                start=start_d,
                end=end_d,
                columns=["symbol", "trade_date", "is_trading", "risk_warning"],
                where=sym_filter,
                snapshot=pinned,
                sort=False,
            )

        if inst.is_empty():
            inst_flags = pl.DataFrame(
                schema={
                    "symbol": pl.String,
                    "in_universe": pl.Boolean,
                    "list_date": pl.Date,
                    "delist_date": pl.Date,
                }
            )
        else:
            inst_flags = inst.select(
                "symbol",
                _all_a_symbol_expr(universe=universe).fill_null(False).alias("in_universe"),
                _exchange_listing_expr().alias("list_date"),
                pl.col("delist_date").cast(pl.Date),
            ).unique(subset=["symbol"], keep="last")

        out = bars.join(inst_flags, on="symbol", how="left")
        if not status.is_empty():
            out = out.join(
                status.select(
                    "symbol",
                    "trade_date",
                    pl.col("is_trading").alias("_st_is_trading"),
                    pl.col("risk_warning").alias("_st_risk_warning"),
                ).unique(subset=["symbol", "trade_date"], keep="last"),
                on=["symbol", "trade_date"],
                how="left",
            )
        else:
            out = out.with_columns(
                pl.lit(None, dtype=pl.Boolean).alias("_st_is_trading"),
                pl.lit(None, dtype=pl.Boolean).alias("_st_risk_warning"),
            )

        in_universe = pl.col("in_universe").fill_null(False)
        is_listed = (
            pl.col("list_date").is_null() | (pl.col("list_date") <= pl.col("trade_date"))
        ) & (pl.col("delist_date").is_null() | (pl.col("delist_date") >= pl.col("trade_date")))
        is_trading = pl.col("_st_is_trading").fill_null(
            (pl.col("close") > 0) & (pl.col("volume").fill_null(0) > 0)
        )
        is_risk_warning = pl.col("_st_risk_warning").fill_null(False)
        eligible = in_universe & is_listed & is_trading & ~is_risk_warning & (pl.col("close") > 0)
        return out.select(
            "symbol",
            "trade_date",
            in_universe.alias("in_universe"),
            is_listed.alias("is_listed"),
            is_trading.alias("is_trading"),
            is_risk_warning.alias("is_risk_warning"),
            eligible.alias("eligible"),
        ).sort(["trade_date", "symbol"])


def open_lake(
    root: str | Path | Config | None = None,
    *,
    config: Config | str | Path | None = None,
    data_root: str | Path | None = None,
    catalog_options: Mapping[str, Any] | None = None,
) -> CNLake:
    """Open an A-share lake via the unified :class:`CNLake` interface.

    Accepts a catalog directory (containing ``catalog.sqlite``), a ``data_root``
    directory (containing ``lake/catalog.sqlite``), or a :class:`Config`.
    """
    if isinstance(root, (str, Path)):
        candidate = Path(root).expanduser().resolve()
        if (candidate / CATALOG_FILE).is_file():
            return CNLake(candidate, catalog_options=catalog_options)
        cfg = resolve_config(config=config, data_root=candidate)
        return CNLake(lake_root(cfg), catalog_options=catalog_options)
    if isinstance(root, Config):
        return CNLake(lake_root(root), catalog_options=catalog_options)
    cfg = resolve_config(config=config, data_root=data_root)
    return CNLake(lake_root(cfg), catalog_options=catalog_options)
