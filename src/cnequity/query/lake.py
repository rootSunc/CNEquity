"""Unified :class:`equitylake_core.lake.Lake` entrypoint for A-share data lakes.

Provides the market-neutral core read API (``load``, ``scan``, ``snapshot``,
``columns=``, ``where=``, ``sort=``, ``versions=``, ``strict_adjust=``) plus
an explicit ``eligibility_mask`` query that separates universe/tradability
eligibility from raw price bars without deleting held-position quotes.

Rows mean what they mean in :func:`cnequity.query.load`: the same source wins
where several answered (``domain.source_rules``), and the same rows are left
out by default (``query.universe.ExchangeReadScope``).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.config import Config
from cnequity.domain.adjustment import ExchangeAdjustment
from cnequity.domain.core_registry import core_registry
from cnequity.domain.security_identifiers import drop_former_code_twins
from cnequity.domain.source_rules import ExchangeSourceRules
from cnequity.domain.trading_status import LEGACY_ST_STATUSES, risk_warning_expr
from cnequity.query.reader import PIT_DATASETS, _requested_symbols, resolve_config
from cnequity.query.universe import (
    EXCLUDED_STATUSES,
    SUPPORTED_UNIVERSES,
    ExchangeReadScope,
    _all_a_symbol_expr,
    _exchange_listing_expr,
)
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core.catalog import CATALOG_FILE, pinned_snapshots
from equitylake_core.lake import Lake as CoreLake
from equitylake_core.lake import Scan

__all__ = ["CNLake", "open_lake"]

_PRICES = ("open", "high", "low", "close")
#: Statuses that say the security was not trading; ST is judged on its own.
_HALTED = EXCLUDED_STATUSES - LEGACY_ST_STATUSES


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
            sources=ExchangeSourceRules(),
            scope=ExchangeReadScope(),
        )

    def load(self, dataset: str, **options: Any) -> pl.DataFrame:
        """The rows of *dataset*: :meth:`scan`, with the same arguments, collected."""
        return self.scan(dataset, **options).collect()

    def scan(
        self,
        dataset: str,
        *,
        symbols: str | Sequence[str] | None = None,
        as_of: date | datetime | str | None = None,
        versions: bool = False,
        include_otc: bool = False,
        where: pl.Expr | None = None,
        **options: Any,
    ) -> Scan:
        """The lazy rows of *dataset*; see :meth:`equitylake_core.lake.Lake.scan`.

        *symbols* takes what :func:`cnequity.query.load` takes: one code or a
        list, ``600519`` read as ``600519.SH``, and ``ValueError`` for one that
        names nothing. It selects codes; a renumbered company's other code is
        not added.

        A point-in-time dataset (financial statements, share structure,
        shareholders, announcements) needs *as_of*, the day its rows must have
        been known by, so that a later restatement cannot slip into a
        historical read. ``versions=True`` without *as_of* returns every
        announced version, each with its ``announce_date``.

        *include_otc* also returns Beijing securities' NEEQ quotes from before
        their exchange start (``daily_bars`` and ``adj_factors``).
        """
        if dataset in PIT_DATASETS and as_of is None and not versions:
            raise ValueError(
                f"{dataset} requires as_of= for point-in-time queries, "
                "or versions=True for every announced version"
            )
        if symbols is not None:
            wanted = _requested_symbols(dataset, symbols)
            if wanted is not None:
                if "symbol" not in self.registry[dataset].columns:
                    raise ValueError(f"{dataset} has no symbol column")
                named = pl.col("symbol").is_in(wanted)
                where = named if where is None else named & where
        return super().scan(
            dataset,
            as_of=as_of,
            versions=versions,
            where=where,
            scoped=not include_otc,
            **options,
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

        A company stored under a former and its current code on one day counts
        once: the former code's row has ``in_universe`` false. A day with no
        ``trading_status`` row is judged by its bar, so a bar without volume is
        not eligible there.
        """
        if universe not in SUPPORTED_UNIVERSES:
            raise ValueError(
                f"unsupported universe: {universe!r} "
                f"(supported: {', '.join(sorted(SUPPORTED_UNIVERSES))})"
            )
        start_d = date.fromisoformat(start) if isinstance(start, str) else start
        end_d = date.fromisoformat(end) if isinstance(end, str) else end

        with pinned_snapshots():
            pinned = self.snapshot() if snapshot is None else int(snapshot)
            bars = self.load(
                "daily_bars",
                start=start_d,
                end=end_d,
                columns=["symbol", "trade_date", *_PRICES, "volume"],
                symbols=symbols,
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
                symbols=symbols,
                snapshot=pinned,
                sort=False,
            )
            status = self.load(
                "trading_status",
                start=start_d,
                end=end_d,
                columns=["symbol", "trade_date", "is_trading", "status", "risk_warning"],
                symbols=symbols,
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
                    # A missing flag or status excludes nothing, as in load(universe=).
                    (
                        pl.col("is_trading").fill_null(True)
                        & ~pl.col("status").is_in(list(_HALTED)).fill_null(False)
                    ).alias("_st_is_trading"),
                    risk_warning_expr(status.columns).fill_null(False).alias("_st_risk_warning"),
                ).unique(subset=["symbol", "trade_date"], keep="last"),
                on=["symbol", "trade_date"],
                how="left",
            )
        else:
            out = out.with_columns(
                pl.lit(None, dtype=pl.Boolean).alias("_st_is_trading"),
                pl.lit(None, dtype=pl.Boolean).alias("_st_risk_warning"),
            )

        usable = pl.all_horizontal(pl.col(name) > 0 for name in _PRICES).fill_null(False)
        is_listed = (
            pl.col("list_date").is_null() | (pl.col("list_date") <= pl.col("trade_date"))
        ) & (pl.col("delist_date").is_null() | (pl.col("delist_date") >= pl.col("trade_date")))
        out = out.with_columns(pl.col("in_universe").fill_null(False), is_listed.alias("is_listed"))
        counted = drop_former_code_twins(out.filter("in_universe", "is_listed"))
        twins = out.filter("in_universe", "is_listed").join(
            counted, on=["symbol", "trade_date"], how="anti"
        )
        out = out.join(
            twins.select("symbol", "trade_date", _twin=pl.lit(True)),
            on=["symbol", "trade_date"],
            how="left",
        ).with_columns(in_universe=pl.col("in_universe") & pl.col("_twin").is_null())
        is_trading = pl.col("_st_is_trading").fill_null(
            usable & (pl.col("volume").fill_null(0) > 0)
        )
        is_risk_warning = pl.col("_st_risk_warning").fill_null(False)
        eligible = (
            pl.col("in_universe") & pl.col("is_listed") & is_trading & ~is_risk_warning & usable
        )
        return out.select(
            "symbol",
            "trade_date",
            "in_universe",
            "is_listed",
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
