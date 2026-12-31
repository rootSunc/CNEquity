"""Which source's row stands, as the core asks it: the ``equitylake_core.market.SourceRules``.

The rules themselves are in ``domain.canonical`` and ``domain.pit``, where
``load()`` and the storage merge use them too; this only says which datasets
need one when a :class:`~equitylake_core.lake.Lake` reads their stored rows.
Most need none: the merge already left one row per key.
"""

from __future__ import annotations

from datetime import date, datetime
from functools import partial

import polars as pl

from cnequity.domain.canonical import (
    authoritative_rows_only,
    merge_group,
    pit_canonical_rows,
)
from cnequity.domain.core_registry import core_spec, polars_dtype_to_sql
from cnequity.domain.datasets import DATASETS
from cnequity.domain.pit import PIT_STORAGE_DTYPES, known_moments, retain_pit_vintages
from equitylake_core.market import Arbitration


def _settle_pit(
    dataset: str, rows: pl.LazyFrame, as_of: date | datetime | None, versions: bool
) -> pl.LazyFrame:
    """One source's copy of each announced version, as ``load()`` picks it."""
    frame = retain_pit_vintages(rows.collect(engine="streaming"), dataset)
    if as_of is not None and not frame.is_empty():
        frame = frame.filter(known_moments(frame.schema, as_of))
    return pit_canonical_rows(frame, dataset, history=versions).lazy()


def _settle_authoritative(
    dataset: str, rows: pl.LazyFrame, as_of: date | datetime | None, versions: bool
) -> pl.LazyFrame:
    return authoritative_rows_only(rows, dataset)


class ExchangeSourceRules:
    """This market's ``equitylake_core.market.SourceRules``."""

    def arbitration(self, dataset: str) -> Arbitration | None:
        spec = DATASETS[dataset]
        if spec.pit:
            return Arbitration(
                core_spec(dataset).fact,
                partial(_settle_pit, dataset),
                {name: polars_dtype_to_sql(kind) for name, kind in PIT_STORAGE_DTYPES.items()},
            )
        if spec.canonical.authoritative_sources:
            return Arbitration(tuple(merge_group(dataset)), partial(_settle_authoritative, dataset))
        return None
