"""The market interfaces ``query.reader`` and ``query.views`` ask.

The market registers its implementations when its query package is imported
(``cnequity.query``); the core names no market.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from typing import NamedTuple

import polars as pl

from cnequity.config import Config
from cnequity.storage.read_context import ReadContext
from equitylake_core.market import Adjustment, ReadScope

_adjustment: Adjustment | None = None
_read_scope: ReadScope | None = None

#: Rows of a dataset that are finished but not yet published, for an explicit
#: symbol list: ``rows(config, symbols, start, end)``.
UnpublishedRows = Callable[[Config, list[str], date | None, date | None], pl.DataFrame]
_unpublished: dict[str, UnpublishedRows] = {}


class LakeRead(NamedTuple):
    """The reader's handle on the lake for one read (``ReadScope``'s ``lake``)."""

    config: Config
    read_context: ReadContext | None


def register_adjustment(adjustment: Adjustment) -> None:
    """Set how ``adjust=`` prices and the adjusted views are made."""
    global _adjustment
    _adjustment = adjustment


def market_adjustment() -> Adjustment:
    if _adjustment is None:
        raise LookupError("no market adjustment registered; import the market's query package")
    return _adjustment


def register_read_scope(read_scope: ReadScope) -> None:
    """Set which rows ``universe=``, ``profile=`` and ``include_otc=`` keep."""
    global _read_scope
    _read_scope = read_scope


def market_read_scope() -> ReadScope:
    if _read_scope is None:
        raise LookupError("no market read scope registered; import the market's query package")
    return _read_scope


def register_unpublished_rows(dataset: str, rows: UnpublishedRows) -> None:
    """Let ``load(dataset, symbols=...)`` read finished, unpublished rows.

    Only for an explicit symbol list and no pinned revision, so a partial
    sweep cannot look like a complete market.
    """
    _unpublished[dataset] = rows


def unpublished_rows(dataset: str) -> UnpublishedRows | None:
    return _unpublished.get(dataset)
