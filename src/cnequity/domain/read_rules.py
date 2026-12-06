"""Shapes of what a dataset adds to a plain read, and views built on several.

The instances are the market's and hang on each ``DatasetSpec`` (or on
``domain.datasets.EXTRA_VIEWS``); ``query.reader`` and ``query.views`` apply
them without naming a dataset.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class ReadAlso:
    """Another dataset whose rows a read of this one includes.

    ``load`` reads both over the same window, reshapes the other's rows with
    ``rows`` and keeps one row per primary key. The DuckDB view does the same
    with ``view_sql``, a full ``SELECT`` over the two views; this dataset's own
    rows are then under ``<name>_legacy``.
    """

    dataset: str
    rows: Callable[[pl.DataFrame], pl.DataFrame]
    view_sql: str


@dataclass(frozen=True)
class ExtraView:
    """A DuckDB view that is not one dataset's: a join or a selection of several.

    ``sql`` receives a function giving a defined view's column names (an older
    lake may lack a later column) and returns the view's ``SELECT``.
    """

    name: str
    inputs: tuple[str, ...]
    sql: Callable[[Callable[[str], set[str]]], str]
