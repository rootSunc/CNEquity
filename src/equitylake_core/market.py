"""What the core asks a market: the questions only a market can answer.

The core cuts time into cells and compares them with what is stored; which
days trade and which entities exist on a day are the market's to say. These
protocols are all the core knows of either.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Protocol

import polars as pl

__all__ = [
    "Adjustment",
    "AdjustmentUnavailable",
    "Arbitration",
    "Calendar",
    "DefaultScope",
    "Read",
    "ReadScope",
    "Scope",
    "ScopedViews",
    "SourceRules",
    "Universe",
]


class Calendar(Protocol):
    def sessions(self, start: date, end: date) -> Sequence[date]:
        """The market's sessions from *start* to *end*, both included, earliest first."""
        ...

    def today(self) -> date:
        """The calendar date where the market trades, whatever the host's time zone."""
        ...


#: How a market reads the lake while answering the core: ``read(dataset, *,
#: start=None, end=None, symbols=None, missing_ok=False)``. It reads the same
#: pinned generations as the query that asked; with ``missing_ok`` a dataset
#: with nothing published reads as an empty frame instead of raising.
Read = Callable[..., pl.DataFrame]


class AdjustmentUnavailable(ValueError):
    """The lake holds factors, but none the market can adjust with."""


class Adjustment(Protocol):
    """How a market turns stored per-share prices into adjusted ones.

    The market answers one question: the cumulative factor that makes each
    bar's price a backward-adjusted (``hfq``) one. Anchoring that series on the
    last bar (``qfq``), joining it on, flagging bars without one and
    multiplying the prices are the core's.
    """

    def inputs(self, mode: str) -> tuple[str, ...]:
        """The datasets an adjusted read in *mode* reads besides the bars."""
        ...

    def factors(
        self, bars: pl.DataFrame, start: date | None, end: date | None, read: Read
    ) -> pl.DataFrame:
        """``symbol``, ``trade_date``, ``factor`` for the bars it knows a factor for.

        At most one row per symbol and session. A bar it leaves out is priced
        unadjusted and flagged inexact.
        """
        ...

    def reinvested(
        self, joined: pl.DataFrame, start: date | None, end: date | None, read: Read
    ) -> pl.DataFrame:
        """For ``total_return``: *joined* (bars with ``factor``) with payouts folded in."""
        ...

    def views(self, dataset: str) -> Sequence[str]:
        """DuckDB statements defining *dataset*'s adjusted views and table macros.

        They read the dataset's view and the views of ``inputs``; empty when
        the market offers none for it.
        """
        ...


@dataclass(frozen=True)
class Arbitration:
    """How a market settles one dataset's stored rows when several answer for the same thing.

    A dataset may keep more than one source's copy of a fact. Which copy a
    reader gets is the market's to say; when it is asked is the core's.

    *settle* gets the stored rows of whole groups, already cut to what was
    known by *as_of* when the read has one (``settle(rows, as_of, versions)``),
    and returns the rows that stand. For a dataset with a ``fact`` the core then
    keeps the latest version of each, unless *versions* asked for all: then
    *settle* leaves every version in and removes only the copies that are none.
    """

    #: Columns whose equal values are settled together. A read's filter on other
    #: columns runs on the settled rows, so that it cannot change who wins.
    group: tuple[str, ...]
    settle: Callable[[pl.LazyFrame, date | datetime | None, bool], pl.LazyFrame]
    #: Stored columns (name to SQL type) *settle* reads and the dataset does not
    #: declare. It gets those the table has; no read returns them.
    columns: Mapping[str, str] = field(default_factory=dict)


class SourceRules(Protocol):
    """Which datasets a market settles between sources, and how."""

    def arbitration(self, dataset: str) -> Arbitration | None:
        """The rule for *dataset*, or ``None`` when its stored rows stand as they are."""
        ...


@dataclass(frozen=True)
class ScopedViews:
    """How a market's default scope shows in the SQL views of one dataset.

    The dataset's own rows are defined as ``stored_as``; the market's
    statements (``sql``, given a defined view's column names) then define the
    public view under the dataset's name, reading ``inputs`` as well.
    """

    stored_as: str
    inputs: tuple[str, ...]
    sql: Callable[[Callable[[str], set[str]]], Sequence[str]]


@dataclass(frozen=True)
class Scope:
    """A resolved universe for one read; which rows it keeps is the market's.

    ``name`` identifies it to research policies and read receipts. ``detail``
    is the market's own and is passed back to it untouched.
    """

    name: str
    strict: bool
    detail: object = None


class DefaultScope(Protocol):
    """Which stored rows a market's readers do not get unless they ask."""

    def default(self, dataset: str) -> Callable[[pl.LazyFrame, Read], pl.LazyFrame] | None:
        """The default scope of *dataset* for a :class:`~equitylake_core.lake.Lake` read.

        A function of the stored rows and the read's own :data:`Read`, returning
        the rows kept; ``None`` when the dataset has no default scope. It
        judges each row by itself, so a read may filter before it.
        """
        ...


class ReadScope(DefaultScope, Protocol):
    """Which rows one read keeps: the market's universes and quote venues.

    The planner's ``Universe`` says which securities are owed data; this says
    which stored rows a reader returns. ``lake`` is the reader's own handle on
    the lake for this read, passed through untouched.
    """

    def resolve(self, universe: str | None, profile: object | None, strict: bool) -> Scope | None:
        """The scope a read asked for, or ``None`` for none; raise on a bad request."""
        ...

    def inputs(
        self, dataset: str, scope: Scope | None, include_otc: bool, lake: object
    ) -> tuple[str, ...]:
        """The datasets the read must pin besides *dataset* to apply its scope."""
        ...

    def apply(
        self,
        rows: pl.DataFrame,
        dataset: str,
        scope: Scope | None,
        include_otc: bool,
        lake: object,
    ) -> pl.DataFrame:
        """*rows* as the scope keeps them (before schema validation)."""
        ...

    def verify(self, rows: pl.DataFrame, dataset: str, scope: Scope, lake: object) -> None:
        """Raise when a strict scope cannot prove what it promises for *rows*."""
        ...

    def views(self, dataset: str) -> ScopedViews | None:
        """The SQL form of the default scope for *dataset*, or ``None`` when it has none."""
        ...


class Universe(Protocol):
    def members(self, dataset: str, start: date, end: date) -> pl.DataFrame:
        """The entities *dataset* is owed for somewhere in *start*..*end*.

        A frame with ``entity`` and the days it is owed from and to, ``first``
        and ``last``; a null ``first`` or ``last`` leaves that side open.
        An entity may have several such rows.

        A universe may also have ``excused(dataset, start, end)``: the cells
        (``period``, ``entity``) inside a membership that are not owed, such
        as a day a security was suspended.
        """
        ...
