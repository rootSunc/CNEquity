"""What the core asks a market: the questions only a market can answer.

The core cuts time into cells and compares them with what is stored; which
days trade and which entities exist on a day are the market's to say. These
protocols are all the core knows of either.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from typing import Protocol

import polars as pl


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
