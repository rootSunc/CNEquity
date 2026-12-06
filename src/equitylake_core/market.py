"""What the core asks a market: the questions only a market can answer.

The core cuts time into cells and compares them with what is stored; which
days trade and which entities exist on a day are the market's to say. These
protocols are all the core knows of either.
"""

from __future__ import annotations

from collections.abc import Sequence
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
