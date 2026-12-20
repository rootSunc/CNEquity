"""Published rows against the answers they were published from.

A parser or a write that drops, changes or invents rows shows up here. The
raw archive holds what the source said, so the rows published from it can be
compared with what the same parser makes of those answers now.

The rule:

* every published row is in some kept answer (a row no answer holds, or one
  that differs from every answer, fails);
* every row of a kept answer the lake would accept is published (one that is
  not is a warning: it may have been taken out on purpose).

Daily data is compared row by row. Cumulative data uses the same two sides:
a published row must appear in some capture, and the newest capture's rows
must be published.

:func:`replayed` is the offline half of a fetch: ``gather`` with a
:class:`~equitylake_core.source.ReplayFetcher` of the kept answers.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import polars as pl

from equitylake_core.source import Gathered, ReplayFetcher, Source, gather

__all__ = [
    "SAMPLE",
    "Compared",
    "compare",
    "replayed",
]


#: Published rows a result names.
SAMPLE = 5


@dataclass(frozen=True)
class Compared:
    """How the published rows of one window stand against the kept answers."""

    stored: int
    #: Published rows whose key a kept answer holds, with other values.
    differs: int
    #: Published rows whose key no kept answer holds.
    unsaid: int
    #: Keys a kept answer holds that are not published.
    unpublished: int
    differ_sample: str
    unsaid_sample: str

    @property
    def state(self) -> str:
        """``fail``, ``warn`` or ``ok``."""
        if self.differs or self.unsaid:
            return "fail"
        if self.unpublished:
            return "warn"
        return "ok"


def replayed(
    source: Source, answers: Mapping[str, Sequence[bytes]], gaps: pl.DataFrame
) -> Gathered:
    """What *source* makes of the kept *answers*, planned for *gaps*."""
    return gather(ReplayFetcher(answers), source, gaps)


def compare(stored: pl.DataFrame, said: pl.DataFrame, key: Sequence[str]) -> Compared:
    """Published *stored* rows against what the kept answers *said*, judged on *key*."""
    names = list(key)
    columns = list(stored.columns)
    unheld = stored.join(said, on=columns, how="anti", nulls_equal=True)
    unsaid = unheld.join(said.select(names).unique(), on=names, how="anti")
    unpublished = said.join(stored.select(names), on=names, how="anti").select(names).unique()
    return Compared(
        stored=stored.height,
        differs=unheld.height - unsaid.height,
        unsaid=unsaid.height,
        unpublished=unpublished.height,
        differ_sample=_sample(unheld, names),
        unsaid_sample=_sample(unsaid, names),
    )


def _sample(frame: pl.DataFrame, key: Sequence[str]) -> str:
    rows = frame.select(list(key)).sort(list(key)).head(SAMPLE).iter_rows()
    return ", ".join(" ".join(str(value) for value in row) for row in rows)
