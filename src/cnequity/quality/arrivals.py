"""When each dataset's newest day first reached the lake.

A dataset's ``ready_at`` is when its source has a day's data. The lake cannot
say: a row's ``fetched_at`` is when *we* asked, and a later re-read
overwrites it. What it can record is the moment a publication first moved a
dataset's newest day forward. That is ``_arrivals``, written with the
publication; with the early empty answers already in ``_attempts`` it bounds
the time a source becomes ready from both sides.

The first record of a dataset is a ``baseline``: the day may have been in
the lake long before, so its time says nothing.

The record itself is the core's. This market still decides which datasets
are tracked, because a CNEquity spec may leave coverage to
:func:`~cnequity.quality.planned_coverage.coverage_of`.
"""

from __future__ import annotations

from datetime import date

from equitylake_core.arrivals import COLUMNS, TABLE, newest_day, recorded
from equitylake_core.arrivals import attach as record

__all__ = ["COLUMNS", "TABLE", "attach", "newest_day", "recorded", "tracked"]


def tracked(config, dataset: str, day: date) -> bool:
    """Whether *dataset* is owed per day (or session) and partitioned by that day."""
    from cnequity.domain.datasets import DATASETS
    from cnequity.quality.planned_coverage import coverage_of

    spec = DATASETS.get(dataset)
    if spec is None or spec.partition_col is None:
        return False
    coverage = coverage_of(spec, day, config)
    return coverage.by == "rows" and coverage.grain in ("session", "day")


def attach(write, run_id: str, newest, at=None) -> int:
    """Record the days in *newest* that move their dataset's newest day forward."""
    return record(write, f"run:{run_id}", newest, at)
