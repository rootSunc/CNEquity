"""When each dataset's newest day first reached the lake.

A dataset's ``ready_at`` is when its source has a day's data. The lake cannot
say: a row's ``fetched_at`` is when *we* asked, and a later re-read
overwrites it. What it can record is the moment a publication first moved a
dataset's newest day forward. That is ``_arrivals``, written with the
publication; with the early empty answers already in ``_attempts`` it bounds
the time a source becomes ready from both sides.

The first record of a dataset is a ``baseline``: the day may have been in
the lake long before, so its time says nothing.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl

TABLE = "_arrivals"

COLUMNS = {
    "dataset": "VARCHAR",
    "period": "VARCHAR",
    "run": "VARCHAR",
    "first_at": "TIMESTAMPTZ",
    "baseline": "BOOLEAN",
}


def tracked(config, dataset: str, day: date) -> bool:
    """Whether *dataset* is owed per day (or session) and partitioned by that day."""
    from cnequity.domain.datasets import DATASETS
    from cnequity.quality.planned_coverage import coverage_of

    spec = DATASETS.get(dataset)
    if spec is None or spec.partition_col is None:
        return False
    coverage = coverage_of(spec, day, config)
    return coverage.by == "rows" and coverage.grain in ("session", "day")


def newest_day(files: Iterable[Path | str], column: str) -> date | None:
    """The latest *column* value in the staged parquet *files* (from their statistics)."""
    import duckdb

    paths = [Path(path).as_posix().replace("'", "''") for path in files]
    if not paths:
        return None
    scan = ", ".join(f"'{path}'" for path in paths)
    con = duckdb.connect()
    try:
        found = con.execute(
            f'SELECT max(TRY_CAST("{column}" AS DATE)) FROM read_parquet([{scan}], '
            "union_by_name = true, hive_partitioning = false)"
        ).fetchone()[0]
    except duckdb.Error:
        return None
    finally:
        con.close()
    return found


def attach(write, run_id: str, newest: Mapping[str, date], at: datetime | None = None) -> int:
    """Record the days in *newest* that move their dataset's newest day forward."""
    if not newest:
        return 0
    catalog = write.catalog
    latest: dict[str, str] = {}
    if catalog.has_table(TABLE):
        rows = catalog.records(TABLE, "dataset, period")
        if not rows.is_empty():
            latest = dict(rows.group_by("dataset").agg(pl.col("period").max()).iter_rows())
    when = at or datetime.now(UTC)
    rows = [
        {
            "dataset": dataset,
            "period": day.isoformat(),
            "run": f"run:{run_id}",
            "first_at": when,
            "baseline": dataset not in latest,
        }
        for dataset, day in sorted(newest.items())
        if dataset not in latest or day.isoformat() > latest[dataset]
    ]
    if not rows:
        return 0
    frame = pl.DataFrame(rows).cast({"first_at": pl.Datetime("us", "UTC")})
    write.create(TABLE, COLUMNS)
    write.record_frame(TABLE, frame)
    return frame.height


def recorded(catalog) -> pl.DataFrame:
    """Every arrival on record, baselines included."""
    schema = {
        "dataset": pl.String,
        "period": pl.String,
        "run": pl.String,
        "first_at": pl.Datetime("us", "UTC"),
        "baseline": pl.Boolean,
    }
    if not catalog.has_table(TABLE):
        return pl.DataFrame(schema=schema)
    return catalog.records(TABLE, ", ".join(COLUMNS)).cast(schema)
