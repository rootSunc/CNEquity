"""When each dataset's newest day first reached the lake.

A dataset's ``ready_at`` is when its source has a day's data. The lake cannot
say: a later re-read overwrites the rows. What it can record is the moment a
publication first moved a dataset's newest day forward. That is ``_arrivals``,
written with the publication; with the empty answers already in ``_attempts``
it bounds the time a source becomes ready from both sides.

The first record of a dataset is a ``baseline``: the day may have been in
the lake long before, so its time says nothing.

Only a dataset covered by rows, one cell per session or per day, is tracked.
A dataset refreshed as a whole has no newest day to move.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl

from equitylake_core.spec import DatasetSpec

__all__ = [
    "COLUMNS",
    "TABLE",
    "attach",
    "newest_day",
    "published_days",
    "recorded",
    "tracked",
]

TABLE = "_arrivals"

COLUMNS = {
    "dataset": "VARCHAR",
    "period": "VARCHAR",
    "run": "VARCHAR",
    "first_at": "TIMESTAMPTZ",
    "baseline": "BOOLEAN",
}

#: SQL of :data:`COLUMNS`, for the lake to make the table before a write.
TABLE_SQL = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())


def tracked(spec: DatasetSpec) -> bool:
    """Whether *spec* is owed per session or day, and covered by the rows it holds."""
    coverage = spec.coverage
    if coverage is None or coverage.by != "rows" or coverage.labelled:
        return False
    if coverage.grain not in ("session", "day"):
        return False
    return bool(coverage.column or spec.time)


def newest_day(files: Iterable[Path | str], column: str) -> date | None:
    """The latest *column* value in the staged parquet *files* (from their statistics)."""
    import duckdb

    paths = [Path(path).as_posix().replace("'", "''") for path in files]
    if not paths:
        return None
    scan = ", ".join(f"'{path}'" for path in paths)
    con = duckdb.connect()
    try:
        row = con.execute(
            f'SELECT max(TRY_CAST("{column}" AS DATE)) FROM read_parquet([{scan}], '
            "union_by_name = true, hive_partitioning = false)"
        ).fetchone()
        found = None if row is None else row[0]
    except duckdb.Error:
        return None
    finally:
        con.close()
    if found is None:
        return None
    if isinstance(found, datetime):
        return found.date()
    return found


def published_days(registry, files_of: Mapping[str, Iterable[Path | str]]) -> dict[str, date]:
    """The newest day each tracked dataset holds in the files this write is publishing."""
    newest: dict[str, date] = {}
    for dataset, files in files_of.items():
        spec = registry[dataset]
        if not tracked(spec):
            continue
        column = (spec.coverage.column if spec.coverage is not None else None) or spec.time
        if not column:
            continue
        day = newest_day(files, column)
        if day is not None:
            newest[dataset] = day
    return newest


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
            "run": run_id,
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
