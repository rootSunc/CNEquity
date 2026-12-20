"""When a derived table is built again: its rule version, or the inputs it read.

A derivation records, in the snapshot that publishes its rows, the rule
version and a digest of the input revisions it read. The table is due again
when that record is missing, names another version, or names other input
revisions than the lake holds now. An input written in the same commit as
the build is part of that digest: the record is taken as the commit lands.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

import polars as pl

__all__ = [
    "COLUMNS",
    "TABLE",
    "TABLE_SQL",
    "Record",
    "digest",
    "due",
    "record",
    "recorded",
]

TABLE = "_derived_inputs"
COLUMNS = {
    "dataset": "VARCHAR",
    "period": "VARCHAR",
    "version": "INTEGER",
    "inputs": "VARCHAR",
    "run": "VARCHAR",
    "recorded_at": "TIMESTAMPTZ",
}
TABLE_SQL = (
    "dataset VARCHAR, period VARCHAR, version INTEGER, inputs VARCHAR, "
    "run VARCHAR, recorded_at TIMESTAMPTZ"
)
WHOLE = "whole"


@dataclass(frozen=True)
class Record:
    """What one build of a derived period read, and the rule that made it."""

    dataset: str
    period: str
    version: int
    inputs: str


def digest(revisions: Iterable[dict], inputs: Iterable[str]) -> str:
    """A digest of the latest revision of each input, or of its absence."""
    latest = {row["dataset"]: row for row in revisions}
    parts = []
    for name in sorted(set(inputs)):
        row = latest.get(name)
        if row is None:
            token = ""
        else:
            token = row.get("revision_id") or f"snapshot:{row['snapshot']}"
        parts.append(f"{name}={token}")
    return hashlib.sha256("|".join(parts).encode()).hexdigest()


def recorded(lake, dataset: str, period: str = WHOLE) -> Record | None:
    """The latest record of *dataset*'s *period*, if a build left one."""
    with lake.catalog() as catalog:
        if not catalog.has_table(TABLE):
            return None
        rows = catalog.records(TABLE, "dataset, period, version, inputs, recorded_at")
    found = rows.filter((pl.col("dataset") == dataset) & (pl.col("period") == period)).sort(
        "recorded_at"
    )
    if found.is_empty():
        return None
    row = found.row(-1, named=True)
    return Record(dataset, period, int(row["version"]), row["inputs"])


def due(
    lake,
    dataset: str,
    version: int,
    inputs: Iterable[str],
    needs: Iterable[str] = (),
    period: str = WHOLE,
) -> bool:
    """Whether *dataset* should be derived again from what the lake holds now."""
    revisions = lake.revisions()
    held = {row["dataset"] for row in revisions}
    if not set(needs) <= held:
        return False
    found = recorded(lake, dataset, period)
    if found is None:
        return True
    return found.version != version or found.inputs != digest(revisions, inputs)


def record(
    write,
    dataset: str,
    version: int,
    inputs: Iterable[str],
    period: str = WHOLE,
) -> None:
    """Record, in *write*'s commit, the version and input digest of this build."""
    names = tuple(inputs)

    def attach(inner) -> None:
        def row(catalog):
            # Revision records of this commit are already appended.
            return {
                "dataset": dataset,
                "period": period,
                "version": version,
                "inputs": digest(_revisions(catalog), names),
                "run": write.run,
                "recorded_at": datetime.now(UTC),
            }

        inner.create(TABLE, COLUMNS)
        inner.record(TABLE, row)

    write.on_commit(attach)


def _revisions(catalog) -> list[dict]:
    """The latest revision of each dataset visible on *catalog*."""
    from equitylake_core.catalog import REVISIONS_TABLE

    if not catalog.has_table(REVISIONS_TABLE):
        return []
    rows = catalog.records(REVISIONS_TABLE, "dataset, snapshot_id, revision_id")
    if rows.is_empty():
        return []
    # A revision inserted in the open transaction has no snapshot yet; it is
    # the latest of its dataset. Nulls sort first, so they are numbered past
    # every committed snapshot before the latest row is taken.
    newest = rows["snapshot_id"].max()
    pending = 0 if newest is None else int(newest) + 1
    latest = (
        rows.with_columns(pl.col("snapshot_id").fill_null(pending))
        .sort("snapshot_id")
        .group_by("dataset", maintain_order=True)
        .last()
    )
    return [
        {
            "dataset": row["dataset"],
            "snapshot": row["snapshot_id"],
            "revision_id": row["revision_id"],
        }
        for row in latest.iter_rows(named=True)
    ]
