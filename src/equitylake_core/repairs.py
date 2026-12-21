"""Rows a repair takes out, kept as they were.

A repair that replaces a table or a partition writes every stored row the
replacement drops or changes to ``repairs/removed/<dataset>/<run>.parquet``,
beside ``raw/``. Retention may expire the snapshots that held those rows;
the archive does not, so the repair can still be undone.

The revision that publishes the replacement records the row count and the
path.
"""

from __future__ import annotations

import re
from pathlib import Path

import polars as pl

from equitylake_core.files import replace_with_retry

__all__ = [
    "REMOVED",
    "keep_removed",
    "removed_path",
]

#: Under the lake: the rows a repair took out, as they were, by dataset.
REMOVED = Path("repairs") / "removed"
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]+")


def removed_path(root: str | Path, dataset: str, run: str) -> Path:
    """Where run *run* keeps the rows it took out of *dataset*."""
    return Path(root) / REMOVED / _safe(dataset) / f"{_safe(run)}.parquet"


def keep_removed(
    root: str | Path, dataset: str, run: str, before, after
) -> tuple[Path | None, int]:
    """Write the rows of *before* that *after* no longer holds unchanged; ``(path, rows)``."""
    columns = list(before.columns)
    row = pl.struct(columns).hash().alias("_row")
    gone = before.with_columns(row).join(
        after.select(columns).with_columns(row).select("_row"), on="_row", how="anti"
    )
    if gone.is_empty():
        return None, 0
    path = removed_path(root, dataset, run)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    gone.drop("_row").write_parquet(temp)
    replace_with_retry(temp, path)
    return path, gone.height


def _safe(name: str) -> str:
    cleaned = _UNSAFE.sub("_", name).strip("._")
    if not cleaned:
        raise ValueError(f"{name!r} cannot name a repair archive")
    return cleaned
