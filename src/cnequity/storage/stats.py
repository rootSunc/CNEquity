"""Lake self-measurement — what each partition actually holds.

``list_datasets()`` answers coverage from directory names alone, which is what
makes it cheap. It cannot answer how many rows a partition holds, how big it
is, or which source wrote it, because none of that is in a directory name. Those
are the questions a lake dashboard asks on every page, and answering them by
scanning curated on each request does not survive contact with a ten-year lake.

So they are answered once, into two small parquet tables under ``meta/stats``:

``partition_stats``
    One row per (dataset, partition): rows, files, bytes, and the period the
    directory covers. The coverage-and-size view.

``provenance_stats``
    One row per (dataset, partition, source, data_version): rows and the
    ``fetched_at`` span. The "which source wrote this, and when" view — a
    ``source`` mix that shifts on a date is visible here and nowhere else.

Two tables rather than one because ``bytes`` and ``file_count`` are properties
of a directory while ``row_count`` splits by source: carrying the file-level
numbers on the finer grain would make them look summable when summing them
double-counts.

**Registry fields are deliberately absent.** No ``tier``, ``layer`` or
``history_mode`` columns — those live in ``domain.datasets`` and are one import
away, and a copy inside a data file is a copy that goes stale. These tables hold
measurements only.

Parquet rather than a DuckDB file, deliberately: the writer replaces it
atomically and readers are never blocked, whereas a DuckDB file takes an
exclusive write lock that would put ``cne serve`` and the nightly run in each
other's way.

Rebuilds are whole-dataset. Row totals come from Parquet footers, while
provenance columns are scanned in bounded batches and aggregated immediately.
That keeps the simple full-rebuild contract without making memory consumption
grow with the size of the lake.

A refresh rebuilds only the datasets that runs finished since the last build
actually wrote to. The news wire alone lands every quarter hour; keying
staleness on "any newer run" kept the tables stale nearly all the time and
rescanned the whole lake for a few thousand headline rows.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import NamedTuple

import duckdb
import polars as pl
import pyarrow.parquet as pq

from cnequity.config import Config
from cnequity.config.resources import resources_for
from cnequity.domain.datasets import DATASETS, DatasetSpec, granularity_for_dataset
from cnequity.orchestrator.run_table import RUNS
from cnequity.query.parquet_scan import dataset_files
from cnequity.sqlite_readonly import connect_readonly
from equitylake_core.files import write_json_atomic, write_parquet_atomic
from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock
from equitylake_core.partitions import (
    Granularity,
    granularity_of,
    parse_partition,
    partition_value,
    partition_value_expr,
)

PARTITION_STATS_FILE = "partition_stats.parquet"
PROVENANCE_STATS_FILE = "provenance_stats.parquet"
STATS_SUMMARY_FILE = "stats-latest.json"
_REBUILD_LOCK = ".rebuild.lock"

# Keep each provenance query small enough that rebuilding stats has a stable
# memory profile. A single file may exceed the target; DuckDB's configured
# memory limit and temp directory cover that case by spilling to disk.
PROVENANCE_SCAN_BATCH_ROWS = 5_000_000
PROVENANCE_SCAN_BATCH_FILES = 128

# Column DuckDB fills with the source file of each row. Underscored so it cannot
# collide with a dataset column.
_PATH_COL = "__source_file"

PARTITION_STATS_SCHEMA: dict[str, pl.DataType] = {
    "dataset": pl.Utf8,
    # None for rows sitting directly under the dataset root: the whole table for
    # a merge-style dataset (instruments), stray files for a partitioned one.
    "partition": pl.Utf8,
    "granularity": pl.Utf8,
    "period_start": pl.Date,
    "period_end": pl.Date,
    "row_count": pl.Int64,
    "file_count": pl.Int64,
    "bytes": pl.Int64,
}

PROVENANCE_STATS_SCHEMA: dict[str, pl.DataType] = {
    "dataset": pl.Utf8,
    "partition": pl.Utf8,
    "source": pl.Utf8,
    "data_version": pl.Utf8,
    "row_count": pl.Int64,
    "fetched_at_min": pl.Datetime("us", "UTC"),
    "fetched_at_max": pl.Datetime("us", "UTC"),
}

_PROVENANCE_KEYS = ("source", "data_version")


@dataclass
class StatsResult:
    """What one rebuild covered."""

    datasets: list[str] = field(default_factory=list)
    empty: list[str] = field(default_factory=list)
    partitions: int = 0
    rows: int = 0
    files: int = 0
    bytes: int = 0
    elapsed_seconds: float = 0.0

    def as_dict(self) -> dict:
        return {
            "datasets": len(self.datasets),
            "empty_datasets": sorted(self.empty),
            "partitions": self.partitions,
            "rows": self.rows,
            "files": self.files,
            "bytes": self.bytes,
            "elapsed_seconds": round(self.elapsed_seconds, 2),
        }


def stats_root(config: Config) -> Path:
    return config.meta_root / "stats"


def partition_stats_path(config: Config) -> Path:
    return stats_root(config) / PARTITION_STATS_FILE


def provenance_stats_path(config: Config) -> Path:
    return stats_root(config) / PROVENANCE_STATS_FILE


def summary_path(config: Config) -> Path:
    return stats_root(config) / STATS_SUMMARY_FILE


def _partition_of(file_path: str, partition_col: str | None) -> str | None:
    """Partition value owning *file_path*, read back from its directory name.

    Derived from the path DuckDB hands back rather than from a lookup keyed on
    the path we passed in, because the two need not be spelled identically once
    the scanner has resolved them.
    """
    if partition_col is None:
        return None
    prefix = f"{partition_col}="
    path = Path(file_path)
    for parent in path.parents:
        name = parent.name
        if name.startswith(prefix):
            return name[len(prefix) :]
    # A file the lake catalog holds sits in a folder named by the bare value.
    folder = path.parent.name
    return folder if parse_partition(folder) is not None else None


def _file_groups(config: Config, spec: DatasetSpec) -> dict[str | None, list[Path]]:
    """*spec*'s published files, grouped by the partition value owning them."""
    groups: dict[str | None, list[Path]] = {}
    for path in dataset_files(config, spec.name):
        groups.setdefault(_partition_of(str(path), spec.partition_col), []).append(path)
    return groups


def _merged_files(files: list[Path]) -> list[Path]:
    """Compacted files that sit in ``merged/`` rather than a partition folder."""
    from cnequity.storage.compaction import MERGED_FOLDER, MERGED_PREFIX

    return [
        path
        for path in files
        if path.parent.name == MERGED_FOLDER and path.name.startswith(MERGED_PREFIX)
    ]


def _coerce_partition_label(value: object, granularity: Granularity) -> str | None:
    """A partition column value as the directory label coverage uses."""
    if value is None:
        return None
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        return partition_value(value, granularity)
    text = str(value)
    if parse_partition(text) is not None:
        return text
    try:
        return partition_value(date.fromisoformat(text[:10]), granularity)
    except ValueError:
        return None


def merged_partition_values(config: Config, spec: DatasetSpec) -> frozenset[str]:
    """Partitions whose published rows now live only in compacted merged files.

    Compaction moves settled partitions out of their folders into ``merged/``.
    Directory names and partition stats then stop listing those periods, even
    though the rows are still published. Coverage has to read the files.
    """
    if not spec.partition_col:
        return frozenset()
    files = _merged_files(dataset_files(config, spec.name))
    if not files:
        return frozenset()
    return frozenset(_merged_partition_counts(files, spec))


def _merged_partition_counts(files: list[Path], spec: DatasetSpec) -> dict[str, int]:
    """Row counts per partition inside compacted merged files."""
    column = spec.partition_col
    if not column or not files:
        return {}
    lazy = pl.scan_parquet([str(path) for path in files])
    dtype = lazy.collect_schema().get(column)
    if dtype is None:
        return {}
    granularity = granularity_for_dataset(spec.name)
    if dtype in (pl.Date, pl.Datetime) or str(dtype).startswith(("Date", "Datetime")):
        labeled = lazy.select(
            partition_value_expr(pl.col(column).cast(pl.Date), granularity).alias("partition")
        )
    else:
        labeled = lazy.select(pl.col(column).cast(pl.Utf8).alias("partition"))
    counts = labeled.group_by("partition").agg(pl.len().alias("row_count")).collect()
    found: dict[str, int] = {}
    for row in counts.iter_rows(named=True):
        label = _coerce_partition_label(row["partition"], granularity)
        if label is None:
            continue
        found[label] = found.get(label, 0) + int(row["row_count"])
    return found


def _empty(schema: dict[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


class _ParquetInfo(NamedTuple):
    path: Path
    rows: int
    columns: frozenset[str]


def _inspect_parquet(path: Path) -> _ParquetInfo:
    """Read the facts stats needs from a Parquet footer, without data pages."""
    parquet = pq.ParquetFile(path)
    return _ParquetInfo(
        path=path,
        rows=int(parquet.metadata.num_rows),
        columns=frozenset(parquet.schema_arrow.names),
    )


def _provenance_batches(files: list[_ParquetInfo]) -> list[list[_ParquetInfo]]:
    """Pack whole files into bounded scans while preserving deterministic order."""
    batches: list[list[_ParquetInfo]] = []
    current: list[_ParquetInfo] = []
    current_rows = 0
    for file in files:
        batch_is_full = (
            current_rows + file.rows > PROVENANCE_SCAN_BATCH_ROWS
            or len(current) >= PROVENANCE_SCAN_BATCH_FILES
        )
        if current and batch_is_full:
            batches.append(current)
            current = []
            current_rows = 0
        current.append(file)
        current_rows += file.rows
    if current:
        batches.append(current)
    return batches


def _sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _scan_provenance_batch(
    con: duckdb.DuckDBPyConnection,
    files: list[_ParquetInfo],
    keys: list[str],
) -> pl.DataFrame:
    """Aggregate one bounded batch, tolerating columns absent from that batch."""
    batch_columns = set().union(*(file.columns for file in files))
    present_keys = [key for key in keys if key in batch_columns]
    selected = [f"filename AS {_PATH_COL}", *(_sql_ident(key) for key in present_keys)]
    selected.append("count(*) AS row_count")
    if "fetched_at" in batch_columns:
        selected.extend(
            [
                "min(fetched_at) AS fetched_at_min",
                "max(fetched_at) AS fetched_at_max",
            ]
        )
    grouped = ["filename", *(_sql_ident(key) for key in present_keys)]
    query = (
        f"SELECT {', '.join(selected)} "
        "FROM read_parquet(?, filename=true, union_by_name=true) "
        f"GROUP BY {', '.join(grouped)}"
    )
    frame = pl.from_arrow(
        con.sql(query, params=[[str(file.path) for file in files]]).to_arrow_table()
    )
    for key in keys:
        if key not in frame.columns:
            frame = frame.with_columns(pl.lit(None, dtype=pl.Utf8).alias(key))
    if "fetched_at_min" not in frame.columns:
        frame = frame.with_columns(
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("fetched_at_min"),
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("fetched_at_max"),
        )
    return frame


def _provenance_for_dataset(
    config: Config, files: list[_ParquetInfo], spec: DatasetSpec
) -> pl.DataFrame:
    """Per-(partition, source, data_version) rows with bounded scan memory.

    Parquet footers determine the available columns up front. Data pages are
    read in row-bounded batches, reduced to a few provenance rows immediately,
    and only those small aggregates are combined in Polars.
    """
    names = set().union(*(file.columns for file in files))
    keys = [col for col in _PROVENANCE_KEYS if col in names]
    if not keys:
        return _empty(PROVENANCE_STATS_SCHEMA)

    scratch = stats_root(config) / "tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        resources_for(config, "read").apply(con, scratch=scratch)
        frames = [_scan_provenance_batch(con, batch, keys) for batch in _provenance_batches(files)]
    finally:
        con.close()

    per_file = pl.concat(frames, how="diagonal_relaxed")
    per_file = per_file.with_columns(
        pl.col(_PATH_COL)
        .map_elements(
            lambda p: _partition_of(p, spec.partition_col),
            return_dtype=pl.Utf8,
        )
        .alias("partition")
    )

    rollup = [pl.col("row_count").sum().alias("row_count")]
    rollup += [
        pl.col("fetched_at_min").min().alias("fetched_at_min"),
        pl.col("fetched_at_max").max().alias("fetched_at_max"),
    ]
    provenance = (
        per_file.group_by(["partition", *keys])
        .agg(rollup)
        .with_columns(pl.lit(spec.name, dtype=pl.Utf8).alias("dataset"))
    )
    for col, dtype in PROVENANCE_STATS_SCHEMA.items():
        if col not in provenance.columns:
            provenance = provenance.with_columns(pl.lit(None, dtype=dtype).alias(col))
    provenance = provenance.select(list(PROVENANCE_STATS_SCHEMA)).cast(PROVENANCE_STATS_SCHEMA)
    return provenance


def _stats_for_dataset(
    config: Config, spec: DatasetSpec
) -> tuple[pl.DataFrame, pl.DataFrame] | None:
    """Both tables for one dataset, or None when it holds no parquet."""
    groups = _file_groups(config, spec)
    if not groups:
        return None

    inspected = {path: _inspect_parquet(path) for files in groups.values() for path in files}
    provenance = _provenance_for_dataset(config, list(inspected.values()), spec)

    loose = groups.pop(None, [])
    merged = _merged_files(loose) if spec.partition_col else []
    stray = [path for path in loose if path not in set(merged)]

    by_partition: dict[str | None, dict] = {}
    for value, files in groups.items():
        part = parse_partition(value) if value is not None else None
        by_partition[value] = {
            "dataset": spec.name,
            "partition": value,
            "granularity": granularity_of(part) if part else None,
            "period_start": part.start if part else None,
            "period_end": part.end if part else None,
            "row_count": sum(inspected[file].rows for file in files),
            "file_count": len(files),
            "bytes": sum(f.stat().st_size for f in files if f.is_file()),
        }
    if stray:
        by_partition[None] = {
            "dataset": spec.name,
            "partition": None,
            "granularity": None,
            "period_start": None,
            "period_end": None,
            "row_count": sum(inspected[file].rows for file in stray),
            "file_count": len(stray),
            "bytes": sum(f.stat().st_size for f in stray if f.is_file()),
        }
    if merged:
        counts = _merged_partition_counts(merged, spec)
        merged_rows = sum(counts.values())
        merged_bytes = sum(f.stat().st_size for f in merged if f.is_file())
        if not counts:
            by_partition[None] = {
                "dataset": spec.name,
                "partition": None,
                "granularity": None,
                "period_start": None,
                "period_end": None,
                "row_count": sum(inspected[file].rows for file in merged),
                "file_count": len(merged),
                "bytes": merged_bytes,
            }
        for value, rows in counts.items():
            part = parse_partition(value)
            current = by_partition.get(value)
            added_bytes = int(merged_bytes * rows / merged_rows)
            if current is None:
                by_partition[value] = {
                    "dataset": spec.name,
                    "partition": value,
                    "granularity": granularity_of(part) if part else None,
                    "period_start": part.start if part else None,
                    "period_end": part.end if part else None,
                    "row_count": rows,
                    "file_count": 1,
                    "bytes": added_bytes,
                }
            else:
                current["row_count"] += rows
                current["file_count"] += 1
                current["bytes"] += added_bytes
    partitions = pl.DataFrame(list(by_partition.values()), schema=PARTITION_STATS_SCHEMA)
    return partitions, provenance


def _merge(existing: pl.DataFrame, fresh: pl.DataFrame, rebuilt: set[str]) -> pl.DataFrame:
    """Replace the rebuilt datasets' rows, leave every other dataset alone.

    A ``--dataset`` rebuild must not delete the datasets it did not look at.
    """
    if existing.is_empty():
        return fresh
    kept = existing.filter(~pl.col("dataset").is_in(list(rebuilt)))
    if fresh.is_empty():
        return kept
    return pl.concat([kept, fresh], how="vertical_relaxed")


def _read(path: Path, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    if not path.exists():
        return _empty(schema)
    try:
        return pl.read_parquet(path)
    except Exception:
        # A truncated or half-written table is regenerated, not fatal.
        return _empty(schema)


def rebuild_stats(config: Config, *, datasets: list[str] | None = None) -> StatsResult:
    """Recompute the stats tables and replace them atomically.

    *datasets* limits the pass; the remaining datasets keep the rows they
    already had.
    """
    started = time.monotonic()
    # Taken before any file is read: a run finishing mid-scan is newer than
    # this build and must still count as a change on the next check.
    built_at = datetime.now(timezone.utc)
    names = sorted(datasets) if datasets else sorted(DATASETS)
    unknown = [name for name in names if name not in DATASETS]
    if unknown:
        raise ValueError(f"unknown dataset(s): {', '.join(unknown)}")

    result = StatsResult()
    partition_frames: list[pl.DataFrame] = []
    provenance_frames: list[pl.DataFrame] = []

    for name in names:
        computed = _stats_for_dataset(config, DATASETS[name])
        if computed is None:
            result.empty.append(name)
            continue
        partitions, provenance = computed
        partition_frames.append(partitions)
        if not provenance.is_empty():
            provenance_frames.append(provenance)
        result.datasets.append(name)
        result.partitions += partitions.height
        result.rows += int(partitions["row_count"].sum())
        result.files += int(partitions["file_count"].sum())
        result.bytes += int(partitions["bytes"].sum())

    fresh_partitions = (
        pl.concat(partition_frames, how="vertical_relaxed")
        if partition_frames
        else _empty(PARTITION_STATS_SCHEMA)
    )
    fresh_provenance = (
        pl.concat(provenance_frames, how="vertical_relaxed")
        if provenance_frames
        else _empty(PROVENANCE_STATS_SCHEMA)
    )

    rebuilt = set(names)
    stats_root(config).mkdir(parents=True, exist_ok=True)
    merged_partitions = _merge(
        _read(partition_stats_path(config), PARTITION_STATS_SCHEMA), fresh_partitions, rebuilt
    )
    write_parquet_atomic(partition_stats_path(config), merged_partitions)
    write_parquet_atomic(
        provenance_stats_path(config),
        _merge(
            _read(provenance_stats_path(config), PROVENANCE_STATS_SCHEMA), fresh_provenance, rebuilt
        ),
    )

    result.elapsed_seconds = time.monotonic() - started
    _write_summary(config, result, rebuilt, merged_partitions, built_at)
    return result


def _write_summary(
    config: Config,
    result: StatsResult,
    rebuilt: set[str],
    partitions: pl.DataFrame,
    built_at: datetime,
) -> None:
    """Sidecar recording when the tables were built and against which run.

    A reader comparing ``generated_at`` against the manifest can tell whether
    the tables predate the last ingestion without reading the parquet at all.
    The totals describe the whole table, not just this pass: `cne check` and
    init report them as the lake's size, and a partial refresh is still a
    whole lake.
    """
    totals = StatsResult(
        datasets=sorted(set(partitions["dataset"].to_list())),
        empty=result.empty,
        partitions=partitions.height,
        rows=int(partitions["row_count"].sum() or 0),
        files=int(partitions["file_count"].sum() or 0),
        bytes=int(partitions["bytes"].sum() or 0),
        elapsed_seconds=result.elapsed_seconds,
    )
    summary = {
        "generated_at": built_at.isoformat(),
        "latest_run_id": _latest_run_id(config),
        "rebuilt_datasets": sorted(rebuilt),
        **totals.as_dict(),
    }
    write_json_atomic(
        summary_path(config),
        summary,
        ensure_ascii=False,
        indent=2,
        default=str,
    )


def _latest_run_id(config: Config) -> str | None:
    """Newest run in the manifest, or None when there is no readable manifest."""
    try:
        from cnequity.orchestrator.manifest import Manifest

        latest = Manifest(config.manifest_path).latest_run()
        return latest["run_id"] if latest else None
    except Exception:
        # Staleness is a convenience signal and the summary is a sidecar; a
        # missing or locked manifest must not fail a rebuild that has already
        # written both tables.
        return None


@dataclass(frozen=True)
class StatsFreshness:
    """Whether the tables still describe the lake as it stands."""

    stale: bool
    reason: str | None
    generated_at: datetime | None
    stats_run_id: str | None
    latest_run_id: str | None
    # What a refresh has to rebuild; None means every dataset.
    changed_datasets: tuple[str, ...] | None = None


# Step names that write to curated under a name other than the dataset's. The
# audit writes meta only; compaction rewrites the files of the datasets its run
# wrote, which carry their own rows.
_STEP_DATASETS = {"audit": None, "compact": None}


def _result_dataset(name: str) -> str | None | bool:
    """Map a dataset_results name to a dataset; None if it changes no
    curated data, False if unknown (the caller then rebuilds everything)."""
    if name in DATASETS:
        return name
    if name in _STEP_DATASETS:
        return _STEP_DATASETS[name]
    for candidate in (name.removeprefix("derive_"), name.removesuffix("_derive")):
        if candidate in DATASETS:
            return candidate
    return False


def _changes_since(config: Config, since: datetime) -> tuple[set[str] | None, str | None]:
    """Datasets written by runs that finished after *since*, and the newest
    such run. None for the set means "cannot tell which": rebuild all.

    A run that wrote nothing — a failed backfill, a quiet derivatives day —
    changes nothing and does not count. A run still going counts once it
    finishes.
    """
    import sqlite3

    path = Path(config.manifest_path)
    if not path.exists():
        return set(), None
    try:
        conn = connect_readonly(path, timeout=5)
    except sqlite3.Error:
        return None, None
    try:
        runs = conn.execute(
            f"SELECT run_id, finished_at, rows_written FROM {RUNS} "
            "WHERE finished_at IS NOT NULL ORDER BY finished_at"
        ).fetchall()
        changed: set[str] | None = set()
        newest: str | None = None
        for run_id, finished_at, run_rows in runs:
            try:
                finished = datetime.fromisoformat(finished_at)
            except (TypeError, ValueError):
                continue
            if finished.tzinfo is None:
                finished = finished.replace(tzinfo=timezone.utc)
            if finished <= since:
                continue
            results = conn.execute(
                "SELECT dataset, MAX(rows_written) FROM dataset_results "
                "WHERE run_id = ? GROUP BY dataset",
                (run_id,),
            ).fetchall()
            written = [name for name, rows in results if (rows or 0) > 0]
            if not results and (run_rows or 0) > 0:
                # A run from before per-dataset results: no way to say what
                # it touched.
                changed, newest = None, run_id
                continue
            mapped = [_result_dataset(name) for name in written]
            if False in mapped:
                changed, newest = None, run_id
                continue
            touched = {name for name in mapped if name}
            if "compact" in written and not touched:
                changed, newest = None, run_id
                continue
            if touched:
                if changed is not None:
                    changed |= touched
                newest = run_id
        return changed, newest
    except sqlite3.Error:
        return None, None
    finally:
        conn.close()


def stats_freshness(config: Config) -> StatsFreshness:
    """Compare the stats sidecar against the runs finished since it was built.

    Reads one small JSON and a few SQLite rows — cheap enough for a dashboard
    to call on every request, which is the point: the tables do not refresh
    themselves, so somebody has to notice.

    Ingestion is what changes the lake, so tables are current until a run that
    wrote rows finishes after them, however old they are.
    """
    latest_run_id = _latest_run_id(config)
    summary = load_summary(config)
    if summary is None:
        return StatsFreshness(True, "no stats yet", None, None, latest_run_id)

    generated_at = None
    raw = summary.get("generated_at")
    if isinstance(raw, str):
        try:
            generated_at = datetime.fromisoformat(raw)
        except ValueError:
            generated_at = None
    stats_run_id = summary.get("latest_run_id")
    if generated_at is None:
        return StatsFreshness(True, "no stats yet", None, stats_run_id, latest_run_id)
    if generated_at.tzinfo is None:
        generated_at = generated_at.replace(tzinfo=timezone.utc)

    changed, newest = _changes_since(config, generated_at)
    if changed is None or changed:
        return StatsFreshness(
            True,
            f"ingestion run {newest} landed after the stats were built",
            generated_at,
            stats_run_id,
            latest_run_id,
            None if changed is None else tuple(sorted(changed)),
        )
    return StatsFreshness(False, None, generated_at, stats_run_id, latest_run_id, ())


def refresh_stats_if_stale(config: Config, *, force: bool = False) -> StatsResult | None:
    """Rebuild only when the lake has moved on. Returns None when it has not.

    Guarded by a non-blocking lock so the callers that share a lake — a
    dashboard request, a cron fallback, a nightly run — collapse into one
    rebuild instead of racing. A caller that loses the lock returns None rather
    than waiting: another rebuild is already producing the answer, and blocking
    a web request behind a full scan is worse than serving numbers one run old.

    Threading policy stays with the caller. A server wanting this off the
    request path runs it in its own background thread.
    """
    if not force and not stats_freshness(config).stale:
        return None
    try:
        with exclusive_lock(
            stats_root(config) / _REBUILD_LOCK, blocking=False, level=LockLevel.JOB
        ):
            # Re-check under the lock: whoever held it may have just finished
            # the very rebuild this call was about to repeat.
            if force:
                return rebuild_stats(config)
            freshness = stats_freshness(config)
            if not freshness.stale:
                return None
            changed = freshness.changed_datasets
            return rebuild_stats(config, datasets=list(changed) if changed else None)
    except LockUnavailable:
        return None


def load_partition_stats(config: Config) -> pl.DataFrame:
    return _read(partition_stats_path(config), PARTITION_STATS_SCHEMA)


def load_provenance_stats(config: Config) -> pl.DataFrame:
    return _read(provenance_stats_path(config), PROVENANCE_STATS_SCHEMA)


def load_summary(config: Config) -> dict | None:
    path = summary_path(config)
    if not path.exists():
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None
