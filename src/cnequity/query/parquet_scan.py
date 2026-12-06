"""Lazy parquet scans with partition pruning for curated/derived lakes.

Pruning is done by inspecting partition directory names and selecting the ones
whose period overlaps the query window, rather than by handing the whole glob to
polars with ``hive_partitioning=True``. That is what lets a dataset partition by
month or year at all: polars types the hive column from the matching file
column, so a ``trade_date=2024`` directory next to a Date column raises
``could not find a 'date/datetime' pattern for '2024'``. See
``domain/partitions.py`` for the period mapping.
"""

from __future__ import annotations

import os
import threading
import time
from datetime import date
from pathlib import Path

import polars as pl

from cnequity.domain.canonical import canonical_lazy
from cnequity.domain.datasets import granularity_for_dataset
from cnequity.domain.partitions import (
    Partition,
    parse_partition,
    partition_value,
)
from cnequity.domain.schemas import PRIMARY_KEYS
from cnequity.storage.revisions import refuse_lake_folder_read

# Re-exported for callers that reach for it here; it is dataset registry
# metadata and lives in the domain layer so `storage` can read it without
# importing `query` (which imports `derive`, which imports `storage`).
__all__ = ["granularity_for_dataset"]


def folder_has_parquet(root: Path) -> bool:
    """Whether the folder *root* holds a parquet file.

    A folder of Parquet, not a published dataset: ask a lake with
    :func:`has_dataset`. Refuses a dataset folder of a lake on its catalog,
    which holds no rows.
    """
    refuse_lake_folder_read(root)
    root = Path(root)
    return root.exists() and any(root.rglob("*.parquet"))


def parquet_glob(root: Path) -> str:
    """Recursive ``*.parquet`` glob in POSIX form for polars / DuckDB.

    ``str(root / "**" / "*.parquet")`` injects backslashes on Windows, which
    break both engines' glob matchers. Forward slashes are accepted everywhere.
    """
    return f"{Path(root).resolve().as_posix()}/**/*.parquet"


def _all_day_partitions(root: Path, partition_col: str | None) -> bool:
    """Whether every partition on disk is a single day.

    Decides hive parsing from the actual layout rather than from the registry:
    a lake mid-migration holds both shapes, and polars cannot parse a
    ``trade_date=2024`` directory as the DATE column beside it. Falling back to
    hive=False costs nothing — the column is in the file either way.
    """
    if partition_col is None:
        return False
    parts = list_partitions(root, partition_col)
    return bool(parts) and all(p.start == p.end for p in parts)


def list_partitions(root: Path, partition_col: str) -> list[Partition]:
    """Partition directories under *root*, sorted by period start.

    The period comes from each directory's own value, not from the dataset's
    configured granularity, so a lake part-migrated between granularities reads
    correctly throughout. Directories that do not parse as a period are skipped:
    they are stray artefacts, not data this dataset owns.
    """
    try:
        mtime_ns = os.stat(root).st_mtime_ns
    except FileNotFoundError:
        return []
    return list(_cached_partitions(str(root), partition_col, mtime_ns))


# A directory's mtime changes whenever an entry is added, removed or renamed,
# so it keys the listing safely for both committed generations (immutable) and
# legacy mutable roots. Day-partitioned datasets hold ~8k directories; listing
# them once per process instead of several times per read is most of a
# single-symbol load.
#
# Only once the mtime is old enough, though. Linux stamps directories from a
# coarse clock (a few milliseconds), so two partitions created within one tick
# leave the mtime where the first one put it, and a listing cached in between
# would hide the second. Within this window the directory is listed afresh and
# nothing is cached — git's answer to the same "racy" timestamps.
_PARTITION_CACHE: dict[tuple[str, str], tuple[int, tuple[Partition, ...]]] = {}
_PARTITION_CACHE_MAX = 256
_RACY_NS = 2_000_000_000


def _cached_partitions(root: str, partition_col: str, mtime_ns: int) -> tuple[Partition, ...]:
    key = (root, partition_col)
    settled = time.time_ns() - mtime_ns >= _RACY_NS
    hit = _PARTITION_CACHE.get(key)
    if settled and hit is not None and hit[0] == mtime_ns:
        return hit[1]
    prefix = f"{partition_col}="
    out: list[Partition] = []
    with os.scandir(root) as entries:
        for entry in entries:
            if not entry.name.startswith(prefix) or not entry.is_dir():
                continue
            part = parse_partition(entry.name[len(prefix) :])
            if part is not None:
                out.append(part)
    parts = tuple(sorted(out, key=lambda p: p.start))
    if not settled:
        _PARTITION_CACHE.pop(key, None)
        return parts
    if len(_PARTITION_CACHE) >= _PARTITION_CACHE_MAX:
        _PARTITION_CACHE.clear()
    _PARTITION_CACHE[key] = (mtime_ns, parts)
    return parts


def partition_dir(root: Path, partition_col: str, value: str) -> Path:
    return root / f"{partition_col}={value}"


def list_hive_partition_dates(root: Path, partition_col: str) -> list[date]:
    """Period *start* dates of every partition, ascending.

    For day granularity these are the covered dates themselves. For coarser
    periods, prefer :func:`list_partitions` when the period end matters (e.g.
    reporting coverage); this returns starts so ordering stays meaningful.
    """
    return [p.start for p in list_partitions(root, partition_col)]


def coverage_start_from_partitions(root: Path, partition_col: str) -> date | None:
    parts = list_partitions(root, partition_col)
    return parts[0].start if parts else None


def uses_hive_partitions(root: Path, partition_col: str | None) -> bool:
    if partition_col is None:
        return False
    if not root.exists():
        return False
    return bool(list_partitions(root, partition_col))


def loose_root_files(root: Path) -> list[Path]:
    """Parquet files directly in the folder *root*, outside any partition folder."""
    refuse_lake_folder_read(root)
    return sorted(root.glob("*.parquet")) if root.is_dir() else []


def root_parquet_files(root: Path) -> list[Path]:
    """Every parquet file under the folder *root*.

    A folder, not a published dataset: list a lake's with :func:`dataset_files`.
    """
    refuse_lake_folder_read(root)
    root = Path(root)
    return sorted(root.rglob("*.parquet")) if root.is_dir() else []


def partition_files_in_range(
    root: Path,
    partition_col: str,
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[Path]:
    """Parquet files relevant to ``[start, end]`` in mixed layouts.

    Root-level files have no directory period to prune, so keep them whenever
    partition directories coexist. The column filter applied by
    :func:`scan_folder` removes out-of-range rows afterward. Dropping
    these loose files would make a partially migrated lake return incomplete
    history only for ranged queries, while an unbounded query still appeared
    correct.
    """
    refuse_lake_folder_read(root)
    if not root.is_dir():
        return []
    files = sorted(root.glob("*.parquet"))
    for part in list_partitions(root, partition_col):
        if not part.overlaps(start, end):
            continue
        files.extend(sorted(partition_dir(root, partition_col, part.value).glob("**/*.parquet")))
    return files


# Footer schemas by file identity. Reading 11k footers was ~1 s of every
# daily_bars history read. A committed generation's files are never rewritten
# in place (new generations link or copy), and the key includes inode, size and
# mtime, so a replaced or edited file is a miss rather than a stale hit.
_SCHEMA_CACHE: dict[tuple[str, int, int, int], pl.Schema] = {}
_SCHEMA_CACHE_MAX = 250_000
_SCHEMA_CACHE_LOCK = threading.Lock()


def _footer_schema(path: str) -> pl.Schema:
    stat = os.stat(path)
    key = (path, stat.st_ino, stat.st_size, stat.st_mtime_ns)
    with _SCHEMA_CACHE_LOCK:
        hit = _SCHEMA_CACHE.get(key)
    if hit is not None:
        return hit
    schema = pl.read_parquet_schema(path)
    with _SCHEMA_CACHE_LOCK:
        if len(_SCHEMA_CACHE) >= _SCHEMA_CACHE_MAX:
            _SCHEMA_CACHE.clear()
        _SCHEMA_CACHE[key] = schema
    return schema


def _additive_union(schemas: list[pl.Schema]) -> pl.Schema | None:
    """The columns of every schema, in first-seen order, when no dtype conflicts.

    First-seen order is the order ``pl.concat(how="diagonal_relaxed")`` gives
    across files in this order, so a scan against this schema returns the same
    columns in the same places. A column whose dtype differs between files
    needs ``diagonal_relaxed``'s supertype, so then there is no union: None.
    """
    union: dict[str, pl.DataType] = {}
    for schema in schemas:
        for name, dtype in schema.items():
            seen = union.get(name)
            if seen is None:
                union[name] = dtype
            elif seen != dtype:
                return None
    return pl.Schema(union)


def _scan_parquet_paths(
    files: list[Path],
    *,
    hive: bool,
    missing_columns: str = "raise",
    extra_columns: str = "raise",
    traded_only: bool = False,
) -> pl.LazyFrame:
    """Scan files, preserving columns across legacy/current schema mixes.

    ``pl.scan_parquet([old, new])`` uses one file's schema as the contract and
    raises when another file adds a column (for example legacy daily bars before
    ``volume``). Keep the normal multi-file scan for the overwhelmingly common
    uniform case; only build a diagonal lazy union when footer schemas differ.
    """
    paths = [str(path) for path in files]
    if not paths:
        raise FileNotFoundError("no parquet files to scan")
    try:
        schemas = [_footer_schema(path) for path in paths]
    except Exception:
        # Keep construction lazy when a file is corrupt. Dataset audit first
        # identifies and removes unreadable files before collecting the frame;
        # forcing footer reads here would abort that isolation path early.
        return pl.scan_parquet(
            paths,
            hive_partitioning=hive,
            missing_columns=missing_columns,
            extra_columns=extra_columns,
        )
    if all(schema == schemas[0] for schema in schemas[1:]):
        return pl.scan_parquet(paths, hive_partitioning=hive)
    union = _additive_union(schemas)
    if union is not None:
        # The files differ only by columns some of them lack (daily_bars before
        # ``pre_close``). One scan against the union schema inserts the nulls
        # itself. The diagonal union below built one scan per run of equal
        # schemas, and the two daily_bars schemas interleave by date into
        # ~4,000 runs: a one-symbol history read spent ~1.7 s just planning.
        return pl.scan_parquet(
            paths, hive_partitioning=hive, schema=union, missing_columns="insert"
        )
    scans: list[pl.LazyFrame] = []
    # Preserve file order (canonical tie-breaking depends on it), while
    # avoiding thousands of optimizer branches for a mostly uniform history.
    group = [paths[0]]
    previous_schema = schemas[0]
    for path, schema in zip(paths[1:], schemas[1:], strict=True):
        if schema != previous_schema:
            scans.append(pl.scan_parquet(group, hive_partitioning=hive))
            group = []
        group.append(path)
        previous_schema = schema
    scans.append(pl.scan_parquet(group, hive_partitioning=hive))
    return pl.concat(scans, how="diagonal_relaxed")


def scan_folder(
    root: Path,
    *,
    partition_col: str | None = None,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    hive: bool | None = None,
    traded_only: bool = False,
    dataset: str | None = None,
    canonical: str | None = None,
) -> pl.LazyFrame:
    """A lazy scan of the Parquet folder *root*, filtered by partition range and symbols.

    A folder, not a published dataset: read a lake with :func:`scan_dataset`.
    *dataset* names the rows' dataset when the folder is not named after it.
    With *canonical* set to a dataset name, the rows are that dataset's
    canonical rows: one per primary key. Refuses a dataset folder of a lake
    on its catalog, and raises ``FileNotFoundError`` for a folder without
    Parquet.
    """
    root = Path(root)
    logical_dataset = dataset or root.name
    if not folder_has_parquet(root):
        raise FileNotFoundError(f"no parquet data under {root}")
    unique_keys = False
    partitioned = uses_hive_partitions(root, partition_col)
    use_hive = (partitioned and _all_day_partitions(root, partition_col)) if hive is None else hive

    lf: pl.LazyFrame | None = None
    if partitioned and partition_col and (start is not None or end is not None):
        # Directory-level pruning: skip whole periods before touching a footer.
        files = partition_files_in_range(root, partition_col, start=start, end=end)
        if not files:
            # Window is outside the lake's coverage — return an empty frame with
            # the real schema rather than raising, so callers can filter freely.
            all_files = partition_files_in_range(root, partition_col)
            if all_files:
                return _scan_parquet_paths(
                    all_files, hive=use_hive, traded_only=traded_only
                ).filter(pl.lit(False))
            return _scan_parquet_paths(
                sorted(root.rglob("*.parquet")), hive=False, traded_only=traded_only
            ).filter(pl.lit(False))
        lf = _scan_parquet_paths(files, hive=use_hive, traded_only=traded_only)
    if lf is None:
        if partitioned and partition_col:
            files = partition_files_in_range(root, partition_col)
            if files:
                lf = _scan_parquet_paths(files, hive=use_hive, traded_only=traded_only)
            else:
                lf = _scan_parquet_paths(
                    sorted(root.rglob("*.parquet")), hive=False, traded_only=traded_only
                )
        else:
            lf = _scan_parquet_paths(
                sorted(root.rglob("*.parquet")), hive=use_hive, traded_only=traded_only
            )

    # Still filter on the column: a coarse partition covers days outside the
    # window, and pruning alone would over-return at the period edges.
    return _filter_scan(
        lf,
        partition_col=partition_col,
        start=start,
        end=end,
        symbols=symbols,
        traded_only=traded_only,
        logical_dataset=logical_dataset,
        canonical=canonical,
        unique_keys=unique_keys,
    )


def _filter_scan(
    lf: pl.LazyFrame,
    *,
    partition_col: str | None,
    start: date | None,
    end: date | None,
    symbols: list[str] | None,
    traded_only: bool,
    logical_dataset: str,
    canonical: str | None = None,
    unique_keys: bool = False,
) -> pl.LazyFrame:
    if partition_col and (start is not None or end is not None):
        schema = lf.collect_schema()
        if partition_col in schema.names():
            low, high = start, end
            if schema[partition_col] == pl.String:
                # A report period is stored as its directory label (``2026Q3``),
                # and labels sort as text. Comparing the column to a date raised.
                granularity = granularity_for_dataset(logical_dataset)
                low = partition_value(start, granularity) if start is not None else None
                high = partition_value(end, granularity) if end is not None else None
            if low is not None:
                lf = lf.filter(pl.col(partition_col) >= low)
            if high is not None:
                lf = lf.filter(pl.col(partition_col) <= high)
    if symbols and "symbol" in lf.collect_schema().names():
        lf = lf.filter(pl.col("symbol").is_in(symbols))
    if canonical:
        lf = canonical_lazy(lf, canonical, unique_keys=unique_keys)
    if traded_only:
        # Filtering each file before the union lets an old positive-volume
        # retry survive beside a newer zero-volume canonical row. Collapse the
        # dataset's keys first, then decide whether that final row is a real
        # print. Legacy files without ``volume`` retain row semantics; their
        # diagonal null volume is handled as a traded row below.
        columns = set(lf.collect_schema().names())
        keys = PRIMARY_KEYS.get(logical_dataset, [])
        if canonical != logical_dataset and keys and set(keys) <= columns:
            lf = canonical_lazy(lf, logical_dataset, unique_keys=unique_keys)
        if "volume" in columns:
            lf = lf.filter((pl.col("volume") > 0) | pl.col("volume").is_null())
    return lf


def _scan_revision(config, dataset: str, revision_id: str) -> tuple[pl.LazyFrame, bool]:
    """Scan the lake catalog's files of *dataset* at *revision_id*.

    Returned with whether the catalog records one row per key for that
    revision. The files carry exactly the revision's rows, sorted by key, so
    a filtered scan skips row groups. Raises ``FileNotFoundError`` when the
    catalog does not hold the revision.
    """
    from cnequity.query.catalog_read import published_files, published_table

    found = published_files(config, dataset, revision_id)
    if found is None:
        raise FileNotFoundError(
            f"the lake catalog does not hold revision {revision_id} of {dataset}"
        )
    files, schema = found
    table = published_table(config, dataset, revision_id)
    return pl.scan_parquet(
        files,
        schema=schema,
        hive_partitioning=False,
        missing_columns="insert",
        extra_columns="ignore",
    ), table is not None and table.unique_keys


def scan_parquet_files(
    files: list[Path],
    *,
    hive: bool = False,
    missing_columns: str = "raise",
    extra_columns: str = "raise",
) -> pl.LazyFrame:
    if not files:
        return pl.LazyFrame()
    if missing_columns == "raise" and extra_columns == "raise":
        # Keep the fast path for uniform files while making the default reader
        # safe for a lake that is mid-schema migration.
        return _scan_parquet_paths(files, hive=hive)
    if missing_columns == "insert" and extra_columns == "ignore":
        # A native scan chooses one file's schema and ``extra_columns=ignore``
        # can silently discard a newly-added field when an old file sorts first.
        return _scan_parquet_paths(
            files,
            hive=hive,
            missing_columns=missing_columns,
            extra_columns=extra_columns,
        )
    return pl.scan_parquet(
        [str(path) for path in files],
        hive_partitioning=hive,
        missing_columns=missing_columns,
        extra_columns=extra_columns,
    )


def collect_folder(root: Path, **filters) -> pl.DataFrame:
    """:func:`scan_folder`, collected."""
    return scan_folder(root, **filters).collect()


def lazy_row_count(lf: pl.LazyFrame) -> int:
    if not lf.collect_schema().names():
        return 0
    return int(lf.select(pl.len()).collect().item())


def lazy_mock_row_count(lf: pl.LazyFrame, *, mock_source: str) -> int:
    schema = lf.collect_schema().names()
    if "source" not in schema:
        return 0
    return int(lf.filter(pl.col("source") == mock_source).select(pl.len()).collect().item())


def lazy_n_unique_symbol(lf: pl.LazyFrame) -> int | None:
    if "symbol" not in lf.collect_schema().names():
        return None
    return int(lf.select(pl.col("symbol").n_unique()).collect().item())


def partition_col_for_dataset(dataset: str) -> str | None:
    from cnequity.domain.datasets import PARTITION_COLS

    return PARTITION_COLS.get(dataset)


def scan_dataset(
    config,
    dataset: str,
    *,
    revision: int | str | None = None,
    context=None,
    partition_col: str | None = None,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    hive: bool | None = None,
    traded_only: bool = False,
    canonical: str | None = None,
) -> pl.LazyFrame:
    """A lazy scan of *dataset*'s published rows in *config*'s lake.

    The current revision, or the one *revision* names, or the one *context*
    (a :class:`~cnequity.storage.read_context.ReadContext`) pinned. Filters
    mean what they mean in :func:`scan_folder`. Raises
    ``FileNotFoundError`` when the lake holds no rows of it.
    """
    selected, folder = _selection(config, dataset, revision, context)
    if selected is not None:
        lf, unique_keys = _scan_revision(config, dataset, selected)
        return _filter_scan(
            lf,
            partition_col=partition_col,
            start=start,
            end=end,
            symbols=symbols,
            traded_only=traded_only,
            logical_dataset=dataset,
            canonical=canonical,
            unique_keys=unique_keys,
        )
    if folder is None:
        raise FileNotFoundError(f"the lake has published no rows of {dataset}")
    return scan_folder(
        folder,
        partition_col=partition_col,
        start=start,
        end=end,
        symbols=symbols,
        hive=hive,
        traded_only=traded_only,
        dataset=dataset,
        canonical=canonical,
    )


def has_dataset(config, dataset: str, *, revision: int | str | None = None, context=None) -> bool:
    """Whether *config*'s lake holds rows of *dataset* (at *revision*, or as *context* pinned it)."""
    from cnequity.query.catalog_read import published_files

    selected, folder = _selection(config, dataset, revision, context)
    if selected is not None:
        return published_files(config, dataset, selected) is not None
    return folder is not None and folder_has_parquet(folder)


def _selection(
    config, dataset: str, revision: int | str | None, context
) -> tuple[str | None, Path | None]:
    """``(revision_id, folder)`` a listing of *dataset* reads.

    A lake answers by revision id from its catalog, and has no folder to walk;
    a folder of Parquet without a catalog is walked as it is. ``(None, None)``
    when the lake has published none of it.
    """
    from cnequity.storage.locator import logical_root
    from cnequity.storage.read_context import revision_store
    from cnequity.storage.revisions import is_lake_meta

    if context is not None:
        if revision is not None:
            raise ValueError("pass a revision or a read context, not both")
        selected = context.revisions[dataset]
    else:
        selected = revision_store(config).revision_id(dataset, revision=revision)
    if selected is not None:
        return selected, None
    if is_lake_meta(config.meta_root):
        return None, None
    return None, logical_root(config, dataset)


def dataset_partitions(
    config, dataset: str, partition_col: str, *, revision: int | str | None = None, context=None
) -> list[Partition]:
    """The partitions holding *dataset*'s published rows, sorted by period start."""
    from cnequity.query.catalog_read import catalog_partition_values

    selected, folder = _selection(config, dataset, revision, context)
    if selected is not None:
        values = catalog_partition_values(config, dataset, selected, column=partition_col)
        parts = [part for part in map(parse_partition, values or []) if part is not None]
        return sorted(parts, key=lambda p: p.start)
    if folder is None or not folder.is_dir():
        return []
    return list_partitions(folder, partition_col)


def dataset_loose_files(
    config, dataset: str, *, revision: int | str | None = None, context=None
) -> list[Path]:
    """Parquet files of *dataset* outside any partition folder.

    Only a folder without a catalog can hold them: the lake catalog files every
    row of a partitioned dataset under its partition.
    """
    _, folder = _selection(config, dataset, revision, context)
    return sorted(folder.glob("*.parquet")) if folder is not None and folder.is_dir() else []


def dataset_partition_files(
    config,
    dataset: str,
    partition_col: str,
    value: str,
    *,
    revision: int | str | None = None,
    context=None,
) -> list[Path]:
    """The files of one partition of *dataset*; *value* is its label (a day, month or year)."""
    selected, folder = _selection(config, dataset, revision, context)
    if selected is not None:
        # The catalog lays a file out in a folder named by the bare value.
        named = {value, f"{partition_col}={value}"}
        files = dataset_files(config, dataset, revision=revision, context=context)
        return [path for path in files if path.parent.name in named]
    if folder is None:
        return []
    part_dir = folder / f"{partition_col}={value}"
    return sorted(part_dir.glob("**/*.parquet")) if part_dir.is_dir() else []


def dataset_files(
    config,
    dataset: str,
    *,
    revision: int | str | None = None,
    context=None,
    start: date | None = None,
    end: date | None = None,
) -> list[Path]:
    """Every parquet file of *dataset*'s published rows (current, at *revision*, or as *context* pinned).

    With *start* or *end*, only files whose partition overlaps ``[start, end]``;
    files outside any partition are always kept (the rows still need filtering).
    """
    from cnequity.query.catalog_read import published_files

    selected, folder = _selection(config, dataset, revision, context)
    if selected is not None:
        found = published_files(config, dataset, selected)
        files = [] if found is None else sorted(Path(path) for path in found[0])
    elif folder is not None and folder.is_dir():
        if start is not None or end is not None:
            column = partition_col_for_dataset(dataset)
            if column is not None:
                return partition_files_in_range(folder, column, start=start, end=end)
        files = sorted(folder.rglob("*.parquet"))
    else:
        files = []
    if start is None and end is None:
        return files
    kept = []
    for path in files:
        part = parse_partition(path.parent.name)
        if part is None or part.overlaps(start, end):
            kept.append(path)
    return kept
