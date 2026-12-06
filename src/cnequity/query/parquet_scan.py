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
from cnequity.storage.revisions import refuse_lake_folder_read, resolve_committed_root

# Re-exported for callers that reach for it here; it is dataset registry
# metadata and lives in the domain layer so `storage` can read it without
# importing `query` (which imports `derive`, which imports `storage`).
__all__ = ["granularity_for_dataset"]


def _resolved_root(
    root: Path,
    *,
    dataset: str | None = None,
    meta_root: Path | None = None,
    revision: int | str | None = None,
) -> Path:
    """Return one committed generation, retaining legacy-layout fallback."""
    return resolve_committed_root(
        root,
        dataset=dataset,
        meta_root=meta_root,
        revision=revision,
    )


def _current_from_catalog_only(resolved: Path, *, meta_root: Path | None, current: bool) -> bool:
    """Whether a read of *resolved* may only be answered by the lake catalog.

    The current revision of a lake that reads only its catalog comes from the
    catalog or not at all: a generation folder left on disk is never read in
    its place. A read pinned to a revision (``revision=``, a read context) may
    still read a generation kept on disk: a held revision from before the
    catalog has no other copy.
    """
    from cnequity.query.catalog_read import generation_identity

    del meta_root
    return current and generation_identity(resolved) is not None


def dataset_has_parquet(
    root: Path,
    *,
    dataset: str | None = None,
    meta_root: Path | None = None,
    revision: int | str | None = None,
    committed: bool = True,
) -> bool:
    if not committed:
        refuse_lake_folder_read(root)
    resolved = (
        _resolved_root(root, dataset=dataset, meta_root=meta_root, revision=revision)
        if committed
        else Path(root)
    )
    # A published revision the lake catalog holds has data whether or not its
    # generation directory is on disk.
    if _scan_catalog_files(resolved, config_root=meta_root)[0] is not None:
        return True
    if _current_from_catalog_only(
        resolved, meta_root=meta_root, current=committed and revision is None
    ):
        return False
    return resolved.exists() and any(resolved.rglob("*.parquet"))


def parquet_glob(root: Path) -> str:
    """Recursive ``*.parquet`` glob in POSIX form for polars / DuckDB.

    ``str(root / "**" / "*.parquet")`` injects backslashes on Windows, which
    break both engines' glob matchers. Forward slashes are accepted everywhere.
    """
    return f"{Path(root).resolve().as_posix()}/**/*.parquet"


def _all_day_partitions(
    root: Path,
    partition_col: str | None,
    *,
    resolve: bool = True,
) -> bool:
    """Whether every partition on disk is a single day.

    Decides hive parsing from the actual layout rather than from the registry:
    a lake mid-migration holds both shapes, and polars cannot parse a
    ``trade_date=2024`` directory as the DATE column beside it. Falling back to
    hive=False costs nothing — the column is in the file either way.
    """
    if partition_col is None:
        return False
    parts = list_partitions(root, partition_col, resolve=resolve)
    return bool(parts) and all(p.start == p.end for p in parts)


def list_partitions(
    root: Path,
    partition_col: str,
    *,
    resolve: bool = True,
) -> list[Partition]:
    """Partition directories under *root*, sorted by period start.

    The period comes from each directory's own value, not from the dataset's
    configured granularity, so a lake part-migrated between granularities reads
    correctly throughout. Directories that do not parse as a period are skipped:
    they are stray artefacts, not data this dataset owns.
    """
    if resolve:
        root = _resolved_root(root)
    try:
        mtime_ns = os.stat(root).st_mtime_ns
    except FileNotFoundError:
        # A revision published only into the lake catalog has no directories;
        # its partitions are the dataset's own periods that hold rows.
        return _catalog_partitions(Path(root), partition_col)
    return list(_cached_partitions(str(root), partition_col, mtime_ns))


def _catalog_partitions(root: Path, partition_col: str) -> list[Partition]:
    from cnequity.query.catalog_read import catalog_partition_values, generation_identity

    identity = generation_identity(root)
    if identity is None:
        return []
    meta = root.parents[3]
    values = catalog_partition_values(_ConfigRoots(meta), *identity, column=partition_col)
    parts = [part for part in map(parse_partition, values or []) if part is not None]
    return sorted(parts, key=lambda p: p.start)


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


def uses_hive_partitions(
    root: Path,
    partition_col: str | None,
    *,
    resolve: bool = True,
) -> bool:
    if partition_col is None:
        return False
    if not root.exists():
        return False
    return bool(list_partitions(root, partition_col, resolve=resolve))


def loose_root_files(root: Path) -> list[Path]:
    """Parquet files directly under *root*'s committed revision, outside any partition.

    Only a generation directory can hold them: the lake catalog files every
    row of a partitioned dataset under its partition.
    """
    resolved = _resolved_root(root)
    return sorted(resolved.glob("*.parquet")) if resolved.is_dir() else []


def root_parquet_files(root: Path, *, resolve: bool = True) -> list[Path]:
    """Every parquet file of *root*'s committed revision, one only the lake catalog holds included.

    A revision published into the catalog names a generation directory that
    is never created, so walking it finds nothing; its files are the
    catalog's.
    """
    if resolve:
        root = _resolved_root(root)
    root = Path(root)
    if root.is_dir():
        return sorted(root.rglob("*.parquet"))
    from cnequity.query.catalog_read import generation_identity, published_files

    identity = generation_identity(root)
    if identity is None:
        return []
    found = published_files(_ConfigRoots(root.parents[3]), *identity)
    return [] if found is None else sorted(Path(path) for path in found[0])


def partition_files_in_range(
    root: Path,
    partition_col: str,
    *,
    start: date | None = None,
    end: date | None = None,
    resolve: bool = True,
) -> list[Path]:
    """Parquet files relevant to ``[start, end]`` in mixed layouts.

    Root-level files have no directory period to prune, so keep them whenever
    partition directories coexist. The column filter applied by
    :func:`scan_parquet_root` removes out-of-range rows afterward. Dropping
    these loose files would make a partially migrated lake return incomplete
    history only for ranged queries, while an unbounded query still appeared
    correct.
    """
    if resolve:
        root = _resolved_root(root)
    if not root.is_dir():
        # A revision only the lake catalog holds: its files sit in folders
        # named by their partition's value.
        out = []
        for path in root_parquet_files(root, resolve=False):
            part = parse_partition(path.parent.name)
            if part is None or part.overlaps(start, end):
                out.append(path)
        return out
    files = sorted(root.glob("*.parquet"))
    for part in list_partitions(root, partition_col, resolve=False):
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


def scan_parquet_root(
    root: Path,
    *,
    partition_col: str | None = None,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    hive: bool | None = None,
    traded_only: bool = False,
    dataset: str | None = None,
    meta_root: Path | None = None,
    revision: int | str | None = None,
    committed: bool = True,
    canonical: str | None = None,
) -> pl.LazyFrame:
    """A lazy scan of *root*'s rows, filtered by partition range and symbols.

    With *canonical* set to a dataset name, the rows are that dataset's
    canonical rows: one per primary key. The key collapse is skipped when the
    lake catalog records that the scanned revision already has unique keys.
    """
    # Resolve once at scan construction.  A LazyFrame may be collected after a
    # concurrent compact publishes another revision; retaining this concrete
    # generation path makes the whole query internally consistent.
    logical_dataset = dataset or root.name
    current = committed and revision is None
    if committed:
        root = _resolved_root(
            root,
            dataset=dataset,
            meta_root=meta_root,
            revision=revision,
        )
    else:
        refuse_lake_folder_read(root)
    if not dataset_has_parquet(
        root,
        # ``root`` has already been resolved above.  Resolving the concrete
        # generation a second time loses the inferred meta root (its parent is
        # ``meta/revisions/data/<dataset>``) and can incorrectly fall back to
        # the deleted mutable path in direct scanner callers.
        committed=False,
    ):
        msg = f"no parquet data under {root}"
        raise FileNotFoundError(msg)

    lf, unique_keys = _scan_catalog_files(root, config_root=meta_root)
    if lf is not None:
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
    if _current_from_catalog_only(root, meta_root=meta_root, current=current):
        raise FileNotFoundError(f"the lake catalog does not hold the current revision under {root}")

    partitioned = uses_hive_partitions(root, partition_col, resolve=False)
    use_hive = (
        (partitioned and _all_day_partitions(root, partition_col, resolve=False))
        if hive is None
        else hive
    )

    lf: pl.LazyFrame | None = None
    if partitioned and partition_col and (start is not None or end is not None):
        # Directory-level pruning: skip whole periods before touching a footer.
        files = partition_files_in_range(
            root,
            partition_col,
            start=start,
            end=end,
            resolve=False,
        )
        if not files:
            # Window is outside the lake's coverage — return an empty frame with
            # the real schema rather than raising, so callers can filter freely.
            all_files = partition_files_in_range(root, partition_col, resolve=False)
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
            files = partition_files_in_range(root, partition_col, resolve=False)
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


def _scan_catalog_files(
    root: Path, *, config_root: Path | None
) -> tuple[pl.LazyFrame | None, bool]:
    """Scan the lake catalog's files for this generation, when the catalog holds it.

    Returned with whether the catalog records one row per key for that revision.

    The catalog's files carry exactly the generation's rows (checked by the
    sync and by ``Catalog.data_files``), sorted by key, so a filtered scan
    skips row groups the generation's per-partition files could not.
    """
    from cnequity.query.catalog_read import generation_identity, published_files, published_table

    identity = generation_identity(Path(root))
    meta = Path(config_root) if config_root is not None else None
    if identity is None:
        return None, False
    if meta is None:
        # ``<data>/meta/revisions/data/<dataset>/<revision>``
        meta = Path(root).parents[3]
    roots = _ConfigRoots(meta)
    found = published_files(roots, *identity)
    if found is None:
        return None, False
    files, schema = found
    table = published_table(roots, *identity)
    return pl.scan_parquet(
        files,
        schema=schema,
        hive_partitioning=False,
        missing_columns="insert",
        extra_columns="ignore",
    ), table is not None and table.unique_keys


class _ConfigRoots:
    """The roots the catalog reader needs, derived from a metadata root."""

    def __init__(self, meta_root: Path):
        self.meta_root = meta_root
        self.data_root = meta_root.parent
        self.curated_root = self.data_root / "curated"
        self.derived_root = self.data_root / "derived"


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


def collect_parquet_root(
    root: Path,
    *,
    partition_col: str | None = None,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    hive: bool | None = None,
    traded_only: bool = False,
    dataset: str | None = None,
    meta_root: Path | None = None,
    revision: int | str | None = None,
    committed: bool = True,
) -> pl.DataFrame:
    return scan_parquet_root(
        root,
        partition_col=partition_col,
        start=start,
        end=end,
        symbols=symbols,
        hive=hive,
        traded_only=traded_only,
        dataset=dataset,
        meta_root=meta_root,
        revision=revision,
        committed=committed,
    ).collect()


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


def _dataset_root(
    config, dataset: str, revision: int | str | None, context
) -> tuple[Path, int | str | None, bool]:
    """Where a scan of *dataset* starts, the revision it reads, and whether to resolve it.

    Kept in one place so the way a revision is named can change behind
    :func:`scan_dataset` and :func:`has_dataset` without touching their callers.
    """
    from cnequity.storage.locator import logical_root
    from cnequity.storage.revisions import UNPUBLISHED, is_lake_meta

    root = logical_root(config, dataset)
    if context is None:
        return root, revision, True
    if revision is not None:
        raise ValueError("pass a revision or a read context, not both")
    # A missing dependency is a programming error, never permission to
    # fall back to a newer revision halfway through a composed read.
    pinned = context.revisions[dataset]
    if pinned is not None:
        return root, pinned, True
    # Nothing was published when the context was captured: on a lake that
    # stays so for this read; a folder without a catalog is read as it is.
    return (root / UNPUBLISHED if is_lake_meta(config.meta_root) else root), None, False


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
    mean what they mean in :func:`scan_parquet_root`. Raises
    ``FileNotFoundError`` when the lake holds no rows of it.
    """
    root, revision, committed = _dataset_root(config, dataset, revision, context)
    return scan_parquet_root(
        root,
        partition_col=partition_col,
        start=start,
        end=end,
        symbols=symbols,
        hive=hive,
        traded_only=traded_only,
        dataset=dataset,
        meta_root=config.meta_root,
        revision=revision,
        committed=committed,
        canonical=canonical,
    )


def has_dataset(config, dataset: str, *, revision: int | str | None = None, context=None) -> bool:
    """Whether *config*'s lake holds rows of *dataset* (at *revision*, or as *context* pinned it)."""
    root, revision, committed = _dataset_root(config, dataset, revision, context)
    return dataset_has_parquet(
        root,
        dataset=dataset,
        meta_root=config.meta_root,
        revision=revision,
        committed=committed,
    )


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
    return list_partitions(folder, partition_col, resolve=False)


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
                return partition_files_in_range(folder, column, start=start, end=end, resolve=False)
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
