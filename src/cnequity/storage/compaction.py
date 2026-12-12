"""Merge a dataset's small, settled partition files into files of about 64 MB.

Writers lay a partition's rows out in files of their own: one file per day or
month, so a whole table is often thousands of files of a few hundred
kilobytes. A read that crosses many partitions then pays a footer and a
planning step per file. This merges runs of adjacent settled partitions into
one file each and publishes them as a revision that holds the same rows:
the core refuses the commit unless the merged files give the row digest of
the files they replace.

A merged file is not laid out by partition, which the rest of the lake
already handles: a reader prunes it by the catalog's per-file statistics,
and a later write to one of its partitions splits it back into per-partition
files (``lake_write.Checkout``). Recent partitions are left alone, so the
daily run does not split what was just merged.
"""

from __future__ import annotations

import shutil
import uuid
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from cnequity.config import Config
from cnequity.domain.datasets import DATASETS, granularity_for_dataset
from cnequity.meta_layout import lake_dir
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core.catalog import Catalog, quote_identifier, quote_literal
from equitylake_core.partitions import parse_partition

#: The size a merged file is filled to (R7: 32 and 64 MB read alike, 256 MB is slower).
TARGET_BYTES = 64 * 2**20
#: A partition whose period ended within this many days is still being written.
SETTLED_AFTER_DAYS = 35
#: A run of files is merged once it holds this much, or this many files.
MIN_GROUP_BYTES = TARGET_BYTES // 2
MIN_GROUP_FILES = 32
#: Merged files go in this folder of the table, named ``merged-<id>.parquet``.
MERGED_FOLDER = "merged"
MERGED_PREFIX = "merged-"


@dataclass
class Unit:
    """The files that move together: one partition's files, or one merged file."""

    low: date
    high: date
    files: list[str]
    bytes: int
    merged: bool


@dataclass
class Group:
    units: list[Unit] = field(default_factory=list)

    @property
    def files(self) -> list[str]:
        return [path for unit in self.units for path in unit.files]

    @property
    def bytes(self) -> int:
        return sum(unit.bytes for unit in self.units)


@dataclass
class Plan:
    dataset: str
    groups: list[Group]
    files: int
    #: Why nothing can be merged, when that is so for a reason other than size.
    skipped: str | None = None

    def summary(self) -> dict:
        return {
            "dataset": self.dataset,
            "files": self.files,
            "groups": len(self.groups),
            "files_merged": sum(len(group.files) for group in self.groups),
            "bytes_merged": sum(group.bytes for group in self.groups),
            "skipped": self.skipped,
        }


def _units(catalog: Catalog, dataset: str) -> tuple[list[Unit], int] | str:
    """The dataset's files as units, with the file count; a reason when it cannot be merged."""
    from cnequity.storage.lake_write import _LAID_OUT
    from cnequity.storage.published import _as_date
    from equitylake_core.partitions import partition_value

    spec = DATASETS[dataset]
    column = spec.partition_col
    if not column:
        return "not partitioned"
    stats = catalog.file_stats(dataset, column)
    if stats is None:
        return "not file-complete"
    table = catalog.table_dir(dataset)
    granularity = granularity_for_dataset(dataset)
    by_label: dict[str, Unit] = {}
    units: list[Unit] = []
    for item in stats:
        path = Path(item.path)
        parts = path.relative_to(table).parts if table in path.parents else ()
        folder = parts[0] if len(parts) == 2 else None
        if folder == MERGED_FOLDER and path.name.startswith(MERGED_PREFIX):
            low = _as_date(item.low, upper=False)
            high = _as_date(item.high, upper=True)
            if low is None or high is None:
                return f"no statistics for {path.name}"
            units.append(Unit(low, high, [item.path], item.bytes, True))
            continue
        period = parse_partition(folder) if folder else None
        if (
            folder is None
            or period is None
            or not _LAID_OUT.match(path.name)
            or partition_value(period.start, granularity) != folder
        ):
            # Written by the catalog itself: its rows may span partitions.
            return f"a file outside the partition layout: {item.path}"
        unit = by_label.get(folder)
        if unit is None:
            unit = by_label[folder] = Unit(period.start, period.end, [], 0, False)
            units.append(unit)
        unit.files.append(item.path)
        unit.bytes += item.bytes
    units.sort(key=lambda unit: unit.low)
    for before, after in zip(units, units[1:], strict=False):
        if before.high >= after.low:
            return f"files overlap around {after.low}"
    return units, len(stats)


def plan_dataset(
    catalog: Catalog,
    dataset: str,
    *,
    today: date,
    target: int = TARGET_BYTES,
) -> Plan:
    """Which runs of *dataset*'s settled files to merge, in date order."""
    found = _units(catalog, dataset) if catalog.has_table(dataset) else "no table"
    if isinstance(found, str):
        return Plan(dataset, [], 0, skipped=found)
    units, files = found
    settled = today - timedelta(days=SETTLED_AFTER_DAYS)
    groups: list[Group] = []
    current = Group()

    def close() -> None:
        nonlocal current
        if len(current.files) > 1 and (
            current.bytes >= MIN_GROUP_BYTES or len(current.files) >= MIN_GROUP_FILES
        ):
            groups.append(current)
        current = Group()

    for unit in units:
        if unit.high >= settled:
            close()
            continue
        if unit.bytes >= target // 4:
            # Big enough to stand alone: merged only within itself, when a
            # run of writes left it in several files. One merged file is
            # left as it is: merging it again would rewrite it to gain little.
            close()
            if len(unit.files) > 1:
                groups.append(Group([unit]))
            continue
        if current.units and current.bytes + unit.bytes > target:
            close()
        current.units.append(unit)
    close()
    return Plan(dataset, groups, files)


def _range_predicate(
    dataset: str, partition_col: str, column_type: str, low: date, high: date
) -> str:
    """SQL selecting the rows whose partition value falls in [*low*, *high*]."""
    column = quote_identifier(partition_col)
    if column_type.startswith(("DATE", "TIMESTAMP")):
        return (
            f"CAST({column} AS DATE) BETWEEN CAST({quote_literal(low.isoformat())} AS DATE) "
            f"AND CAST({quote_literal(high.isoformat())} AS DATE)"
        )
    if column_type == "VARCHAR" and granularity_for_dataset(dataset) == "quarter":

        def label(day: date) -> str:
            return f"{day.year}Q{(day.month - 1) // 3 + 1}"

        return f"{column} BETWEEN {quote_literal(label(low))} AND {quote_literal(label(high))}"
    raise ValueError(f"{dataset}: no range predicate for a {column_type} partition column")


def _chunks(files: list[str], sizes: dict[str, int], size: int) -> list[list[str]]:
    """*files* in order, cut into runs of about *size* bytes each."""
    chunks: list[list[str]] = [[]]
    held = 0
    for path in files:
        if chunks[-1] and held + sizes[path] > size:
            chunks.append([])
            held = 0
        chunks[-1].append(path)
        held += sizes[path]
    return chunks


def _write_merged(
    catalog: Catalog, dataset: str, files: list[str], folder: Path, size: int
) -> list[Path]:
    """Write *files*' rows into *folder*, in the files' order, in files of about *size* bytes.

    Written by Polars, as the lake's writers write: DuckDB's writer
    dictionary-encodes floating-point columns, and the same minute bars come
    out 14% larger.
    """
    import polars as pl

    schema = catalog.relation(f"SELECT * FROM {quote_identifier(dataset)} LIMIT 0").pl().schema
    sizes = {path: Path(path).stat().st_size for path in files}
    folder.mkdir(parents=True, exist_ok=True)
    merged = []
    for chunk in _chunks(files, sizes, size):
        target = folder / f"{MERGED_PREFIX}{uuid.uuid4().hex}.parquet"
        pl.scan_parquet(
            chunk,
            schema=schema,
            hive_partitioning=False,
            missing_columns="insert",
            extra_columns="ignore",
        ).sink_parquet(target, compression="zstd", maintain_order=True)
        merged.append(target)
    return merged


def compact_dataset(
    config: Config,
    dataset: str,
    *,
    apply: bool,
    today: date | None = None,
    run_id: str | None = None,
) -> dict:
    """Plan, and with *apply* publish, the merge of *dataset*'s small settled files."""
    from cnequity.domain.market_time import shanghai_today
    from cnequity.storage.lake_write import _core_lake
    from cnequity.storage.revisions import STORAGE_CATALOG, RevisionStore
    from equitylake_core.lake import PartitionFiles
    from equitylake_core.lock import lake_mutation_lock, lake_read

    today = today or shanghai_today()
    root = lake_root(config)
    with lake_read(root), Catalog(root, read_only=True) as catalog:
        plan = plan_dataset(catalog, dataset, today=today)
        report = plan.summary()
        if not apply or not plan.groups:
            return report
        store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
        records = store._catalog_records()
        current = None if records is None else records.current.get(dataset)
        if current is None or current.schema_version is None or not current.contract_fingerprint:
            return {**report, "skipped": "no published revision"}
        # What a receipt carries from one revision to the next (lake_write).
        metadata = {
            key: current.metadata[key]
            for key in DATASETS[dataset].carried_receipt_metadata
            if key in current.metadata
        }
        metadata.update(storage=STORAGE_CATALOG, reason="compaction")
        partition_col = DATASETS[dataset].partition_col
        assert partition_col  # a plan with groups is of a partitioned dataset
        column_type = catalog.column_types(dataset)[partition_col]
        run_id = run_id or f"compact-{dataset}-{uuid.uuid4().hex[:8]}"
        staging = Path(config.staging_root) / "_compaction" / run_id
        parts = []
        try:
            for group in plan.groups:
                merged = _write_merged(
                    catalog, dataset, group.files, staging / MERGED_FOLDER, TARGET_BYTES
                )
                low, high = group.units[0].low, group.units[-1].high
                parts.append(
                    PartitionFiles(
                        label=f"{partition_col}={low.isoformat()}",
                        where=_range_predicate(dataset, partition_col, column_type, low, high),
                        folder=MERGED_FOLDER,
                        add=tuple(merged),
                        remove=tuple(group.files),
                    )
                )
            with lake_mutation_lock(lake_dir(config.meta_root), blocking=True):
                with _core_lake(config).write(run_id) as write:
                    write.swap_partitions(
                        dataset,
                        parts,
                        base=current.revision_id,
                        files_root=staging,
                        partition_column=partition_col,
                        metadata={
                            **metadata,
                            "merged_files": report["files_merged"],
                            "into_files": sum(len(part.add) for part in parts),
                        },
                        unpartition=True,
                        name=lambda source: source.name,
                        schema_version=current.schema_version,
                        contract_fingerprint=current.contract_fingerprint,
                        rows_unchanged=True,
                    )
                    commit = write.commit(message=f"compact {dataset}")
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    revision = (commit.revisions if commit else {}).get(dataset, {})
    return {**report, "revision": revision.get("revision"), "applied": commit is not None}


def compactable_datasets() -> list[str]:
    """Every partitioned dataset, in name order."""
    return sorted(name for name, spec in DATASETS.items() if spec.partition_col)
