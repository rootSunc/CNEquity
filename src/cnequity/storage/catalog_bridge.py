"""The lake catalog's key checks, retention, export and archived revisions.

The record tables themselves (each dataset's current revision, every
revision's snapshot, where retention moved a kept revision's reads) are the
core's: ``equitylake_core.records``.
"""

from __future__ import annotations

from contextlib import ExitStack, nullcontext
from pathlib import Path

from cnequity.config.resources import resources_for
from cnequity.config.retention import revision_keep, revision_keep_days
from cnequity.domain.datasets import DATASETS
from cnequity.domain.schemas import PRIMARY_KEYS
from cnequity.meta_layout import LAKE_DIR, lake_dir
from cnequity.storage.revisions import RevisionStore
from equitylake_core.catalog import (
    Catalog,
    quote_identifier,
    quote_literal,
)
from equitylake_core.lock import LockTimeout, lake_files, lake_mutation_lock, lake_read
from equitylake_core.records import (
    current_revision_id,
)
from equitylake_core.retention import FILE_GRACE_HOURS, apply_retention, delete_orphans


def lake_root(config) -> Path:
    return Path(config.data_root) / LAKE_DIR


# --- record tables ------------------------------------------------------------------


# A whole-table key check groups every row; past this size it does not fit in
# memory, and the table is checked one partition at a time instead.
WHOLE_TABLE_CHECK_MAX_ROWS = 100_000_000


def _has_duplicate_keys(catalog: Catalog, dataset: str, where: str | None = None) -> bool:
    keys = ", ".join(quote_identifier(key) for key in PRIMARY_KEYS[dataset])
    scope = f" WHERE {where}" if where else ""
    return (
        catalog.execute(
            f"SELECT 1 FROM {quote_identifier(dataset)}{scope} "
            f"GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
        ).fetchone()
        is not None
    )


def files_have_duplicate_keys(catalog: Catalog, dataset: str, files: list[str]) -> bool:
    """Whether the data files *files* hold two rows with one primary key."""
    if not files:
        return False
    keys = ", ".join(quote_identifier(key) for key in PRIMARY_KEYS[dataset])
    listed = ", ".join(quote_literal(path) for path in files)
    return (
        catalog.execute(
            f"SELECT 1 FROM read_parquet([{listed}], union_by_name => true, "
            f"hive_partitioning => false) GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
        ).fetchone()
        is not None
    )


def _partition_key_column(catalog: Catalog, dataset: str) -> str | None:
    """The date partition column, when it is part of the key: partitions then cannot share a key."""
    column = DATASETS[dataset].partition_col
    if not column or column not in PRIMARY_KEYS.get(dataset, ()):
        return None
    types = {
        row[0]: row[1]
        for row in catalog.execute(f"DESCRIBE {quote_identifier(dataset)}").fetchall()
    }
    return column if types.get(column, "").startswith(("DATE", "TIMESTAMP")) else None


def _table_keys_unique(catalog: Catalog, dataset: str) -> bool:
    """One row per primary key in the whole table. PIT datasets keep vintages, so never."""
    keys = PRIMARY_KEYS.get(dataset) or []
    table = quote_identifier(dataset)
    columns = {row[0] for row in catalog.execute(f"DESCRIBE {table}").fetchall()}
    if DATASETS[dataset].pit or not keys or not set(keys) <= columns:
        return False
    rows = catalog.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    if rows <= WHOLE_TABLE_CHECK_MAX_ROWS:
        return not _has_duplicate_keys(catalog, dataset)
    column = _partition_key_column(catalog, dataset)
    if column is None:
        return False
    name = quote_identifier(column)
    months = catalog.execute(f"SELECT DISTINCT year({name}), month({name}) FROM {table}").fetchall()
    return not any(
        _has_duplicate_keys(catalog, dataset, f"year({name}) = {year} AND month({name}) = {month}")
        for year, month in months
        if year is not None
    )


def _partition_of(relative: str) -> str | None:
    head = relative.split("/", 1)[0]
    return head if "=" in head and "/" in relative else None


def _partition_predicate(column: str, column_type: str, granularity: str, value: str) -> str | None:
    """SQL selecting the rows that live in partition directory ``<column>=<value>``."""
    name, literal = quote_identifier(column), quote_literal(value)
    if column_type.startswith(("DATE", "TIMESTAMP")):
        if granularity == "day":
            return f"CAST({name} AS DATE) = CAST({literal} AS DATE)"
        if granularity == "month":
            return f"strftime({name}, '%Y-%m') = {literal}"
        if granularity == "year":
            return f"strftime({name}, '%Y') = {literal}"
        if granularity == "quarter":
            return f"(year({name})::VARCHAR || 'Q' || quarter({name})::VARCHAR) = {literal}"
        return None
    if column_type == "VARCHAR" and granularity == "quarter":
        return f"{name} = {literal}"
    return None


def _published_pointer(config, dataset: str):
    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root, create=False)
    return store.current_pointer(dataset)


def catalog_is_current(config, catalog: Catalog, dataset: str) -> bool:
    """True when the catalog table holds exactly the lake's current revision of *dataset*."""
    pointer = _published_pointer(config, dataset)
    return pointer is not None and current_revision_id(catalog, dataset) == str(
        pointer.get("revision_id", "")
    )


# --- export -------------------------------------------------------------------------


class ExportRefused(RuntimeError):
    """The dataset cannot be exported as asked; nothing was written."""


class NothingPublished(ExportRefused):
    """The lake has no published revision of the dataset: there is nothing to export yet."""


def export_dataset(
    config, dataset: str, destination: Path, *, start=None, end=None
) -> dict[str, object]:
    """Export *dataset*'s published rows to plain Parquet under ``destination/<dataset>``.

    Only a dataset whose published revision the catalog holds is exported, so
    the files are what readers of the lake see. *start* and *end* (dates,
    inclusive) select rows by the dataset's partition column.
    """
    from equitylake_core.catalog import CATALOG_FILE

    if dataset not in DATASETS:
        raise ExportRefused(f"unknown dataset: {dataset}")
    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        raise ExportRefused("this lake has no lake catalog")
    target = Path(destination) / dataset
    if target.exists() and any(target.iterdir()):
        raise ExportRefused(f"{target} is not empty")
    with (
        lake_read(root),
        Catalog(root, read_only=True, **resources_for(config, "export").options()) as catalog,
        catalog.transaction(),
    ):
        if not catalog_is_current(config, catalog, dataset):
            if _published_pointer(config, dataset) is None:
                raise NothingPublished(f"this lake has no published {dataset}")
            raise ExportRefused(
                f"the lake catalog does not hold the published revision of {dataset}; "
                "run cne upgrade --apply first"
            )
        types = {
            row[0]: row[1]
            for row in catalog.execute(f"DESCRIBE {quote_identifier(dataset)}").fetchall()
        }
        column = DATASETS[dataset].partition_col
        dated = bool(column) and types.get(column, "").startswith(("DATE", "TIMESTAMP"))
        clauses = []
        if start is not None or end is not None:
            if not dated:
                raise ExportRefused(f"{dataset} has no date column to select a range by")
            name = quote_identifier(column)
            if start is not None:
                clauses.append(f"CAST({name} AS DATE) >= DATE {quote_literal(str(start))}")
            if end is not None:
                clauses.append(f"CAST({name} AS DATE) <= DATE {quote_literal(str(end))}")
        revision_id = current_revision_id(catalog, dataset)
        # One snapshot for the revision identity, schema, count and copy.
        rows = catalog.export_parquet(
            dataset,
            target,
            partition_by=column if dated else None,
            where=" AND ".join(clauses) or None,
        )
        snapshot = catalog.snapshot()
    files = sorted(target.rglob("*.parquet"))
    return {
        "dataset": dataset,
        "rows": rows,
        "files": len(files),
        "bytes": sum(path.stat().st_size for path in files),
        "revision_id": revision_id,
        "snapshot": snapshot,
        "path": str(target),
    }


# --- retention ---------------------------------------------------------------------

# The mechanism is the core's (``equitylake_core.retention``);
# cnequity adds its config, its hold registry and its archived pre-0.25 revisions.


def catalog_retention(config, *, apply: bool, keep: int | None = None) -> dict | None:
    """Apply revision retention to the lake catalog; ``None`` for a lake without one.

    Keeps, of every dataset, the revisions among its ``keep`` (or
    ``[storage.retention].keep_generations``) newest that were current within
    ``[storage.retention].keep_days``, and every revision a lifecycle hold
    protects (see :func:`plan_retention`).
    """
    from cnequity.storage.lifecycle import LifecycleStore
    from equitylake_core.catalog import CATALOG_FILE

    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        return None
    keep = revision_keep(config, keep)
    from cnequity.storage.free_space import effective_keep_days

    # One day while the disk is low on space ([storage.free_space].warn_gb).
    keep_days = effective_keep_days(config, revision_keep_days(config))
    apply = apply and keep > 0

    orphans = 0
    # Expiring snapshots and deleting files change the lake: the whole of it
    # runs under the lake lock, as a writable catalog connection must.
    lock = lake_mutation_lock(lake_dir(config.meta_root), blocking=True) if apply else nullcontext()
    with lock:
        registry = LifecycleStore(config.meta_root).retention_registry() if keep else None
        held = set(registry["holds"]) if registry else set()
        with Catalog(
            root,
            read_only=not apply,
            **resources_for(config, "maintenance").options(scratch=root / "tmp"),
        ) as catalog:
            result = apply_retention(
                catalog, keep=keep, held=held, keep_days=keep_days, apply=apply
            )
            # An archived pre-0.25 revision exists only for its hold. Without
            # the hold registry (keep 0) nothing is known to be released.
            archives = (
                drop_released_archives(catalog, held=held, apply=apply)
                if registry is not None
                else []
            )
            switched = RevisionStore(
                config.meta_root, config.curated_root, config.derived_root, create=False
            ).publishes_to_catalog()
            if result.applied and switched:
                with ExitStack() as readers:
                    try:
                        readers.enter_context(lake_files(root, shared=False, timeout=0))
                    except LockTimeout:
                        pass  # A shared reader or rehearsal started after the expiry pass.
                    else:
                        orphans = delete_orphans(catalog)
    return {
        "keep_revisions": keep,
        "keep_days": keep_days,
        "snapshots_kept": result.snapshots_kept,
        "snapshots_expired": result.snapshots_expired,
        "bytes_freed": result.bytes_freed,
        "files_deleted": result.files_deleted,
        "orphans_deleted": orphans,
        "archives_dropped": archives,
        "applied": result.applied,
        "active_readers": result.active_readers,
        "file_grace_hours": FILE_GRACE_HOURS,
    }


#: Revisions from before 0.25.0 that a hold kept, each moved into a catalog table of its own.
ARCHIVE_TABLE = "_archived_revisions"


def archived_ids(root: Path) -> set[tuple[str, str]]:
    """``(dataset, revision id)`` of every archived revision of the lake at *root*."""
    from equitylake_core.catalog_cache import per_snapshot

    return set(
        per_snapshot(
            root,
            "archived revisions",
            lambda catalog: frozenset((d, r) for d, r, _ in archived_revisions(catalog)),
        )
    )


def archived_revisions(catalog: Catalog) -> list[tuple[str, str, str]]:
    """``(dataset, revision_id, table)`` of every revision archived into the catalog."""
    if not catalog.has_table(ARCHIVE_TABLE):
        return []
    return [
        (dataset, revision_id, table)
        for dataset, revision_id, table in catalog.execute(
            f"SELECT dataset, revision_id, table_name FROM {ARCHIVE_TABLE}"
        ).fetchall()
    ]


def archived_revision(catalog: Catalog, dataset: str, revision_id: str) -> str | None:
    """The table holding that archived revision, or ``None`` when it was not archived."""
    if not catalog.has_table(ARCHIVE_TABLE):
        return None
    row = catalog.execute(
        f"SELECT table_name FROM {ARCHIVE_TABLE} WHERE dataset = ? AND revision_id = ?",
        [dataset, revision_id],
    ).fetchone()
    return None if row is None else row[0]


def drop_released_archives(catalog: Catalog, *, held: set[str], apply: bool) -> list[str]:
    """Drop the archive tables of revisions no hold protects any more; returns them.

    Holds are named ``revision/<dataset>/<revision id>``. The files go with
    the catalog's own cleanup of dropped tables, after the grace period.
    """
    released = [
        (dataset, revision_id, table)
        for dataset, revision_id, table in archived_revisions(catalog)
        if f"revision/{dataset}/{revision_id}" not in held
    ]
    if apply and released:
        with catalog.transaction(message="drop archived revisions no hold protects"):
            for dataset, revision_id, table in released:
                catalog.execute(f"DROP TABLE {quote_identifier(table)}")
                catalog.execute(
                    f"DELETE FROM {ARCHIVE_TABLE} WHERE dataset = ? AND revision_id = ?",
                    [dataset, revision_id],
                )
    return [table for _, _, table in released]
