"""The lake catalog's key checks, retention, export and archived revisions.

The record tables themselves (each dataset's current revision, every
revision's snapshot, where retention moved a kept revision's reads) are the
core's: ``equitylake_core.records``.
"""

from __future__ import annotations

from contextlib import ExitStack, nullcontext
from dataclasses import dataclass
from pathlib import Path

from cnequity.config.resources import resources_for
from cnequity.config.retention import revision_keep, revision_keep_days
from cnequity.domain.datasets import DATASETS
from cnequity.domain.schemas import PRIMARY_KEYS
from cnequity.meta_layout import LAKE_DIR, lake_dir
from cnequity.storage.revisions import RevisionStore
from equitylake_core.catalog import (
    ALIAS,
    KNOWN_METADATA_FORMATS,
    METADATA,
    Catalog,
    quote_identifier,
    quote_literal,
)
from equitylake_core.lock import LockTimeout, lake_files, lake_read
from equitylake_core.records import (
    READS_TABLE,
    current_revision_id,
    read_overrides,
    revision_snapshots,
)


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


def catalog_is_current(config, catalog: Catalog, dataset: str) -> bool:
    """True when the catalog table holds exactly the lake's current revision of *dataset*."""
    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root, create=False)
    pointer = store.current_pointer(dataset)
    return pointer is not None and current_revision_id(catalog, dataset) == str(
        pointer.get("revision_id", "")
    )


# --- export -------------------------------------------------------------------------


class ExportRefused(RuntimeError):
    """The dataset cannot be exported as asked; nothing was written."""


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

#: Files an expired snapshot no longer needs are deleted only after this long, so
#: a read that started before the expiry finishes on files that still exist.
FILE_GRACE_HOURS = 24


@dataclass(frozen=True)
class RetentionResult:
    snapshots_kept: int
    snapshots_expired: int
    files_deleted: int
    applied: bool
    active_readers: bool = False
    #: Bytes of data files no kept snapshot uses; deleted once past the grace.
    #: ``None`` where the catalog's layout is not one this code reads.
    bytes_freed: int | None = None


@dataclass(frozen=True)
class RetentionPlan:
    #: Snapshots that stay: the latest and one per group of kept revisions.
    keep: set[int]
    #: (dataset, revision_id) -> (snapshot, unique_keys) for each kept
    #: revision now read from a snapshot other than the one it was recorded at.
    reads: dict[tuple[str, str], tuple[int, bool]]
    #: Every snapshot the catalog has now, with its time (epoch seconds).
    snapshots: dict[int, float]


_NEVER = 1 << 62


def _table_changes(catalog: Catalog) -> dict[str, list[int]] | None:
    """Snapshots that changed each table, by table name; ``None`` without a known layout.

    The catalog keeps this log for expired snapshots too, so it says whether
    a table stayed the same between two snapshots even when the ones in
    between are gone. Every kind of change counts, a file rewrite included:
    keeping one snapshot more is the only cost of counting too much.
    """
    import re

    if catalog.metadata_format() not in KNOWN_METADATA_FORMATS:
        return None
    names: dict[int, str] = {
        int(table_id): name
        for table_id, name in catalog.execute(
            f"SELECT table_id, table_name FROM {METADATA}.ducklake_table"
        ).fetchall()
    }
    changed: dict[str, set[int]] = {}
    for snapshot, made in catalog.execute(
        f"SELECT snapshot_id, changes_made FROM {METADATA}.ducklake_snapshot_changes"
    ).fetchall():
        for table_id in re.findall(r"[a-z_]+:(\d+)", made or ""):
            name = names.get(int(table_id))
            if name is not None:
                changed.setdefault(name, set()).add(int(snapshot))
    return {name: sorted(snapshots) for name, snapshots in changed.items()}


def plan_retention(
    catalog: Catalog,
    *,
    keep: int,
    held: set[str] = frozenset(),
    keep_days: int = 0,
    now: float | None = None,
) -> RetentionPlan:
    """Which snapshots retention keeps, and where each kept revision is read from.

    A revision is kept when it is one of its dataset's ``keep`` newest and was
    current at some time in the last ``keep_days`` days (0: at any time), or
    when a hold protects it (``held`` are ``revision/<dataset>/<revision_id>``).

    A snapshot is lake-wide: keeping one keeps every table's files as of it.
    So a kept revision is not tied to the snapshot it was recorded at. Its
    rows stay the same from that snapshot until the next change to its table,
    and any snapshot in between serves it. One snapshot is chosen for as many
    kept revisions as it can serve, the latest such: an old snapshot kept for
    a dataset that rarely changes would keep every other table's replaced
    files with it. Without the catalog's change log, each revision is read
    from its recorded snapshot only.
    """
    import time

    snapshots = {
        int(snapshot): float(stamp)
        for snapshot, stamp in catalog.execute(
            f"SELECT snapshot_id, epoch(snapshot_time) FROM ducklake_snapshots('{ALIAS}')"
        ).fetchall()
    }
    live = sorted(snapshots)
    latest = live[-1]
    now = time.time() if now is None else now
    changes = _table_changes(catalog)

    recorded: dict[tuple[str, str], tuple[int, bool]] = {}
    for dataset, revision_id, snapshot, flag in revision_snapshots(catalog):
        key = (dataset, revision_id)
        if key not in recorded or snapshot > recorded[key][0]:
            recorded[key] = (snapshot, flag)

    def end_of(dataset: str, start: int) -> int:
        """The first snapshot after *start* that changed *dataset*'s table."""
        if changes is None:
            return start + 1
        from bisect import bisect_right

        changed = changes.get(dataset, [])
        at = bisect_right(changed, start)
        return changed[at] if at < len(changed) else _NEVER

    def time_of(snapshot: int) -> float:
        """When *snapshot* was taken, or if it expired, an upper bound: the next one kept."""
        from bisect import bisect_left

        if snapshot in snapshots:
            return snapshots[snapshot]
        at = bisect_left(live, snapshot)
        return snapshots[live[at]] if at < len(live) else now

    by_dataset: dict[str, list[tuple[int, str, bool]]] = {}
    for (dataset, revision_id), (snapshot, flag) in recorded.items():
        by_dataset.setdefault(dataset, []).append((snapshot, revision_id, flag))
    cutoff = now - keep_days * 86400 if keep_days else None
    wanted: list[tuple[int, int, str, str, bool]] = []
    for dataset, revisions in by_dataset.items():
        for rank, (start, revision_id, flag) in enumerate(sorted(revisions, reverse=True)):
            end = end_of(dataset, start)
            recent = rank < keep and (cutoff is None or end == _NEVER or time_of(end) >= cutoff)
            if recent or f"revision/{dataset}/{revision_id}" in held:
                wanted.append((end, start, dataset, revision_id, flag))

    from bisect import bisect_left

    chosen = {latest}
    reads: dict[tuple[str, str], tuple[int, bool]] = {}
    for end, start, dataset, revision_id, flag in sorted(wanted):
        # The latest live snapshot in [start, end): the greedy choice for
        # covering intervals with the fewest points, and the newest files.
        at = bisect_left(live, min(end, latest + 1)) - 1
        if at < 0 or live[at] < start:
            continue  # Nothing left to read it from.
        taken = [s for s in chosen if start <= s < end]
        snapshot = max(taken) if taken else live[at]
        chosen.add(snapshot)
        if snapshot != start:
            reads[(dataset, revision_id)] = (snapshot, flag)
    return RetentionPlan(chosen, reads, snapshots)


def _bytes_freed(catalog: Catalog, keep: set[int]) -> int | None:
    """Bytes of the data files that no snapshot in *keep* uses."""
    if catalog.metadata_format() not in KNOWN_METADATA_FORMATS:
        return None
    rows = catalog.execute(
        f"SELECT begin_snapshot, end_snapshot, file_size_bytes FROM {METADATA}.ducklake_data_file "
        "WHERE end_snapshot IS NOT NULL"
    ).fetchall()
    kept = sorted(keep)
    from bisect import bisect_left

    freed = 0
    for begin, end, size in rows:
        at = bisect_left(kept, int(begin))
        if at == len(kept) or kept[at] >= int(end):
            freed += int(size or 0)
    return freed


def _write_reads(catalog: Catalog, reads: dict[tuple[str, str], tuple[int, bool]]) -> None:
    """Replace :data:`READS_TABLE` with *reads*, in one snapshot."""
    if not catalog.has_table(READS_TABLE):
        catalog.execute(
            f"CREATE TABLE {READS_TABLE} "
            "(dataset VARCHAR, revision_id VARCHAR, snapshot BIGINT, unique_keys BOOLEAN)"
        )
    catalog.keep_rows_inline(READS_TABLE)
    if read_overrides(catalog) == reads:
        return
    with catalog.transaction(message="retention: read kept revisions from kept snapshots"):
        catalog.execute(f"DELETE FROM {READS_TABLE}")
        for (dataset, revision_id), (snapshot, flag) in sorted(reads.items()):
            catalog.execute(
                f"INSERT INTO {READS_TABLE} VALUES (?, ?, ?, ?)",
                [dataset, revision_id, snapshot, flag],
            )


def apply_retention(
    catalog: Catalog,
    *,
    keep: int,
    held: set[str] = frozenset(),
    keep_days: int = 0,
    apply: bool = False,
    grace_hours: int = FILE_GRACE_HOURS,
) -> RetentionResult:
    """Expire every snapshot :func:`plan_retention` does not keep, then delete their files.

    Before anything expires, each kept revision's reads move to the snapshot
    kept for it, in a commit of their own. Files are deleted only once they
    have waited ``grace_hours`` since the snapshot that last used them
    expired. Without *apply* nothing changes.

    The DuckLake maintenance functions apply only as ``CALL``; inside a
    ``SELECT`` they report what they would do and change nothing. Their result
    rows carry timestamps with a time zone, which DuckDB hands to Python only
    through ``pytz`` (not a dependency), so the rows are dropped unread and the
    effect is counted from the files in the lake before and after.
    """
    keep = revision_keep(None, keep)
    keep_days = revision_keep_days(None, keep_days)
    if keep == 0:
        every = int(
            catalog.execute(f"SELECT count(*) FROM ducklake_snapshots('{ALIAS}')").fetchone()[0]
        )
        return RetentionResult(every, 0, 0, False)
    plan = plan_retention(catalog, keep=keep, held=held, keep_days=keep_days)
    every = set(plan.snapshots)
    expire = sorted(every - plan.keep)
    freed = _bytes_freed(catalog, plan.keep)
    if not apply:
        return RetentionResult(len(every & plan.keep), len(expire), 0, False, bytes_freed=freed)
    if catalog.borrows_data:
        raise RuntimeError("a copy of a lake's catalog never deletes the lake's files")
    with ExitStack() as locks:
        try:
            locks.enter_context(lake_files(catalog.root, shared=False, timeout=0))
        except LockTimeout:
            return RetentionResult(len(every), 0, 0, False, active_readers=True)
        _write_reads(catalog, plan.reads)
        _expired_count, locked_any = catalog.expire_snapshots(expire)
        remaining = {
            int(row[0])
            for row in catalog.execute(
                f"SELECT snapshot_id FROM ducklake_snapshots('{ALIAS}')"
            ).fetchall()
        }
        files_deleted = catalog.cleanup_old_files(grace_hours=grace_hours)
    return RetentionResult(
        len(remaining),
        len(every - remaining),
        files_deleted,
        True,
        locked_any,
        freed,
    )


def delete_orphans(catalog: Catalog, *, grace_hours: int = FILE_GRACE_HOURS) -> int:
    """Delete data files no snapshot registers, once older than *grace_hours*; returns how many.

    A write places its files in the lake before the transaction that
    registers them, and a rehearsal places them for a copy of the catalog
    only. A process that dies in between leaves them behind, registered
    nowhere. The age is the file's modification time, which a hard-linked
    file shares with its source: a file linked from a generation keeps that
    generation's age. A commit places its files under the lake lock, which
    the caller holds; a rehearsal places them without it, but only files the
    run itself just wrote, younger than any grace. The caller runs this only
    on a lake that has switched to its catalog: before that, the migration
    places generation files without the lock.
    """
    return catalog.delete_orphaned_files(grace_hours=grace_hours)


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
    from equitylake_core.lock import lake_mutation_lock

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
