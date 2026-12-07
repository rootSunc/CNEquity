"""Retention: which snapshots a lake keeps, and deleting the files no kept one uses.

Every write leaves the files it replaced in place, so that a reader pinned to
an earlier snapshot can finish; without retention they pile up. What stays is
decided by revision, not by snapshot: of every dataset, its ``keep`` newest
revisions that were current within the last ``keep_days`` days, and every
revision or snapshot a hold names (``equitylake_core.holds``). A kept
revision is read from whichever kept snapshot still holds its rows, so one
snapshot serves as many kept revisions as it can. Files are deleted only
after a grace period, and only while no reader holds the lake's files.
"""

from __future__ import annotations

import re
import time
from bisect import bisect_left, bisect_right
from collections.abc import Iterable
from contextlib import ExitStack
from dataclasses import dataclass

from equitylake_core.catalog import ALIAS, KNOWN_METADATA_FORMATS, METADATA, Catalog
from equitylake_core.holds import held_snapshots, revision_object
from equitylake_core.lock import LockTimeout, lake_files
from equitylake_core.records import READS_TABLE, read_overrides, revision_snapshots

__all__ = [
    "FILE_GRACE_HOURS",
    "RetentionPlan",
    "RetentionResult",
    "apply_retention",
    "delete_orphans",
    "plan_retention",
]


def _count(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be an integer >= 0, not {value!r}")
    return value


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
    #: Snapshots that stay: the latest, the latest that changed a table, one per
    #: group of kept revisions, and the held ones.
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


def _bookkeeping(catalog: Catalog) -> set[int]:
    """Snapshots that changed nothing but :data:`READS_TABLE`: retention's own commits.

    Their tables hold what the snapshot before them held, so they never need
    to serve a read. Were they chosen to, every run would move the reads onto
    the commit the last run made, and commit again: one snapshot more and one
    expired each time, however often it runs.
    """
    if catalog.metadata_format() not in KNOWN_METADATA_FORMATS:
        return set()
    row = catalog.execute(
        f"SELECT table_id FROM {METADATA}.ducklake_table WHERE table_name = ?", [READS_TABLE]
    ).fetchone()
    own = {f'created_table:"main"."{READS_TABLE}"'}
    if row is not None:
        own |= {f"{change}:{int(row[0])}" for change in _ROW_CHANGES}
    found: set[int] = set()
    for snapshot, made in catalog.execute(
        f"SELECT snapshot_id, changes_made FROM {METADATA}.ducklake_snapshot_changes"
    ).fetchall():
        parts = {part for part in (made or "").split(",") if part}
        if parts and parts <= own:
            found.add(int(snapshot))
    return found


#: Kinds of change a write of rows makes, as the catalog's change log names them.
_ROW_CHANGES = (
    "inserted_into_table",
    "deleted_from_table",
    "inlined_insert",
    "inlined_delete",
)


def plan_retention(
    catalog: Catalog,
    *,
    keep: int,
    held: Iterable[str] = frozenset(),
    keep_days: int = 0,
    now: float | None = None,
) -> RetentionPlan:
    """Which snapshots retention keeps, and where each kept revision is read from.

    A revision is kept when it is one of its dataset's ``keep`` newest and was
    current at some time in the last ``keep_days`` days (0: at any time), or
    when a hold protects it (``held`` names ``revision/<dataset>/<revision_id>``).
    A held ``snapshot/<n>`` that the catalog still has stays as well.

    A snapshot is lake-wide: keeping one keeps every table's files as of it.
    So a kept revision is not tied to the snapshot it was recorded at. Its
    rows stay the same from that snapshot until the next change to its table,
    and any snapshot in between serves it. One snapshot is chosen for as many
    kept revisions as it can serve, the latest such: an old snapshot kept for
    a dataset that rarely changes would keep every other table's replaced
    files with it. Without the catalog's change log, each revision is read
    from its recorded snapshot only.
    """
    held = set(held)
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
    # The latest snapshot stays whatever it is; only snapshots that changed
    # some table serve a kept revision's reads.
    bookkeeping = _bookkeeping(catalog)
    serving = [snapshot for snapshot in live if snapshot not in bookkeeping] or live

    recorded: dict[tuple[str, str], tuple[int, bool]] = {}
    for dataset, revision_id, snapshot, flag in revision_snapshots(catalog):
        key = (dataset, revision_id)
        if key not in recorded or snapshot > recorded[key][0]:
            recorded[key] = (snapshot, flag)

    def end_of(dataset: str, start: int) -> int:
        """The first snapshot after *start* that changed *dataset*'s table."""
        if changes is None:
            return start + 1
        changed = changes.get(dataset, [])
        at = bisect_right(changed, start)
        return changed[at] if at < len(changed) else _NEVER

    def time_of(snapshot: int) -> float:
        """When *snapshot* was taken, or if it expired, an upper bound: the next one kept."""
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
            if recent or revision_object(dataset, revision_id) in held:
                wanted.append((end, start, dataset, revision_id, flag))

    # The latest snapshot that changed a table stays too: it serves current
    # revisions when the latest is retention's own commit.
    chosen = {latest, serving[-1]} | (held_snapshots(held) & set(snapshots))
    reads: dict[tuple[str, str], tuple[int, bool]] = {}
    for end, start, dataset, revision_id, flag in sorted(wanted):
        # The latest live snapshot in [start, end): the greedy choice for
        # covering intervals with the fewest points, and the newest files.
        at = bisect_left(serving, min(end, latest + 1)) - 1
        if at < 0 or serving[at] < start:
            continue  # Nothing left to read it from.
        taken = [s for s in chosen if start <= s < end and s not in bookkeeping]
        snapshot = max(taken) if taken else serving[at]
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
    held: Iterable[str] = frozenset(),
    keep_days: int = 0,
    apply: bool = False,
    grace_hours: int = FILE_GRACE_HOURS,
    now: float | None = None,
) -> RetentionResult:
    """Expire every snapshot :func:`plan_retention` does not keep, then delete their files.

    Before anything expires, each kept revision's reads move to the snapshot
    kept for it, in a commit of their own. Files are deleted only once they
    have waited ``grace_hours`` since the snapshot that last used them
    expired. Without *apply* nothing changes. *now* (epoch seconds) is when
    ``keep_days`` counts back from.

    The DuckLake maintenance functions apply only as ``CALL``; inside a
    ``SELECT`` they report what they would do and change nothing. Their result
    rows carry timestamps with a time zone, which DuckDB hands to Python only
    through ``pytz`` (not a dependency), so the rows are dropped unread and the
    effect is counted from the files in the lake before and after.
    """
    keep, keep_days = _count("keep", keep), _count("keep_days", keep_days)
    if keep == 0:
        row = catalog.execute(f"SELECT count(*) FROM ducklake_snapshots('{ALIAS}')").fetchone()
        every = int(row[0]) if row is not None else 0
        return RetentionResult(every, 0, 0, False)
    plan = plan_retention(catalog, keep=keep, held=held, keep_days=keep_days, now=now)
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
