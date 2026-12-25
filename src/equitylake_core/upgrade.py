"""Upgrading a lake: what it owes, the record of what it has had, and the run that applies it.

A release can change how a lake stores things. Adding a column is not such a
change: the writer adds it as it writes, the stored rows keep their meaning
and an older reader ignores it. A change that rewrites what is stored (moving
rows between tables, changing a type) is a migration. No write performs one:
a write on a lake that owes one is refused (:class:`LakeMigrationRequired`),
and the market's upgrade command runs it deliberately, after a backup, and
records it.

Two kinds of migration share one shape, :class:`Migration`:

* the core's format migrations (:func:`format_migrations`) look at the catalog
  to say whether a lake owes them (``needed``). The core has no release
  number of its own while it is incubated, and a lake restored from an older
  backup owes them again whatever its record says;
* a market's data repairs are owed by version: a lake built (``created_with``)
  before the release that fixed the writer (``introduced_in``) owes the repair
  until its record says it ran.

The record is a JSON file the market places (CNEquity: ``meta/lake.json``):
``format``, ``created_with`` (the market package's version) and
``migrations``, each with its status, the rows it affected, when, and the
version that ran it.
"""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any

import polars as pl

from equitylake_core import records
from equitylake_core.catalog import (
    ALIAS,
    CATALOG_FILE,
    DATA_DIR,
    KNOWN_METADATA_FORMATS,
    METADATA,
    Catalog,
    CatalogError,
    backup_sqlite,
    file_key,
    quote_identifier,
)
from equitylake_core.files import write_json_atomic
from equitylake_core.holds import HoldStore, snapshot_object
from equitylake_core.lock import lake_maintenance
from equitylake_core.raw import migrate_layout, old_layout_days
from equitylake_core.records import LakeMigrationRequired

__all__ = [
    "apply",
    "back_up",
    "FORMAT",
    "format_migrations",
    "hold_current_state",
    "LakeMigrationRequired",
    "Migration",
    "note_migration",
    "owed",
    "read_record",
    "READERS_WAIT_SECONDS",
    "upgrade",
    "write_record",
]

#: The version of the record file's own shape.
FORMAT = 1


@dataclass(frozen=True)
class Migration:
    """One change to a lake that only an upgrade makes.

    ``run(apply=False)`` reports what it would do; ``run(apply=True)`` does
    it. Either returns a report; :func:`apply` counts its affected rows.
    """

    id: str
    title: str
    run: Callable[..., Mapping[str, Any]]
    #: Says from the lake itself whether it is owed; set for format migrations.
    needed: Callable[[], bool] | None = None
    #: The market release whose writers no longer leave what this fixes.
    introduced_in: str | None = None
    #: Never owed: it runs only when asked for by name.
    optional: bool = False


# --- the record ----------------------------------------------------------------


def read_record(path: str | Path) -> dict[str, Any]:
    """The record at *path*, or an empty one for a lake that has none or an unreadable one."""
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def write_record(path: str | Path, record: Mapping[str, Any]) -> None:
    value = dict(record)
    value.setdefault("format", FORMAT)
    write_json_atomic(Path(path), value, indent=2, sort_keys=True)


def note_migration(path: str | Path, migration_id: str, *, affected: int, version: str) -> None:
    """Record that *migration_id* ran on this lake, applied or with nothing to do."""
    record = read_record(path)
    record.setdefault("migrations", {})[migration_id] = {
        "status": "applied" if affected else "not_needed",
        "affected": affected,
        "at": datetime.now(timezone.utc).isoformat(),
        "version": version,
    }
    write_record(path, record)


def _version(value: str) -> tuple[int, ...]:
    parts = []
    for piece in str(value).split("."):
        digits = "".join(ch for ch in piece if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts)


def owed(record: Mapping[str, Any], migrations: Iterable[Migration]) -> list[Migration]:
    """The *migrations* this lake owes, in their order.

    One with ``needed`` is owed exactly when it says so. Any other is owed
    until the record names it, unless the lake was built by its release or a
    later one.
    """
    done = record.get("migrations") or {}
    created = record.get("created_with")
    found = []
    for migration in migrations:
        if migration.optional:
            continue
        if migration.needed is not None:
            if migration.needed():
                found.append(migration)
        elif migration.id not in done and (
            created is None
            or migration.introduced_in is None
            or _version(created) < _version(migration.introduced_in)
        ):
            found.append(migration)
    return found


# --- the core's format migrations ---------------------------------------------------


def _has_catalog(root: Path) -> bool:
    return (root / CATALOG_FILE).is_file()


def _own_path(
    path: str, below: Sequence[str], roots: Sequence[str], size: int | None
) -> str | None:
    """Absolute *path* relative to one of *below*, directories of this lake's data; else ``None``.

    *path* is this lake's own when it lies under one of *roots*, the data
    directory's spellings. A lake that was copied or moved names the directory
    it came from: the file is then recognized by the rest of its path, and
    only when this lake has a file of the recorded *size* there (``None``: a
    file waiting to be deleted, which may already be gone).
    """
    path = file_key(path)
    folded = os.path.normcase(path)
    for directory in below:
        for root in roots:
            base = f"{root}/{directory}"
            if folded.startswith(os.path.normcase(base)):
                return path[len(base) :]
    for directory in below:
        marker = f"/{DATA_DIR}/{directory}"
        at = folded.rfind(os.path.normcase(marker))
        if at < 0:
            continue
        rest = path[at + len(marker) :]
        if size is None:
            return rest
        try:
            if Path(roots[0], directory, rest).stat().st_size == size:
                return rest
        except OSError:
            continue
    return None


def _absolute_rows(catalog: Catalog) -> tuple[dict[str, list[tuple[int, str, str]]], list[str]]:
    """Catalog rows naming one of the lake's own files by an absolute path.

    ``({metadata table: [(file id, stored path, relative path)]}, paths left as they are)``.
    """
    if catalog.borrows_data or catalog.metadata_format() not in KNOWN_METADATA_FORMATS:
        return {}, []
    roots = list(dict.fromkeys(map(file_key, (catalog.data_root, catalog.data_root.resolve()))))
    found: dict[str, list[tuple[int, str, str]]] = {}
    left: list[str] = []

    def sort_out(table: str, key: int, path: str, below: Sequence[str], size: int | None) -> None:
        own = _own_path(path, below, roots, size)
        if own is None:
            left.append(path)
        else:
            found.setdefault(table, []).append((key, path, own))

    directories: dict[int, set[str]] = {}
    for table_id, schema, table in catalog.execute(
        f"SELECT DISTINCT t.table_id, s.path, t.path FROM {METADATA}.ducklake_table t "
        f"JOIN {METADATA}.ducklake_schema s USING (schema_id) "
        "WHERE s.path_is_relative AND t.path_is_relative"
    ).fetchall():
        directories.setdefault(table_id, set()).add(schema + table)
    for name, key in (
        ("ducklake_data_file", "data_file_id"),
        ("ducklake_delete_file", "delete_file_id"),
    ):
        for file_id, table_id, path, size in catalog.execute(
            f"SELECT {key}, table_id, path, file_size_bytes FROM {METADATA}.{name} "
            "WHERE NOT path_is_relative"
        ).fetchall():
            # Stored relative to the table's directory, which must then be the only one it had.
            below = sorted(directories.get(table_id, ()))
            sort_out(name, file_id, path, below if len(below) == 1 else (), size)
    schemas = [
        path
        for (path,) in catalog.execute(
            f"SELECT DISTINCT path FROM {METADATA}.ducklake_schema WHERE path_is_relative"
        ).fetchall()
    ]
    name = "ducklake_files_scheduled_for_deletion"
    for file_id, path in catalog.execute(
        f"SELECT data_file_id, path FROM {METADATA}.{name} WHERE NOT path_is_relative"
    ).fetchall():
        # Stored relative to the data directory. Left absolute, a copied lake's
        # clean-up deletes the file of the lake it was copied from.
        for schema in schemas:
            own = _own_path(path, [schema], roots, None)
            if own is not None:
                found.setdefault(name, []).append((file_id, path, schema + own))
                break
        else:
            left.append(path)
    return found, left


def _has_absolute_rows(root: Path) -> bool:
    if not _has_catalog(root):
        return False
    with Catalog(root, read_only=True) as catalog:
        return bool(_absolute_rows(catalog)[0])


def _store_relative_paths(root: Path, *, apply: bool) -> dict[str, Any]:
    """Name the lake's own files relative to its data directory, in every snapshot.

    Only the catalog's spelling of a path changes: no file is touched and no
    snapshot is made. ``left`` counts paths that name no file of this lake.
    """
    if not _has_catalog(root):
        return {"affected": 0, "left": 0, "examples": []}
    with Catalog(root, read_only=not apply) as catalog:
        found, left = _absolute_rows(catalog)
        if apply and found:
            rows = [(name, *row) for name, listed in found.items() for row in listed]
            columns = {"name": pl.String, "id": pl.Int64, "stored": pl.String, "own": pl.String}
            catalog.con.register("own_paths", pl.DataFrame(rows, schema=columns, orient="row"))
            with catalog.transaction():
                for name, listed in found.items():
                    key = "delete_file_id" if name == "ducklake_delete_file" else "data_file_id"
                    changed = catalog.execute(
                        f"UPDATE {METADATA}.{name} AS f SET path = p.own, path_is_relative = true "
                        "FROM own_paths p "
                        f"WHERE p.name = ? AND f.{key} = p.id AND f.path = p.stored",
                        [name],
                    ).fetchone()
                    if changed is None or changed[0] != len(listed):
                        raise CatalogError(f"{name}: {changed} of {len(listed)} paths changed")
    return {"affected": sum(map(len, found.values())), "left": len(left), "examples": left[:5]}


def _lean_records(root: Path) -> bool:
    if not _has_catalog(root):
        return False
    with Catalog(root, read_only=True) as catalog:
        return records.lean_records(catalog)


def _move_lean_records(root: Path, *, apply: bool) -> dict[str, Any]:
    if not _has_catalog(root):
        return {"affected": 0}
    if not apply:
        with Catalog(root, read_only=True) as catalog:
            return {"affected": records.lean_record_count(catalog)}
    with Catalog(root) as catalog:
        return {"affected": records.move_lean_records(catalog)}


_INTEGERS = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT")
_UNSIGNED = ("UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT")


def _widens(stored: str, declared: str) -> bool:
    """Whether every value of type *stored* is a value of type *declared*, unchanged."""
    if stored in _INTEGERS and declared in _INTEGERS:
        return _INTEGERS.index(stored) < _INTEGERS.index(declared)
    if stored in _UNSIGNED and declared in _INTEGERS:
        # An unsigned type needs the signed type one size up.
        return _UNSIGNED.index(stored) + 1 <= _INTEGERS.index(declared)
    return stored == "FLOAT" and declared == "DOUBLE"


def _type_drift(catalog: Catalog, registry) -> list[tuple[str, str, str, str]]:
    """``(table, column, stored, declared)`` for each stored type a declared one widens."""
    tables = set(catalog.tables())
    found = []
    for spec in registry:
        if spec.name not in tables:
            continue
        stored = catalog.column_types(spec.name)
        for column, kind in spec.columns.items():
            declared = catalog.canonical_type(kind)
            if column in stored and _widens(stored[column], declared):
                found.append((spec.name, column, stored[column], declared))
    return found


def _drifted(root: Path, registry) -> bool:
    if not _has_catalog(root):
        return False
    with Catalog(root, read_only=True) as catalog:
        return bool(_type_drift(catalog, registry))


def _widen_types(root: Path, registry, *, apply: bool) -> dict[str, Any]:
    """Give each column stored narrower than declared its declared type; rows are unchanged."""
    if not _has_catalog(root):
        return {"affected": 0, "columns": []}
    with Catalog(root, read_only=not apply) as catalog:
        drift = _type_drift(catalog, registry)
        if apply and drift:
            with catalog.transaction(message="widen columns to their declared types"):
                for table, column, _, declared in drift:
                    catalog.execute(
                        f"ALTER TABLE {quote_identifier(table)} ALTER {quote_identifier(column)} "
                        f"SET DATA TYPE {declared}"
                    )
    columns = [
        f"{table}.{column}: {stored} -> {declared}" for table, column, stored, declared in drift
    ]
    return {"affected": len(drift), "columns": columns}


def format_migrations(root: str | Path, registry=None) -> tuple[Migration, ...]:
    """The core's format migrations for the lake at *root*, in the order they apply.

    With the market's *registry*, also the one that widens a column stored
    narrower than declared (a table once took its types from the first file
    written to it).
    """
    root = Path(root)
    found = [
        # First: the others read tables, and a moved lake finds no file until this ran.
        Migration(
            id="core.relative-paths",
            title="Name the lake's files relative to it, so a copied or moved lake reads its own",
            run=partial(_store_relative_paths, root),
            needed=partial(_has_absolute_rows, root),
        ),
        Migration(
            id="core.revision-history",
            title=(
                "Move revision records of the earlier shape (no revision ids) into the "
                "revision history"
            ),
            run=partial(_move_lean_records, root),
            needed=partial(_lean_records, root),
        ),
    ]
    found.append(
        Migration(
            id="core.raw-sidecars",
            title="Keep the raw archive's answers as one sidecar each, filed by request kind",
            run=partial(migrate_layout, root),
            needed=lambda: bool(old_layout_days(root)),
        )
    )
    if registry is not None:
        found.append(
            Migration(
                id="core.declared-types",
                title="Widen columns stored narrower than their declared type",
                run=partial(_widen_types, root, registry),
                needed=partial(_drifted, root, registry),
            )
        )
    return tuple(found)


# --- running -------------------------------------------------------------------


def _affected(report: Mapping[str, Any]) -> int:
    value = report.get("affected", 0) if isinstance(report, Mapping) else 0
    return value if isinstance(value, int) else 0


def apply(
    migrations: Sequence[Migration],
    *,
    record_path: str | Path,
    version: str,
    affected: Callable[[Mapping[str, Any]], int] = _affected,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Run *migrations* in order, recording each; stop at the first that fails.

    The ones before a failure are recorded, so running again resumes after
    them. The caller holds the lake in maintenance (:func:`upgrade` does).
    """
    results: list[dict[str, Any]] = []
    for migration in migrations:
        started = datetime.now(timezone.utc)
        if progress is not None:
            progress(migration.id)
        try:
            report = dict(migration.run(apply=True))
        except Exception as exc:  # noqa: BLE001 — reported; later ones may depend on it
            results.append({"id": migration.id, "error": f"{type(exc).__name__}: {exc}"})
            return {"done": False, "migrations": results}
        count = affected(report)
        note_migration(record_path, migration.id, affected=count, version=version)
        results.append(
            {
                "id": migration.id,
                "affected": count,
                "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
                "report": report,
            }
        )
    return {"done": True, "migrations": results}


def back_up(root: str | Path, target: str | Path, files: Iterable[str | Path] = ()) -> Path:
    """Copy the catalog database and *files* into *target*; returns it.

    Megabytes whatever the lake's size: the data files are not copied, and
    no migration here rewrites one.
    """
    root, target = Path(root), Path(target)
    target.mkdir(parents=True, exist_ok=True)
    for source in map(Path, files):
        if source.is_file():
            shutil.copy2(source, target / source.name)
    if _has_catalog(root):
        # In a child process: this process may have the catalog open through DuckDB.
        backup_sqlite(root / CATALOG_FILE, target / CATALOG_FILE)
    return target


def hold_current_state(
    root: str | Path, hold: Callable[[str, str], None], reason: str
) -> str | None:
    """Hold the lake's latest snapshot with *reason*; returns the object held.

    A snapshot, not revisions: it is the whole lake as the upgrade found it,
    and a lake that still owes ``core.revision-history`` has no revision ids
    yet. The hold has no last day: it stays until someone releases it.
    """
    root = Path(root)
    if not _has_catalog(root):
        return None
    with Catalog(root, read_only=True) as catalog:
        row = catalog.execute(f"SELECT max(snapshot_id) FROM ducklake_snapshots('{ALIAS}')")
        latest = row.fetchone()
    if not latest or latest[0] is None:
        return None
    name = snapshot_object(int(latest[0]))
    hold(name, reason)
    return name


#: How long an upgrade waits for reads already under way.
READERS_WAIT_SECONDS = 30.0


def upgrade(
    root: str | Path,
    migrations: Sequence[Migration],
    *,
    record_path: str | Path,
    version: str,
    backup_to: str | Path | None,
    hold: Callable[[str, str], None] | None = None,
    affected: Callable[[Mapping[str, Any]], int] = _affected,
    progress: Callable[[str], None] | None = None,
    readers_wait: float = READERS_WAIT_SECONDS,
) -> dict[str, Any]:
    """Hold and back up the lake as it is, then apply what it owes of *migrations*.

    *migrations* lists every migration the market knows, the core's
    :func:`format_migrations` first; only the owed ones run. Before any runs,
    the latest snapshot is held (:func:`hold_current_state`) through *hold*,
    by default a ``holds.json`` beside the record, and the catalog is copied
    into *backup_to* (``None``: no copy). The lake is held idle throughout:
    anything that keeps reading it must be stopped first; a scan already
    running gets *readers_wait* seconds.
    """
    if hold is None:
        hold = partial(_hold_in, HoldStore(Path(record_path).with_name("holds.json")))
    with lake_maintenance(root, timeout=readers_wait):
        pending = owed(read_record(record_path), migrations)
        backup = held = None
        if pending:
            held = hold_current_state(
                root, hold, f"before the upgrade by {version} ({', '.join(m.id for m in pending)})"
            )
            if backup_to is not None:
                backup = back_up(root, backup_to, [record_path])
        result = apply(
            pending, record_path=record_path, version=version, affected=affected, progress=progress
        )
    return {**result, "backup": None if backup is None else str(backup), "held": held}


def _hold_in(store: HoldStore, name: str, reason: str) -> None:
    store.hold(name, reason)
