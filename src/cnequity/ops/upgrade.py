"""Bring a lake built by an earlier release up to this one, in one step.

What ``cne upgrade`` runs:

* :func:`plan` says what the lake still owes, without changing anything;
* :func:`back_up` keeps a copy of the small files that say what the lake
  publishes (the lake record, the storage setting, the catalog database);
* :func:`run` applies every owed migration in order, reporting progress, and
  records each one, so a run that stops can simply be started again.

A lake built before 0.25.0 that never finished the 0.25 upgrade is refused
here as everywhere else: only cnequity 0.25.x can still upgrade it.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from cnequity.meta_layout import LAKE_DIR, LAKE_RECORD, META_DIR, STORAGE_RECORD


def plan(config) -> dict:
    """What upgrading *config*'s lake would do."""
    from cnequity.storage.migrations import all_owed, package_version, read_lake

    pending = [migration.id for migration in all_owed(config)]
    return {
        "version": package_version(),
        "created_with": read_lake(config).get("created_with"),
        "migrations": pending,
        "needed": bool(pending),
    }


def back_up(config) -> Path:
    """Copy what says which data the lake publishes; returns the backup folder.

    The lake record, the storage setting and the catalog database: megabytes,
    whatever the lake's size. The data files are not copied.
    """
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE, backup_sqlite

    stamp = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    target = Path(config.data_root) / "backups" / f"upgrade-{stamp}"
    meta = Path(config.meta_root)
    for source in (meta / STORAGE_RECORD, meta / LAKE_RECORD):
        if source.is_file():
            stored = target / META_DIR / source.relative_to(meta)
            stored.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, stored)
    catalog = lake_root(config) / CATALOG_FILE
    if catalog.is_file():
        (target / LAKE_DIR).mkdir(parents=True, exist_ok=True)
        # In a child process: this process may have the catalog open through DuckDB.
        backup_sqlite(catalog, target / LAKE_DIR / CATALOG_FILE)
    target.mkdir(parents=True, exist_ok=True)
    return target


#: How long ``cne upgrade --apply`` waits for reads already under way.
READERS_WAIT_SECONDS = 30.0


def run(config, progress: Callable[[str, str, str], None] | None = None) -> dict:
    """Apply every migration the lake owes, in order; returns what each did.

    *progress* is called with a migration id, a stage and a dataset name.
    A migration that fails stops the run; the ones before it are recorded and
    are not repeated when the upgrade is started again.
    """
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.lock import lake_maintenance

    # A scan that is running gets a little time to finish; anything that keeps
    # reading (`cne serve`, `cne mcp`) has to be stopped first.
    with lake_maintenance(lake_root(config), timeout=READERS_WAIT_SECONDS):
        return _run(config, progress)


def _run(config, progress) -> dict:
    from cnequity.storage.catalog_bridge import lake_root
    from cnequity.storage.lifecycle import LifecycleStore
    from cnequity.storage.migrations import affected, all_owed, lake_path, package_version
    from equitylake_core.upgrade import apply, hold_current_state

    def started(migration_id: str) -> None:
        if progress is not None:
            progress(migration_id, "repair", "")

    pending = all_owed(config)
    if pending:
        # The lake as the upgrade found it stays readable until someone releases it.
        hold_current_state(
            lake_root(config),
            LifecycleStore(config.meta_root).hold,
            f"before the upgrade by cnequity {package_version()} "
            f"({', '.join(migration.id for migration in pending)})",
        )
    return apply(
        pending,
        record_path=lake_path(config),
        version=package_version(),
        affected=affected,
        progress=started,
    )
