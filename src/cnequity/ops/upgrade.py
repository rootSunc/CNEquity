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
import sqlite3
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from cnequity.meta_layout import LAKE_DIR, LAKE_RECORD, META_DIR, STORAGE_RECORD
from cnequity.sqlite_readonly import connect_readonly


def plan(config) -> dict:
    """What upgrading *config*'s lake would do."""
    from cnequity.storage.migrations import owed, package_version, read_lake

    pending = [migration.id for migration in owed(config)]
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
    from equitylake_core.catalog import CATALOG_FILE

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
        with (
            closing(connect_readonly(catalog)) as original,
            closing(sqlite3.connect(target / LAKE_DIR / CATALOG_FILE)) as copied,
        ):
            original.backup(copied)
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
    from cnequity.storage.migrations import affected, owed, record

    results: list[dict] = []
    for migration in owed(config):
        started = datetime.now(timezone.utc)
        try:
            if progress is not None:
                progress(migration.id, "repair", "")
            report = migration.apply(config, apply=True)
        except Exception as exc:  # noqa: BLE001 — reported; later ones may depend on it
            results.append({"id": migration.id, "error": f"{type(exc).__name__}: {exc}"})
            return {"done": False, "migrations": results}
        record(config, migration, report)
        results.append(
            {
                "id": migration.id,
                "affected": affected(report),
                "seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
                "report": report,
            }
        )
    return {"done": True, "migrations": results}
