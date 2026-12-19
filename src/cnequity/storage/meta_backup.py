"""Daily copy of the metadata the curated lake cannot rebuild.

Everything under ``meta/`` except what :data:`~cnequity.meta_layout.BACKUP_EXCLUDED`
names, with its reason: caches, runtime state, revision generations, and a few
large stores their sources serve again. The manifest DB and the lake catalog's
database (which records every revision published into it) are copied through
SQLite's backup API. Curated Parquet stays out; portable snapshots
(`cne snapshot`) cover it.

`cne run maintain` runs it. The standard library's SQLite backup API gives a
consistent copy of both databases even under a concurrent write. The catalog
database is archived as ``lake/catalog.sqlite``; its data files are not.

The raw archive (``meta/raw``) holds what sources no longer serve, so it is
backed up too, but not in the rotated archives: a capture day never changes
once it is over (packing only rewrites its loose files as two Parquet files
with the same answers), so :func:`backup_raw` copies each finished day once
into ``raw/<dataset>/source=<source>/captured_date=<day>.tar`` beside them and
never rotates it. Restore a day with ``tar -xf <file> -C <data_root>/meta``.
"""

from __future__ import annotations

import tarfile
import tempfile
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from cnequity.meta_layout import BACKUP_EXCLUDED, LAKE_DIR, MANIFEST_FILE
from equitylake_core.catalog import CATALOG_FILE, backup_sqlite
from equitylake_core.files import replace_with_retry

#: Where the lake catalog's database goes in the archive.
CATALOG_ARCNAME = (Path(LAKE_DIR) / CATALOG_FILE).as_posix()
PREFIX = "meta-"
#: Files left out wherever they are: locks and process logs.
RUNTIME_SUFFIXES = frozenset({".lock", ".log"})
SUFFIX = ".tar.gz"


@dataclass
class BackupResult:
    archive: Path
    size_bytes: int
    kept: int
    removed: list[Path] = field(default_factory=list)


def _add_database(tar: tarfile.TarFile, source: Path, arcname: str, scratch: Path) -> None:
    """Archive a consistent copy of the SQLite database *source* as *arcname*.

    The backup API copies a consistent snapshot even while a run is writing;
    a file copy can catch a torn page, or miss what is still in the WAL.
    """
    copy = scratch / arcname
    copy.parent.mkdir(parents=True, exist_ok=True)
    # In a child process: this process may have the catalog open through DuckDB.
    backup_sqlite(source, copy)
    tar.add(copy, arcname=arcname)


def _excluded(name: str) -> bool:
    """Whether the archive member *name* (a path under ``meta/``) is left out."""
    path = Path(name)
    # Locks and process logs are runtime files wherever they sit.
    if path.suffix in RUNTIME_SUFFIXES:
        return True
    return any(path == skip or path.is_relative_to(skip) for skip in BACKUP_EXCLUDED)


def _archive_path(backup_dir: Path, now: datetime) -> Path:
    stamp = now.strftime("%Y%m%d-%H%M%S")
    path = backup_dir / f"{PREFIX}{stamp}{SUFFIX}"
    number = 2
    while path.exists():
        path = backup_dir / f"{PREFIX}{stamp}-{number}{SUFFIX}"
        number += 1
    return path


def rotate(backup_dir: Path, *, retention_days: int, retention_count: int) -> list[Path]:
    """Drop archives older than *retention_days*, then all but the newest *retention_count*.

    Age alone assumed one archive a day; a caller that runs more often keeps
    every copy until the window expires, so the count cap removes the extras.
    Zero disables either bound.
    """
    archives = sorted(
        (p for p in backup_dir.glob(f"{PREFIX}*{SUFFIX}") if p.is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    removed: list[Path] = []
    cutoff = time.time() - retention_days * 86400
    for index, path in enumerate(archives):
        too_old = retention_days > 0 and path.stat().st_mtime < cutoff
        too_many = retention_count > 0 and index >= retention_count
        if too_old or too_many:
            path.unlink(missing_ok=True)
            removed.append(path)
    return removed


def backup_meta(
    meta_root: Path,
    backup_dir: Path,
    *,
    retention_days: int = 14,
    retention_count: int = 30,
    now: datetime | None = None,
    catalog: Path | None = None,
) -> BackupResult:
    """Write one ``meta-<stamp>.tar.gz`` under *backup_dir* and rotate the old ones.

    *catalog* is the lake catalog's database file, archived when it exists.

    Raises:
        FileNotFoundError: *meta_root* does not exist.
        ValueError: there is nothing under it to back up.
    """
    meta_root = Path(meta_root)
    if not meta_root.is_dir():
        raise FileNotFoundError(f"meta directory not found: {meta_root}")
    backup_dir = Path(backup_dir)
    backup_dir.mkdir(parents=True, exist_ok=True)
    manifest = meta_root / MANIFEST_FILE
    members = sorted(
        Path(entry.name)
        for entry in meta_root.iterdir()
        if not _excluded(entry.name) and not entry.is_symlink()
    )
    catalog_path = Path(catalog) if catalog is not None else None
    has_catalog = catalog_path is not None and catalog_path.is_file()
    if not manifest.is_file() and not members and not has_catalog:
        raise ValueError(f"nothing to back up under {meta_root}")

    archive = _archive_path(backup_dir, now or datetime.now())
    with tempfile.TemporaryDirectory(prefix="cne-meta-backup-") as scratch:
        partial = backup_dir / f".{archive.name}.partial"
        try:
            with tarfile.open(partial, "w:gz") as tar:
                if manifest.is_file():
                    _add_database(tar, manifest, MANIFEST_FILE.as_posix(), Path(scratch))
                if has_catalog:
                    _add_database(tar, catalog_path, CATALOG_ARCNAME, Path(scratch))
                for sub in members:
                    tar.add(
                        meta_root / sub,
                        arcname=sub.as_posix(),
                        filter=lambda info: None if _excluded(info.name) else info,
                    )
            replace_with_retry(partial, archive)
        finally:
            partial.unlink(missing_ok=True)
    removed = rotate(backup_dir, retention_days=retention_days, retention_count=retention_count)
    kept = sum(1 for p in backup_dir.glob(f"{PREFIX}*{SUFFIX}") if p.is_file())
    return BackupResult(
        archive=archive, size_bytes=archive.stat().st_size, kept=kept, removed=removed
    )


#: Finished raw capture days keep their ``meta/`` path under the backup directory.
RAW_BACKUP_DIR = "raw"
RAW_LOCK = Path("locks") / "raw-pack.lock"


@dataclass
class RawBackupResult:
    written: list[Path] = field(default_factory=list)
    size_bytes: int = 0
    kept: int = 0
    busy: bool = False


def _finished_days(raw_root: Path, today: date) -> list[Path]:
    """Capture days of *raw_root* that ended at least a day before *today* (UTC).

    A run in flight at midnight can still write the day that just ended; a
    day's grace keeps the copy from catching it half written.
    """
    last = (today - timedelta(days=2)).isoformat()
    days = []
    for dataset in sorted(p for p in raw_root.iterdir() if p.is_dir() and not p.is_symlink()):
        for source in sorted(p for p in dataset.iterdir() if p.is_dir() and not p.is_symlink()):
            for day in sorted(p for p in source.iterdir() if p.is_dir() and not p.is_symlink()):
                name = day.name.removeprefix("captured_date=")
                if name != day.name and name <= last and any(day.iterdir()):
                    days.append(day)
    return days


def backup_raw(meta_root: Path, backup_dir: Path, *, today: date | None = None) -> RawBackupResult:
    """Copy each finished capture day of ``meta/raw`` not yet backed up; never rotate them.

    Payloads are already compressed, so the tar is plain. Packing holds the
    same lock: when it is busy the copy waits for the next run.
    """
    from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock

    meta_root = Path(meta_root)
    raw_root = meta_root / RAW_BACKUP_DIR
    backup_dir = Path(backup_dir)
    target = backup_dir / RAW_BACKUP_DIR
    result = RawBackupResult()
    if not raw_root.is_dir():
        return result
    today = today or datetime.now(timezone.utc).date()
    try:
        with exclusive_lock(meta_root / RAW_LOCK, blocking=False, level=LockLevel.JOB):
            for day in _finished_days(raw_root, today):
                relative = day.relative_to(meta_root)
                archive = backup_dir / relative.parent / f"{day.name}.tar"
                if archive.exists():
                    continue
                archive.parent.mkdir(parents=True, exist_ok=True)
                partial = archive.with_name(f".{archive.name}.partial")
                try:
                    with tarfile.open(partial, "w") as tar:
                        tar.add(day, arcname=relative.as_posix())
                    replace_with_retry(partial, archive)
                finally:
                    partial.unlink(missing_ok=True)
                result.written.append(archive)
                result.size_bytes += archive.stat().st_size
    except LockUnavailable:
        result.busy = True
    if target.is_dir():
        result.kept = sum(1 for _ in target.rglob("captured_date=*.tar"))
    return result
