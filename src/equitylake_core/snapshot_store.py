"""Values derived from one catalog snapshot, kept on disk for the next process.

Reading the small record tables costs about 0.6 s on a large lake, because
every DuckLake scan rereads file metadata from SQLite. A command-line read pays
that in every new process although the snapshot rarely changes between runs.
A value is reused only when the snapshot id, its commit time and the catalog
file's identity all match, so a rebuilt or restored catalog at the same path
reads afresh. Values live under the user cache folder (``XDG_CACHE_HOME``, else
``LOCALAPPDATA`` on Windows, else ``~/.cache``), never in the lake: a read must not change the lake's files.
Set ``EQUITYLAKE_READ_CACHE=0`` to turn it off.

A value over ``_MAX_BYTES`` is not kept: reading it back costs about what
computing it does. Files not written for ``_KEEP_SECONDS`` are removed, whichever
lake they belong to, so lakes that were moved or deleted leave nothing behind.
"""

from __future__ import annotations

import hashlib
import os
import pickle
import tempfile
import time
from pathlib import Path
from typing import Any

from equitylake_core.catalog import ALIAS, CATALOG_FILE, Catalog, quote_literal
from equitylake_core.files import replace_with_retry

__all__ = [
    "identity",
    "is_miss",
    "load",
    "load_any",
    "save",
    "save_any",
]

_FORMAT = 1
_MISS = object()
_MAX_BYTES = 32 * 1024 * 1024
_KEEP_SECONDS = 14 * 24 * 3600
_SWEEP_SECONDS = 24 * 3600


class _TooLarge(Exception):
    """A value over ``_MAX_BYTES``."""


class _Bounded:
    """A file to pickle into that refuses more than ``_MAX_BYTES``."""

    def __init__(self, handle):
        self._handle = handle
        self._written = 0

    def write(self, data) -> int:
        self._written += len(data)
        if self._written > _MAX_BYTES:
            raise _TooLarge
        return self._handle.write(data)


def _enabled() -> bool:
    return os.environ.get("EQUITYLAKE_READ_CACHE", "1") != "0"


def identity(catalog: Catalog, snapshot: int | None) -> tuple | None:
    """What a stored value must match to be reused; ``None`` when it cannot be told."""
    if snapshot is None or not catalog.read_only or not _enabled():
        return None
    try:
        row = catalog.execute(
            f"SELECT CAST(snapshot_time AS VARCHAR) FROM ducklake_snapshots({quote_literal(ALIAS)}) "
            "WHERE snapshot_id = ?",
            [int(snapshot)],
        ).fetchone()
        stat = (catalog.root / CATALOG_FILE).stat()
    except Exception:  # noqa: BLE001 - no identity only means no reuse
        return None
    if row is None:
        return None
    return (_FORMAT, int(snapshot), str(row[0]), stat.st_dev, stat.st_ino)


def _base() -> Path:
    if os.environ.get("XDG_CACHE_HOME"):
        return Path(os.environ["XDG_CACHE_HOME"])
    if os.name == "nt" and os.environ.get("LOCALAPPDATA"):
        return Path(os.environ["LOCALAPPDATA"])
    return Path.home() / ".cache"


def _all_lakes() -> Path:
    return _base() / "equitylake" / "read-cache"


def _own(path: Path) -> bool:
    """Whether this user owns *path*: a value is unpickled only from one's own file.

    Windows has no file owner uid here; the folder is in the user's own
    profile (``LOCALAPPDATA``), which other users cannot write.
    """
    getuid = getattr(os, "getuid", None)
    return getuid is None or path.stat().st_uid == getuid()


def _folder(root: Path) -> Path:
    lake = hashlib.sha256(str(root).encode("utf-8")).hexdigest()[:20]
    return _all_lakes() / lake


def _path(root: Path, name: str) -> Path:
    return _folder(root) / f"{name}.pickle"


def load(root: Path, name: str, ident: tuple | None) -> Any:
    """The stored value for *ident*, or ``MISS``."""
    if ident is None:
        return _MISS
    path = _path(root, name)
    try:
        if not _own(path):
            return _MISS
        with path.open("rb") as handle:
            stored, value = pickle.load(handle)
    except Exception:  # noqa: BLE001 - a missing or unreadable file is a miss
        return _MISS
    return value if stored == ident else _MISS


def _write(root: Path, name: str, content: Any) -> None:
    folder, target = _folder(root), _path(root, name)
    try:
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(dir=folder, prefix=f".{name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as handle:
                pickle.dump(content, _Bounded(handle), protocol=pickle.HIGHEST_PROTOCOL)
            replace_with_retry(temp, target, sync_dir=False)
        except BaseException as exc:
            Path(temp).unlink(missing_ok=True)
            if isinstance(exc, _TooLarge):
                # What the file holds is older than the value it cannot take.
                target.unlink(missing_ok=True)
            raise
        _sweep()
    except Exception:  # noqa: BLE001 - the cache is an optimisation only
        return


def _sweep() -> None:
    """Remove files no command wrote for two weeks, at most once a day."""
    lakes = _all_lakes()
    marker = lakes / ".swept"
    now = time.time()
    if marker.exists() and now - marker.stat().st_mtime < _SWEEP_SECONDS:
        return
    marker.touch()
    for lake in os.scandir(lakes):
        if not lake.is_dir(follow_symlinks=False):
            continue
        for item in os.scandir(lake.path):
            try:
                if (
                    item.is_file(follow_symlinks=False)
                    and item.name.endswith((".pickle", ".tmp"))
                    and now - item.stat(follow_symlinks=False).st_mtime > _KEEP_SECONDS
                ):
                    os.unlink(item.path)
            except OSError:  # open in another process, or already gone
                continue
        try:
            os.rmdir(lake.path)  # refused while anything is left in it
        except OSError:
            continue


def save(root: Path, name: str, ident: tuple | None, value: Any) -> None:
    """Keep *value* for the next process; a cache folder that cannot be written is skipped."""
    if ident is not None:
        _write(root, name, (ident, value))


def is_miss(value: Any) -> bool:
    return value is _MISS


def load_any(root: Path, name: str) -> Any:
    """A cached value that carries its own stamp; ``MISS`` when absent or unreadable."""
    if not _enabled():
        return _MISS
    path = _path(root, name)
    try:
        if not _own(path):
            return _MISS
        with path.open("rb") as handle:
            return pickle.load(handle)
    except Exception:  # noqa: BLE001 - a missing or unreadable file is a miss
        return _MISS


def save_any(root: Path, name: str, value: Any) -> None:
    """Keep *value* for the next process; a cache folder that cannot be written is skipped."""
    if _enabled():
        _write(root, name, value)
