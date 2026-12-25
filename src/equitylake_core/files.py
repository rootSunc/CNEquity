"""File and process utilities a lake writer or reader needs.

Every write goes through the replace helpers here. Windows refuses
``os.replace`` while another handle (a query, Explorer's preview, antivirus)
holds the destination, so :func:`replace_with_retry` backs off briefly and then
raises :class:`FileInUseError`. Each rename is followed by a sync of its
directory, so it survives a crash. :func:`write_parquet_atomic` and
:func:`write_json_atomic` write a unique temporary beside the target first;
:func:`swap_with_backup` replaces a whole tree and keeps the original if the
swap cannot finish.

:func:`raise_open_file_limit` lifts the open-file soft limit before a process
does any work. Polars' streaming engine holds a descriptor per partition file
while it scans, and one large dataset can be thousands of files. A process
started by launchd gets a soft limit of 256 and one started by cron or
systemd usually 1024, so a streaming scan failed with ``os error 24`` from a
schedule while the same command passed in a terminal. A whole-lake scan
measured 2026-10-26 failed at 256 and 1024 and passed at 4096.

The hard limit is left alone; only the soft limit is lifted toward it, which
any unprivileged process may do. Child processes inherit the raised value.
"""

from __future__ import annotations

import errno
import json
import logging
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import polars as pl

__all__ = [
    "FileInUseError",
    "publish_once",
    "raise_open_file_limit",
    "replace_with_retry",
    "RollbackIncompleteError",
    "swap_with_backup",
    "TARGET_OPEN_FILES",
    "write_json_atomic",
    "write_parquet_atomic",
]

logger = logging.getLogger(__name__)

#: Comfortably above what one whole-lake streaming scan needs.
TARGET_OPEN_FILES = 65536

# macOS refuses a soft limit above kern.maxfilesperproc even when the hard
# limit reports unlimited; OPEN_MAX is the value it always accepts.
_DARWIN_OPEN_MAX = 10240


def raise_open_file_limit(target: int = TARGET_OPEN_FILES) -> int | None:
    """Lift the soft ``RLIMIT_NOFILE`` to *target* (or the hard limit if lower).

    Returns the soft limit in effect afterwards, or ``None`` where the platform
    has no such limit (Windows).
    """
    try:
        import resource
    except ImportError:
        return None

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    want = target if hard == resource.RLIM_INFINITY else min(target, hard)
    if soft != resource.RLIM_INFINITY and soft >= want:
        return soft
    candidates = [want]
    if sys.platform == "darwin":
        candidates.append(min(want, _DARWIN_OPEN_MAX))
    for value in candidates:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (value, hard))
        except (ValueError, OSError):
            continue
        return value
    logger.debug("could not raise the open-file soft limit from %s", soft)
    return soft


# Windows refuses ``os.replace`` while another handle (DuckDB, Explorer preview,
# AV) holds the destination. A short backoff covers the common "query just
# closed" race; persistent locks surface as FileInUseError with a hint.
_REPLACE_ATTEMPTS = 5
_REPLACE_BACKOFF_SEC = 0.05
IS_WINDOWS = sys.platform == "win32"


class FileInUseError(PermissionError):
    """Windows kept denying a replace because another program holds the path."""


# Filesystems that cannot sync a directory say so with one of these.
_DIR_SYNC_UNSUPPORTED = {errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EBADF}


def fsync_dir(path: Path | str) -> None:
    """Make the entries created or renamed in *path* durable.

    Windows cannot open a directory for this and orders renames itself.
    """
    if IS_WINDOWS:
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in _DIR_SYNC_UNSUPPORTED:
            raise
    finally:
        os.close(fd)


def replace_with_retry(tmp: Path | str, path: Path | str, *, sync_dir: bool = True) -> None:
    """``os.replace`` that rides out transient Windows sharing denials.

    The parent directory is synced afterwards, so the rename survives a
    crash rather than only the renamed file's contents. ``sync_dir=False``
    skips that for scratch state rewritten on every request, where losing the
    last rename to a crash costs nothing.
    """
    for attempt in range(_REPLACE_ATTEMPTS):
        try:
            os.replace(tmp, path)
        except PermissionError as exc:
            if attempt + 1 < _REPLACE_ATTEMPTS:
                time.sleep(_REPLACE_BACKOFF_SEC * (2**attempt))
                continue
            if not IS_WINDOWS:
                raise
            raise FileInUseError(
                exc.errno,
                f"{path} is in use by another program and still cannot be replaced after "
                f"{_REPLACE_ATTEMPTS} attempts. Common causes: Jupyter/DuckDB/polars is "
                "reading this data, File Explorer has the folder open, or antivirus/sync "
                "software is scanning it. Close the program holding it and run again",
                str(tmp),
                None,
                str(path),
            ) from exc
        else:
            if sync_dir:
                fsync_dir(Path(path).parent)
            return


# exFAT/FAT volumes and some network shares refuse hard links outright.
LINK_UNSUPPORTED_ERRNOS = frozenset(
    {errno.EXDEV, errno.EPERM, errno.EMLINK, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS}
)


def publish_once(temporary: Path, path: Path) -> bool:
    """Move a fully written *temporary* to *path* unless *path* already exists.

    Returns False when *path* was already present. A hard link gives the
    no-clobber guarantee atomically. Where links are unsupported, an existence
    check plus a rename stands in; the window between them is safe only for
    content-addressed paths, where a racing writer lands the same bytes.
    *temporary* is consumed either way.
    """
    try:
        os.link(temporary, path)
    except FileExistsError:
        Path(temporary).unlink(missing_ok=True)
        return False
    except OSError as exc:
        if exc.errno not in LINK_UNSUPPORTED_ERRNOS:
            raise
        if os.path.lexists(path):
            Path(temporary).unlink(missing_ok=True)
            return False
        replace_with_retry(temporary, path)
        return True
    Path(temporary).unlink(missing_ok=True)
    fsync_dir(Path(path).parent)
    return True


class RollbackIncompleteError(RuntimeError):
    """A swap failed and putting the original back failed too; data sits in a backup."""


def fsync_file(path: Path | str) -> None:
    """Flush one file's data and metadata to stable storage.

    Windows rejects fsync on a read-only descriptor, while a copy that
    inherited a read-only mode cannot be reopened for writing on POSIX.
    """
    if IS_WINDOWS:
        with open(path, "r+b") as handle:
            os.fsync(handle.fileno())
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def swap_with_backup(staged: Path, target: Path, backup: Path) -> None:
    """Replace *target* with *staged*, keeping the old tree at *backup*.

    The caller removes *backup* after success. If promoting *staged* fails and
    the original cannot be moved back either, the original stays at *backup*
    and the error names it, so no data is silently lost.
    """
    replace_with_retry(target, backup)
    try:
        replace_with_retry(staged, target)
    except BaseException:
        try:
            replace_with_retry(backup, target)
        except OSError as restore_exc:
            raise RollbackIncompleteError(
                f"Replacing {target} failed and the original could not be restored; it is "
                f"kept intact at {backup}. Close the program holding it, then rename it back "
                f"to {target.name} to recover"
            ) from restore_exc
        raise


def write_parquet_atomic(path: Path, df: pl.DataFrame, **kwargs) -> Path:
    """Write *df* to *path* via a unique same-directory temp file.

    A unique temporary name matters when two independent workers refresh the
    same cache or derived artifact: a fixed ``target.tmp`` lets them overwrite
    each other's in-progress footer before either ``os.replace`` runs.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        df.write_parquet(tmp, **kwargs)
        fsync_file(tmp)
        replace_with_retry(tmp, path)
        return path
    except BaseException:
        if tmp.exists():
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def write_json_atomic(path: Path, payload: Any, **kwargs: Any) -> Path:
    """Serialize JSON to a unique temp file, then atomically replace *path*."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, **kwargs)
            handle.flush()
            os.fsync(handle.fileno())
        replace_with_retry(tmp, path)
        return path
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
