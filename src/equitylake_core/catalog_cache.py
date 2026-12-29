"""The process's read-only catalogs: one connection per lake, shared by every reader.

Opening a catalog attaches DuckLake to its SQLite database and loads two
extensions, too slow to do for every small read; one summary pass used to open
dozens. So every read-only use of a lake in this process goes through one
connection. Each holds a DuckDB instance and its threads, so only the few lakes
read lately stay open: a dashboard switching configs or a test run making a lake
per test would otherwise keep them all open until the process runs out of
threads.

A DuckDB connection is not safe to use from two threads at once: each lake has a
re-entrant lock held for the length of a use. The lake's readers' lock is taken
first, as for any read, so a thread waiting for a lake holds nothing a
maintenance task needs. Writers open catalogs of their own.
"""

from __future__ import annotations

import atexit
import threading
from collections import OrderedDict
from collections.abc import Callable, Hashable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, TypeVar

import duckdb

from equitylake_core import snapshot_store
from equitylake_core.catalog import CATALOG_FILE, Catalog
from equitylake_core.lock import lake_read

__all__ = [
    "close_shared",
    "Options",
    "per_snapshot",
    "read_with",
    "reading",
    "T",
]

#: Catalog keyword options (``threads``, ``memory_limit``...) a caller may pin.
Options = Mapping[str, Any]

_LIMIT = 4
_pool_lock = threading.Lock()
_pool: OrderedDict[Path, tuple[Hashable, Catalog]] = OrderedDict()
_lake_locks: dict[Path, threading.RLock] = {}
_depth = threading.local()
#: Values derived from a catalog, by (lake, key), with the snapshot they were read at.
_memo: dict[tuple[Path, Hashable], tuple[int, Any]] = {}
#: ``Path.resolve`` of a lake root already seen; a summary resolves the same path thousands of times.
_resolved: dict[str, Path] = {}

T = TypeVar("T")


def _key(options: Options | None) -> Hashable:
    return None if options is None else tuple(sorted((k, str(v)) for k, v in options.items()))


def _root(root: str | Path) -> Path:
    key = str(root)
    found = _resolved.get(key)
    if found is None:
        found = Path(root).resolve()
        if len(_resolved) > 64:
            _resolved.clear()
        _resolved[key] = found
        _resolved[str(found)] = found
    return found


def _lake_lock(root: Path) -> threading.RLock:
    with _pool_lock:
        return _lake_locks.setdefault(root, threading.RLock())


@contextmanager
def _held(root: Path) -> Iterator[None]:
    with lake_read(root), _lake_lock(root):
        depths = _depth.__dict__.setdefault("lakes", {})
        depths[root] = depths.get(root, 0) + 1
        try:
            yield
        finally:
            depths[root] -= 1


@contextmanager
def reading(root: str | Path, options: Options | None = None) -> Iterator[Catalog]:
    """The process's read-only catalog of the lake at *root*, for the block.

    *options* are the catalog's keyword options for this use: resource limits
    (:attr:`Catalog.SETTINGS`) are set on the open connection, anything else
    reopens it. Without them, whatever is open serves as it is.
    """
    root = _root(root)
    with _held(root):
        yield _open(root, options)


def read_with(root: str | Path, use: Callable[[Catalog], T], options: Options | None = None) -> T:
    """``use(catalog)`` on the shared catalog of *root*, reopened once if it went stale.

    A lake restored or rebuilt under an open connection fails its next query;
    the second try opens it afresh. *use* may run twice, so it must only read.
    """
    root = _root(root)
    with _held(root):
        for attempt in (0, 1):
            catalog = _open(root, options)
            try:
                return use(catalog)
            except duckdb.Error:
                if attempt or _depth.lakes[root] > 1:
                    raise  # an outer use still has this connection
                _close(root)
    raise AssertionError("unreachable")


def _file_stamp(path: Path) -> tuple[int, int]:
    try:
        if path.is_symlink() or not path.is_file():
            return (0, 0)
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return (0, 0)


# Latest snapshot id while the catalog files are unchanged. ``per_snapshot``
# asks on every small metadata read; the query is the same answer until a
# commit replaces the database or its wal.
_snapshot_at: dict[Path, tuple[tuple[tuple[int, int], tuple[int, int]], int]] = {}
_MEMO_LIMIT = 512


def _current_snapshot(catalog: Catalog) -> int:
    root = catalog.root
    stamp = (
        _file_stamp(root / CATALOG_FILE),
        _file_stamp(root / f"{CATALOG_FILE}-wal"),
    )
    found = _snapshot_at.get(root)
    if found is not None and found[0] == stamp:
        return found[1]
    value = int(catalog.snapshot())
    after = (
        _file_stamp(root / CATALOG_FILE),
        _file_stamp(root / f"{CATALOG_FILE}-wal"),
    )
    if after == stamp:
        _snapshot_at[root] = (stamp, value)
    return value


def per_snapshot(
    root: str | Path, key: Hashable, compute: Callable[[Catalog], T], *, persist: str | None = None
) -> T:
    """``compute(catalog)`` for the lake at *root*, kept while its latest snapshot is the same.

    For a value read from catalog tables that many callers of one pass ask for.
    The check is one query, and none inside
    :func:`~equitylake_core.catalog.pinned_snapshots`. Callers must not change
    what they get back. With *persist* (a file name) the value is also kept on
    disk for the next process (:mod:`equitylake_core.snapshot_store`); it must pickle.
    """
    root = _root(root)

    def use(catalog: Catalog) -> T:
        snapshot = _current_snapshot(catalog)
        found = _memo.get((root, key))
        if found is not None and found[0] == snapshot:
            return found[1]
        value: T
        if persist:
            ident = snapshot_store.identity(catalog, snapshot)
            stored = snapshot_store.load(root, persist, ident)
            if snapshot_store.is_miss(stored):
                value = compute(catalog)
                snapshot_store.save(root, persist, ident, value)
            else:
                value = stored
        else:
            value = compute(catalog)
        _memo[(root, key)] = (snapshot, value)
        if len(_memo) > _MEMO_LIMIT:
            oldest = next(iter(_memo))
            _memo.pop(oldest, None)
        return value

    return read_with(root, use)


def _open(root: Path, options: Options | None) -> Catalog:
    """The open catalog of *root*; the caller holds its lake lock."""
    wanted = _key(options)
    with _pool_lock:
        found = _pool.get(root)
        if found is not None:
            _pool.move_to_end(root)
    if found is not None:
        if wanted is None or found[0] == wanted:
            return found[1]
        if set(options) <= Catalog.SETTINGS:
            # Resource limits change on the open connection: no reopen, and an
            # outer use of this thread keeps the connection it has.
            found[1].configure(**options)
            with _pool_lock:
                _pool[root] = (wanted, found[1])
            return found[1]
        if _depth.lakes[root] > 1:
            return found[1]  # an outer use still has the open one
        _close(root)
    catalog = Catalog(root, read_only=True, **dict(options or {}))
    with _pool_lock:
        _pool[root] = (wanted, catalog)
        idle = [lake for lake in _pool if lake != root]
    for lake in idle[: max(0, len(idle) + 1 - _LIMIT)]:
        # Close only a lake no thread is using; a busy one waits for a later open.
        lock = _lake_lock(lake)
        mine = getattr(_depth, "lakes", {}).get(lake, 0) > 0
        if not mine and lock.acquire(blocking=False):
            try:
                _close(lake)
            finally:
                lock.release()
    return catalog


def _close(root: Path) -> None:
    with _pool_lock:
        found = _pool.pop(root, None)
        _snapshot_at.pop(root, None)
        for key in [key for key in _memo if key[0] == root]:
            del _memo[key]
    if found is not None:
        found[1].close()


def close_shared(root: str | Path | None = None) -> None:
    """Close the shared catalog of *root* (every one if ``None``) and forget its values.

    Waits for a thread using it to finish.
    """
    with _pool_lock:
        roots = list(_pool) if root is None else [_root(root)]
    for lake in roots:
        with _lake_lock(lake):
            _close(lake)


atexit.register(close_shared)
