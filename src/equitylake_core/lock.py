"""Cross-process file locks. The kernel owns a lock for the life of its handle.

:func:`exclusive_lock` is the lock application code takes: it announces a
wait that lasts, names the holder from a note left beside the lock, and gives
up after a deadline. :func:`lake_mutation_lock` holds the lake lock for a
read-modify-write of the lake.

Every lock has a :class:`LockLevel`, and a thread that waits for a lock may
hold only locks of outer levels (see :func:`ordered`).
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import json
import logging
import os
import shlex
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import IntEnum
from functools import cache
from pathlib import Path
from typing import IO, BinaryIO

from equitylake_core import hooks

__all__ = [
    "DEFAULT_LOCK_WAIT_SECONDS",
    "describe_holder",
    "exclusive_lock",
    "file_lock",
    "holder_path",
    "is_locked",
    "IS_WINDOWS",
    "lake_files",
    "lake_lock",
    "lake_lock_path",
    "LAKE_LOCK_TIMEOUT",
    "lake_maintenance",
    "lake_mutation_lock",
    "lake_operation",
    "lake_read",
    "LockBusy",
    "LockLevel",
    "LockOrderError",
    "ordered",
    "set_strict_lock_order",
    "LockIOError",
    "LockTimeout",
    "LockUnavailable",
]

logger = logging.getLogger(__name__)


class LockUnavailable(RuntimeError):
    """The lock is held and could not be acquired within the requested wait."""


class LockBusy(LockUnavailable):
    """The lock was busy when tried without waiting."""


class LockTimeout(TimeoutError, LockUnavailable):
    """The lock remained busy until the caller's deadline."""


class LockIOError(OSError):
    """The operating system could not open, acquire, or release a lock."""

    def __init__(self, path: str | Path, error: OSError):
        super().__init__(error.errno, error.strerror or str(error), os.fspath(path))
        self.winerror = getattr(error, "winerror", None)


class _Overlapped(ctypes.Structure):
    _fields_ = [
        ("internal", ctypes.c_size_t),
        ("internal_high", ctypes.c_size_t),
        ("offset", ctypes.c_uint32),
        ("offset_high", ctypes.c_uint32),
        ("event", ctypes.c_void_p),
    ]


@cache
def _windows_api():
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = ctypes.c_void_p
    dword = ctypes.c_uint32
    overlapped = ctypes.POINTER(_Overlapped)
    kernel.LockFileEx.argtypes = [handle, dword, dword, dword, dword, overlapped]
    kernel.UnlockFileEx.argtypes = [handle, dword, dword, dword, overlapped]
    kernel.LockFileEx.restype = ctypes.c_int
    kernel.UnlockFileEx.restype = ctypes.c_int
    kernel.SetFileTime.argtypes = [handle, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p]
    kernel.SetFileTime.restype = ctypes.c_int
    return kernel


def _windows_range(handle: BinaryIO, *, unlock: bool = False, shared: bool = False) -> int:
    """Operate on byte zero; return the original Win32 error code on failure."""
    import msvcrt

    api = _windows_api()
    native = msvcrt.get_osfhandle(handle.fileno())
    overlapped = ctypes.byref(_Overlapped())
    if unlock:
        ok = api.UnlockFileEx(native, 0, 1, 0, overlapped)
    else:
        fail_immediately = 1
        exclusive = 2
        flags = fail_immediately if shared else fail_immediately | exclusive
        ok = api.LockFileEx(native, flags, 0, 1, 0, overlapped)
    return 0 if ok else ctypes.get_last_error()


def _try_windows(handle: BinaryIO, *, shared: bool) -> bool:
    error = _windows_range(handle, shared=shared)
    if error == 33:  # ERROR_LOCK_VIOLATION
        return False
    if error:
        raise ctypes.WinError(error)
    return True


def _try_posix(handle: BinaryIO, *, shared: bool) -> bool:
    import fcntl

    mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
    try:
        fcntl.flock(handle.fileno(), mode | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return False
        raise
    return True


_try_lock = _try_windows if os.name == "nt" else _try_posix
_HANDLES_LOCK = threading.Lock()
_HANDLES: set[BinaryIO] = set()
_HELD = threading.local()


def _reset_after_fork() -> None:
    global _HANDLES_LOCK
    # Close the inherited descriptors without unlocking the parent's flock.
    # Lock handles are unbuffered, so there is no inherited buffer lock to take.
    _HANDLES_LOCK = threading.Lock()
    for handle in list(_HANDLES):
        handle.close()
    _HANDLES.clear()
    _HELD.lakes = {}
    _HELD.maintenance = set()
    _ORDER.held = []


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)


@contextmanager
def open_lock_file(path: str | Path, *, shared: bool = False) -> Iterator[BinaryIO]:
    target = Path(path)
    try:
        if shared and target.is_file():
            handle = target.open("rb", buffering=0)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            handle = target.open("a+b", buffering=0)
    except OSError as exc:
        raise LockIOError(target, exc) from exc
    with handle:
        with _HANDLES_LOCK:
            _HANDLES.add(handle)
        try:
            yield handle
        finally:
            with _HANDLES_LOCK:
                _HANDLES.discard(handle)


#: How long a try that does not wait outlasts a status probe. :func:`is_locked`
#: can only ask by taking the lock for a moment, so a single try could meet a
#: probe and report a free lock as held.
PROBE_GRACE_SECONDS = 0.01
_PROBE_POLL_SECONDS = 0.001


def acquire_handle(
    handle: BinaryIO,
    *,
    blocking: bool = True,
    timeout: float | None = None,
    shared: bool = False,
    poll: float = 0.05,
    on_wait: Callable[[], None] | None = None,
) -> None:
    """Lock *handle*: once with ``blocking=False``, else until *timeout*.

    ``timeout=0`` does not queue, but outlasts a status probe
    (``PROBE_GRACE_SECONDS``).
    """
    if timeout is not None and timeout <= 0:
        timeout, poll, on_wait = 0, _PROBE_POLL_SECONDS, None
        deadline = time.monotonic() + PROBE_GRACE_SECONDS
    else:
        deadline = None if timeout is None else time.monotonic() + timeout
    announced = False
    while True:
        try:
            if _try_lock(handle, shared=shared):
                return
        except OSError as exc:
            raise LockIOError(handle.name, exc) from exc
        if not blocking:
            raise LockBusy(f"{handle.name}: lock is held")
        remaining = poll if deadline is None else deadline - time.monotonic()
        if remaining <= 0:
            raise LockTimeout(f"{handle.name}: timed out acquiring lock ({timeout:g}s)")
        if on_wait is not None and not announced:
            announced = True
            on_wait()
        time.sleep(min(poll, remaining))


def release_handle(handle: BinaryIO) -> None:
    if handle.closed:
        return
    try:
        if os.name == "nt":
            error = _windows_range(handle, unlock=True)
            if error:
                raise ctypes.WinError(error)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except OSError as exc:
        raise LockIOError(handle.name, exc) from exc


class LockLevel(IntEnum):
    """Where a lock sits in the one order every thread takes locks in.

    A thread that may wait for a lock holds only locks of outer (smaller)
    levels, so no two threads can each hold what the other waits for. A try
    that does not wait cannot deadlock and is not checked.
    """

    #: The lake's one executor, and each job it runs (held by the job's worker
    #: for its whole life, around every lock the job's own work takes).
    EXECUTOR = 5
    #: A named job, run or schedule group, and the scheduler's own state.
    JOB = 10
    #: Lake maintenance: shared by managed operations, exclusive for an idle lake.
    LAKE = 20
    #: The lake write lock.
    WRITE = 30
    #: One file's or cache's read-modify-write; it may wrap the fetch that fills it.
    DATA = 40
    #: A source session or host connection held across several requests.
    SESSION = 50
    #: A cached source answer, read or filled inside the session that fetches it.
    CACHE = 55
    #: A source concurrency slot, held for exactly one request.
    SLOT = 60
    #: A small state-file update: nothing is taken inside it.
    LEAF = 70
    #: Keeps lake files in place for a reader (``readers.lock``, snapshot locks).
    #: Outside the order: readers take it shared at any depth, and its
    #: exclusive side never waits, so it cannot close a cycle.
    PIN = 100


class LockOrderError(RuntimeError):
    """A thread waited for a lock while holding one of the same or an inner level."""


_ORDER = threading.local()
#: Raise on an out-of-order wait instead of warning once (the test suite does).
_STRICT_ORDER = False
_WARNED_ORDER: set[tuple[str, str]] = set()


def set_strict_lock_order(strict: bool) -> None:
    """Make an out-of-order wait raise :class:`LockOrderError`."""
    global _STRICT_ORDER
    _STRICT_ORDER = bool(strict)


def _order_violation(message: str, pair: tuple[str, str]) -> None:
    if _STRICT_ORDER:
        raise LockOrderError(message)
    if pair not in _WARNED_ORDER:
        _WARNED_ORDER.add(pair)
        logger.warning("%s; this order can deadlock", message)


def _check_order(key: str, level: LockLevel, shared: bool) -> None:
    held = getattr(_ORDER, "held", None) or []
    name = Path(key).name
    if level == LockLevel.PIN:
        if not shared:
            _order_violation(
                f"{name}: an exclusive pin must not wait (take it with timeout=0)",
                (key, key),
            )
        return
    if any(held_key == key for _, held_key, _ in held):
        return  # Re-entry: the thread already holds this lock.
    for held_level, held_key, held_shared in held:
        if held_level == LockLevel.PIN:
            continue
        if held_level < level or (held_level == level and shared and held_shared):
            continue
        _order_violation(
            f"waiting for {name} ({level.name}) while holding {Path(held_key).name} "
            f"({held_level.name}); locks are taken in the order "
            + " > ".join(item.name for item in LockLevel if item != LockLevel.PIN),
            (Path(held_key).name, name),
        )


@contextmanager
def ordered(
    path: str | Path, level: LockLevel, *, shared: bool = False, waits: bool = True
) -> Iterator[None]:
    """Record that this thread holds *path* at *level* for the block.

    With *waits*, first check that waiting for it now keeps the lock order.
    """
    key = _lock_key(path)
    if waits:
        _check_order(key, level, shared)
    held = getattr(_ORDER, "held", None)
    if held is None:
        held = _ORDER.held = []
    entry = (level, key, shared)
    held.append(entry)
    try:
        yield
    finally:
        for index in range(len(held) - 1, -1, -1):
            if held[index] is entry:
                del held[index]
                break


def _waits(timeout: float | None) -> bool:
    return timeout is None or timeout > 0


def touch_handle(handle: BinaryIO) -> None:
    """Set the modification time of the file open as *handle* to now.

    Through the handle, because Windows refuses ``os.utime`` on a path that
    any other handle (this one included) holds open.
    """
    if os.name != "nt":
        os.utime(handle.fileno())
        return
    import msvcrt

    kernel = _windows_api()
    # 100 ns intervals since 1601-01-01, the FILETIME epoch.
    stamp = ctypes.c_uint64(int(time.time() * 10_000_000) + 116_444_736_000_000_000)
    native = msvcrt.get_osfhandle(handle.fileno())
    if not kernel.SetFileTime(native, None, None, ctypes.byref(stamp)):
        raise ctypes.WinError(ctypes.get_last_error())


@contextmanager
def file_lock(
    path: str | Path,
    *,
    timeout: float | None = None,
    level: LockLevel,
    shared: bool = False,
    poll: float = 0.05,
) -> Iterator[None]:
    with (
        ordered(path, level, shared=shared, waits=_waits(timeout)),
        open_lock_file(path, shared=shared) as handle,
    ):
        acquire_handle(handle, timeout=timeout, shared=shared, poll=poll)
        try:
            yield
        finally:
            release_handle(handle)


def exclusive(path: str | Path, *, level: LockLevel, timeout: float = 600.0, poll: float = 0.05):
    """Hold a file exclusively for callers of the original Core lock API."""
    return file_lock(path, timeout=timeout, poll=poll, level=level)


LAKE_LOCK_FILE = "write.lock"
LAKE_LOCK_TIMEOUT = 3600.0


@dataclass
class _HeldLake:
    stack: ExitStack
    users: int = 1


def lake_lock_path(root: str | Path) -> Path:
    return Path(root).expanduser().resolve() / LAKE_LOCK_FILE


@contextmanager
def lake_operation(root: str | Path, *, timeout: float = LAKE_LOCK_TIMEOUT) -> Iterator[None]:
    """Keep a lake in place for the duration of a managed operation."""
    path = lake_lock_path(root).with_name("maintenance.lock")
    if path in getattr(_HELD, "maintenance", ()):
        yield
    else:
        with file_lock(path, timeout=timeout, shared=True, level=LockLevel.LAKE):
            yield


@contextmanager
def lake_maintenance(root: str | Path, *, timeout: float = 0) -> Iterator[None]:
    """Exclude managed readers and writers during operations requiring an idle lake.

    Only the holding thread passes. Other threads of the same process wait like
    other processes, which keeps a dashboard's request threads out of a purge
    it runs in the background; work done under maintenance must not hand lake
    reads or writes to worker threads.
    """
    path = lake_lock_path(root).with_name("maintenance.lock")
    if not hasattr(_HELD, "maintenance"):
        _HELD.maintenance = set()
    active = _HELD.maintenance
    if path in active:
        yield
        return
    with ExitStack() as stack:
        stack.enter_context(file_lock(path, timeout=timeout, level=LockLevel.LAKE))
        active.add(path)
        try:
            yield
        finally:
            active.remove(path)


def lake_files(root: str | Path, *, shared: bool, timeout: float = LAKE_LOCK_TIMEOUT):
    """Guard physical file lifetime, independently of catalog publication."""
    return file_lock(
        lake_lock_path(root).with_name("readers.lock"),
        timeout=timeout,
        shared=shared,
        level=LockLevel.PIN,
    )


def snapshot_lock(
    root: str | Path, snapshot: int, *, shared: bool, timeout: float = LAKE_LOCK_TIMEOUT
):
    path = lake_lock_path(root).parent / "snapshot-locks" / f"{int(snapshot)}.lock"
    return file_lock(path, timeout=timeout, shared=shared, level=LockLevel.PIN)


@contextmanager
def lake_read(root: str | Path) -> Iterator[None]:
    """Protect managed file readers for the duration of the actual scan or copy.

    A lake without its directory yet (nothing has published to it) has no
    catalog files to keep in place, and a read must not create that directory
    or its lock files: it is left to the first write.
    """
    root = Path(root)
    if not root.is_dir():
        yield
        return
    with lake_operation(root):
        if not (root / "catalog.sqlite").is_file():
            yield
        else:
            with lake_files(root, shared=True):
                yield


def holds_lake_lock(root: str | Path) -> bool:
    """Whether the calling thread holds the lake lock of the lake at *root*."""
    return str(lake_lock_path(root)) in getattr(_HELD, "lakes", {})


@contextmanager
def lake_lock(
    root: str | Path,
    *,
    timeout: float = LAKE_LOCK_TIMEOUT,
    poll: float = 0.05,
    on_wait: Callable[[Path], None] | None = None,
) -> Iterator[bool]:
    """Hold the lake lock. Nested calls in the owning thread reuse its handle."""
    path = lake_lock_path(root)
    key = str(path)
    if not hasattr(_HELD, "lakes"):
        _HELD.lakes = {}
    lakes = _HELD.lakes
    held = lakes.get(key)
    took = held is None
    if held is None:
        started = time.monotonic()
        with ExitStack() as stack:
            stack.enter_context(lake_operation(root, timeout=timeout))
            stack.enter_context(ordered(path, LockLevel.WRITE, waits=_waits(timeout)))
            handle = stack.enter_context(open_lock_file(path))
            acquire_handle(
                handle,
                timeout=max(0.0, timeout - (time.monotonic() - started)),
                poll=poll,
                on_wait=None if on_wait is None else lambda: on_wait(path),
            )
            stack.callback(release_handle, handle)
            held = lakes[key] = _HeldLake(stack.pop_all())
    else:
        held.users += 1
    try:
        yield took
    finally:
        held.users -= 1
        if held.users == 0:
            lakes.pop(key, None)
            held.stack.close()


#: How long a blocking acquire may wait before it reports a stall instead of
#: waiting on. Generous on purpose: the point is to catch a holder that has
#: hung, not to break the queue behind a legitimately long compact. A *crashed*
#: holder never gets here — the kernel releases its lock as the process dies —
#: so anything that reaches this deadline is alive and stuck, which is the case
#: that used to park every later command forever with nothing on screen.
DEFAULT_LOCK_WAIT_SECONDS = 3600.0

#: How long a blocking acquire waits before it says anything. The announcement
#: exists so a long wait does not read as a hang; sub-second queueing is not a
#: wait anyone is wondering about. Several of these locks *are* the per-request
#: rate limiter — a source's pacing lock ``<name>.lock`` is taken and released
#: around every single request — so announcing on first contention put a line in
#: the log for each one: measured at 47 lines in the first 4.5 minutes of one
#: paced backfill, none of them progress. That buries exactly
#: what the progress logging exists to surface, for the same reason httpx is
#: pinned to WARNING.
QUIET_LOCK_WAIT_SECONDS = 3.0

IS_WINDOWS = sys.platform == "win32"

# Generic locks are deliberately non-reentrant within one thread.
_LOCK_STATE = threading.local()


def _lock_key(path: Path | str) -> str:
    return os.path.abspath(os.fspath(path))


def _held_count(path: Path | str) -> int:
    held = getattr(_LOCK_STATE, "held", None)
    if not held:
        return 0
    key = _lock_key(path)
    entry = held.get(key)
    if entry is None:
        return 0
    pid, count = entry
    # A fork copies thread-local state into the child, but not the logical
    # owner of this process-local marker.  Discard inherited entries there;
    # the kernel lock remains the authority across processes.
    if pid != os.getpid():
        held.pop(key, None)
        return 0
    return count


def _mark_held(path: Path | str) -> None:
    held = getattr(_LOCK_STATE, "held", None)
    if held is None:
        held = {}
        _LOCK_STATE.held = held
    key = _lock_key(path)
    _pid, count = held.get(key, (os.getpid(), 0))
    held[key] = (os.getpid(), count + 1)


def _unmark_held(path: Path | str) -> None:
    held = getattr(_LOCK_STATE, "held", None)
    if not held:
        return
    key = _lock_key(path)
    entry = held.get(key)
    if entry is None or entry[0] != os.getpid():
        return
    if entry[1] <= 1:
        held.pop(key, None)
    else:
        held[key] = (entry[0], entry[1] - 1)


# ------------------------------------------------------------ holder notes
#
# "waiting for compact.lock — held by another process" was all a queued command
# could say, and on the real lake that was not enough: a 1-hour wait on
# 2026-10-11 timed out and failed an events run, and no log could tell which
# process had held the lock. Locks taken with ``record_holder=True`` keep a
# small JSON note beside the lock file naming the holder, written right after
# acquiring and removed right before releasing — so a holder can only ever
# remove its own note, never its successor's. The note is advisory: the kernel
# lock stays the only authority, and a note that cannot be written or read
# changes nothing about who gets the lock.

#: Appended to the lock file's name. Not ``*.lock``, so the stale-lock sweep
#: in ``staging_cleanup`` never mistakes a note for a lock.
HOLDER_SUFFIX = ".holder.json"

_COMMAND_CHARS = 240


def _wait_for_lock(label: str, path: Path) -> contextlib.AbstractContextManager:
    return hooks.wait_scope(label, lambda: f"{path.name}: {_held_by(path)}")


def holder_path(path: Path | str) -> Path:
    path = Path(path)
    return path.with_name(path.name + HOLDER_SUFFIX)


def _command_line() -> str:
    argv = list(sys.argv) or [sys.executable]
    head = Path(argv[0]).name
    if head == "-c":
        head = "python -c"
    elif head == "__main__.py":
        # ``python -m <package> ...`` puts the package's __main__ path here.
        head = f"python -m {Path(argv[0]).parent.name}"
    command = hooks.redact(" ".join([head, *(shlex.quote(str(arg)) for arg in argv[1:])]))
    if len(command) > _COMMAND_CHARS:
        command = command[: _COMMAND_CHARS - 1] + "…"
    return command


def _write_holder(path: Path) -> None:
    try:
        activity = hooks.holder_activity()
    except Exception:  # noqa: BLE001 — a note must never fail the lock
        activity = None
    record = {
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "command": _command_line(),
        "activity": activity,
        "thread": threading.current_thread().name,
        "kernel": _kernel_id(),
        "acquired_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    target = holder_path(path)
    # Written in place, not swapped in: only the lock holder ever writes the
    # note, so there is no writer race, and a reader that catches it half
    # written gets invalid JSON, which ``read_holder`` treats as "no note".
    try:
        target.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    except OSError:
        logger.debug("could not write holder note %s", target, exc_info=True)


def _kernel_id() -> str:
    from equitylake_core.lock_domain import kernel_id

    return kernel_id()


def _warn_foreign_holder(path: Path) -> None:
    """A note left under another kernel means its writer may still hold the lock.

    Notes are removed on release, and a lock is only seen within the kernel
    that granted it, so taking a lock whose note names another kernel's live
    holder is the sign of two machines sharing a filesystem that passes no
    locks (a Docker Desktop host mount, SMB). Ours cannot tell for sure: a
    holder there that crashed leaves its note too.
    """
    try:
        record = json.loads(holder_path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    kernel = record.get("kernel") if isinstance(record, dict) else None
    if not isinstance(kernel, str) or kernel == _kernel_id():
        return
    logger.warning(
        "Took %s, but its holder note names a process under another kernel "
        "(pid %s on %s, since %s) that has not released it. File locks are not "
        "shared between that machine or VM and this one, so both may now hold "
        "it. Run every process that writes this data root on one side; if that "
        "process crashed, ignore this.",
        path,
        record.get("pid"),
        record.get("host"),
        record.get("acquired_at"),
    )


def _clear_holder(path: Path) -> None:
    # Still under the lock: nobody else can have written the note since we
    # acquired, so whatever is there is ours (or a dead holder's) to remove.
    with contextlib.suppress(OSError):
        holder_path(path).unlink(missing_ok=True)


def _pid_alive(pid: int) -> bool:
    if IS_WINDOWS:
        # os.kill(pid, 0) terminates the process on Windows. Wait on the
        # process handle instead, so a note left by an exited process is stale.
        from equitylake_core.windows_process import pid_alive

        return pid_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


def read_holder(path: Path | str) -> dict | None:
    """The holder note for lock *path*, or None when absent, unreadable or stale.

    A note left by a process that died on this host is stale: the kernel
    already released its lock, so the note no longer names the holder.
    """
    try:
        record = json.loads(holder_path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(record, dict) or not isinstance(record.get("pid"), int):
        return None
    if record.get("host") == socket.gethostname() and not _pid_alive(record["pid"]):
        return None
    return record


def describe_holder(path: Path | str) -> str | None:
    """One line naming who holds lock *path*, from its holder note."""
    record = read_holder(path)
    if record is None:
        return None
    pid = record["pid"]
    if pid == os.getpid() and record.get("host") == socket.gethostname():
        who = f"another thread of this process ({record.get('thread') or 'unnamed'})"
    else:
        who = f"pid {pid}"
        host = record.get("host")
        if host and host != socket.gethostname():
            who += f" on {host}"
    parts = [who]
    activity = record.get("activity")
    if activity:
        parts.append(f"step {activity}")
    since = record.get("acquired_at")
    if isinstance(since, str):
        try:
            started = datetime.fromisoformat(since)
            held = (datetime.now(timezone.utc) - started).total_seconds()
            local = started.astimezone().strftime("%Y-%m-%d %H:%M:%S")
            parts.append(f"since {local} ({_hms(max(held, 0.0))})")
        except ValueError:
            pass
    command = record.get("command")
    if command:
        parts.append(f"`{command}`")
    return hooks.redact(", ".join(parts))


def _held_by(path: Path) -> str:
    holder = describe_holder(path)
    if holder:
        return f"held by {holder}"
    return "held by another process or another thread of this run"


def _still_at(handle: IO, path: Path) -> bool:
    """True when *handle* is still the file at *path*.

    Windows cannot unlink a file another handle has open, so only POSIX can
    end up holding a lock on a file that is no longer at its path.
    """
    if IS_WINDOWS:
        return True
    try:
        named = os.stat(path)
    except FileNotFoundError:
        return False
    opened = os.fstat(handle.fileno())
    return (named.st_dev, named.st_ino) == (opened.st_dev, opened.st_ino)


@contextlib.contextmanager
def exclusive_lock(
    path: Path | str,
    *,
    blocking: bool = True,
    timeout: float | None = None,
    record_holder: bool = False,
    level: LockLevel,
) -> Iterator[IO]:
    """Hold an exclusive lock on *path* for the duration of the block.

    Creates the lock file (and its parent directory) if needed. With
    ``blocking=False`` a lock already held elsewhere raises
    :class:`LockUnavailable` instead of waiting. With ``timeout`` set, a
    blocking acquire polls until the deadline and then raises the same error.
    ``record_holder=True`` keeps a holder note beside the lock while it is
    held (see :func:`describe_holder`); leave it off for per-request locks.
    *level* places the lock in the lock order (see :class:`LockLevel`). It has no
    default, so a new lock cannot take a place nobody chose.
    """
    path = Path(path)
    if _held_count(path):
        # Do not let an accidental nested generic lock deadlock this thread.
        # ``lake_mutation_lock`` handles the one intentional nested case below.
        raise LockUnavailable(str(path))
    with ordered(path, level, waits=blocking and _waits(timeout)):
        yield from _exclusive_lock(path, blocking, timeout, record_holder)


def _exclusive_lock(
    path: Path, blocking: bool, timeout: float | None, record_holder: bool
) -> Iterator[IO]:
    while True:
        with open_lock_file(path) as handle:
            if blocking:
                # Try once without waiting, so queuing can be announced. A blocking
                # acquire is otherwise indistinguishable from a hang: no output, no
                # deadline, and the reason (someone else holds this) never said.
                try:
                    acquire_handle(handle, blocking=False)
                except LockUnavailable:
                    queued_at = time.monotonic()
                    # Wait out the routine queueing quietly, and only announce what
                    # is left — see QUIET_LOCK_WAIT_SECONDS.
                    grace = (
                        QUIET_LOCK_WAIT_SECONDS
                        if timeout is None
                        else min(QUIET_LOCK_WAIT_SECONDS, timeout)
                    )
                    try:
                        acquire_handle(handle, blocking=True, timeout=grace)
                    except LockUnavailable:
                        if timeout is not None and grace >= timeout:
                            raise
                        # flock conflicts between file handles, not processes:
                        # another thread of this same run queues here too (lanes
                        # sharing a source's one connection), and
                        # blaming "another process" sent people hunting for one.
                        # A holder note, when there is one, names it outright.
                        logger.info(
                            "waiting for %s — %s (up to %s)",
                            path.name,
                            _held_by(path),
                            _hms(timeout) if timeout is not None else "indefinitely",
                        )
                        try:
                            with _wait_for_lock(f"lock {path.name}", path):
                                acquire_handle(
                                    handle,
                                    blocking=True,
                                    timeout=None if timeout is None else timeout - grace,
                                )
                        except LockUnavailable as exc:
                            raise LockUnavailable(
                                f"{path}: timed out acquiring lock after "
                                f"{_hms(time.monotonic() - queued_at)}; {_held_by(path)}"
                            ) from exc
                        # Closes the announced wait, so a log says how long the
                        # queue actually cost instead of leaving it to be inferred.
                        logger.info(
                            "acquired %s after waiting %s",
                            path.name,
                            _hms(time.monotonic() - queued_at),
                        )
            else:
                try:
                    acquire_handle(handle, timeout=0)
                except LockTimeout as exc:
                    raise LockBusy(f"{handle.name}: lock is held") from exc
            if not _still_at(handle, path):
                # The stale-lock sweep unlinked this file while we waited on it.
                # A lock on a nameless inode excludes nobody: the next opener
                # creates a fresh file and takes its lock too. Start over on it.
                release_handle(handle)
                continue
            _mark_held(path)
            if record_holder:
                _warn_foreign_holder(path)
                _write_holder(path)
            try:
                yield handle
            finally:
                try:
                    if record_holder and not handle.closed:
                        _clear_holder(path)
                    release_handle(handle)
                finally:
                    _unmark_held(path)
            return


def is_locked(path: Path | str) -> bool:
    """True when someone currently holds the lock on *path*.

    A missing lock file counts as unlocked and is *not* created by the probe.
    """
    path = Path(path)
    if not path.exists():
        return False
    try:
        with exclusive_lock(path, blocking=False, level=LockLevel.LEAF):
            return False
    except LockUnavailable:
        return True
    except OSError:
        # Windows can deny the open itself while another handle holds the file.
        # "Cannot even look at it" is indistinguishable from "held", and the
        # callers (skip this run / keep this lock file) want the same answer.
        return True


def _hms(seconds: float) -> str:
    total = int(seconds)
    if total >= 3600:
        return f"{total // 3600}h{(total % 3600) // 60:02d}m"
    if total >= 60:
        return f"{total // 60}m{total % 60:02d}s"
    return f"{total}s"


@contextlib.contextmanager
def lake_mutation_lock(
    root: Path | str,
    *,
    blocking: bool = True,
    timeout: float | None = DEFAULT_LOCK_WAIT_SECONDS,
) -> Iterator[None]:
    """Hold the lake lock at *root* for a read-modify-write of the lake.

    Every writable catalog connection holds it, and so does every
    read-modify-write of the lake (compact, retention, repairs, ledger
    records), so no path can count itself the lake's writer without it.

    Re-entrant for the thread holding it (a writable catalog opened inside
    takes the same lock). The outermost holder leaves a holder note beside
    the lock, so a queued writer can say who it waits for.
    """
    path = lake_lock_path(root)
    queued: list[float] = []

    wait = 0.0 if not blocking else (timeout if timeout is not None else float("inf"))
    with contextlib.ExitStack() as stack:
        try:
            with contextlib.ExitStack() as pending:

                def announce(_path: Path) -> None:
                    queued.append(time.monotonic())
                    pending.enter_context(_wait_for_lock("lake write lock", path))
                    logger.info(
                        "waiting for the lake lock — %s (up to %s)",
                        _held_by(path),
                        _hms(timeout) if timeout is not None else "indefinitely",
                    )

                took = stack.enter_context(
                    lake_lock(root, timeout=wait, on_wait=announce if blocking else None)
                )
        except LockUnavailable as exc:
            raise LockUnavailable(
                f"{path}: timed out acquiring lock ({exc}); {_held_by(path)}"
            ) from exc
        if queued:
            logger.info(
                "acquired the lake lock after waiting %s", _hms(time.monotonic() - queued[0])
            )
        if took:
            _write_holder(path)
        owner_pid = os.getpid()
        try:
            yield None
        finally:
            if took and os.getpid() == owner_pid:
                _clear_holder(path)
