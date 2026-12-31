"""One local batch slot across data roots. Only macOS supplies these counters.

A job runs under :func:`batch_slot`. A program that starts its job in a child process, and
must not be stopped with it, takes :func:`hold_slot` instead, gives the child
:func:`child_environment`, and asks a :class:`MemoryGuard` when to stop it.
"""

from __future__ import annotations

import contextlib
import ctypes
import os
import signal
import stat
import sys
import threading
import time
from collections.abc import Iterator
from functools import lru_cache
from pathlib import Path

__all__ = [
    "MemoryGuard",
    "batch_slot",
    "child_environment",
    "hold_slot",
    "memory_pressure",
    "process_memory",
    "stopped_for_memory",
]

_OWNER = "EQUITYLAKE_BATCH_OWNER"
#: The running job's budget in MiB, from which its database connections take their default.
_LIMIT = "EQUITYLAKE_BATCH_LIMIT_MIB"
#: Set to 0 to run without the shared slot and its memory budget.
_SWITCH = "EQUITYLAKE_BATCH_SLOT"
_MIB = 1024**2
#: macOS pressure levels: 1 normal, 2 warning, 4 critical.
_NORMAL, _CRITICAL = 1, 4
#: How long a large job's start waits for other programs to leave the warning level.
#: Longer gains little: a machine in use can stay there all day.
_PATIENCE = 60
#: How long pressure stays critical before the job gives way.
_GRACE = 10
#: A job whose budget is at most this share of memory runs beside a large one, in one
#: of the small slots. It starts at the warning level too, and is the first to give way.
_SMALL_SHARE = 8
#: How many small jobs run at once: with a large one they stay within 3/4 of memory.
_SMALL_SLOTS = 2
_SMALL_GRACE = 3
_local = threading.local()
#: Why the guard of this process's slot interrupted it.
_stopped: str | None = None


@lru_cache(maxsize=1)
def _lib():
    return ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)


def memory_pressure() -> int:
    """The macOS memory pressure level: 1 normal, 2 warning, 4 critical."""
    result = ctypes.c_int()
    size = ctypes.c_size_t(ctypes.sizeof(result))
    if ctypes.CDLL(None).sysctlbyname(
        b"kern.memorystatus_vm_pressure_level", ctypes.byref(result), ctypes.byref(size), None, 0
    ):
        raise OSError("cannot read macOS memory pressure")
    return result.value


def _children(pid: int) -> list[int]:
    capacity = 64
    while True:
        buf = (ctypes.c_int * capacity)()
        n = _lib().proc_listchildpids(pid, buf, ctypes.sizeof(buf))
        if n < capacity:
            return buf[: max(0, n)]
        capacity *= 2


def _tree(pid: int) -> Iterator[int]:
    stack = [pid]
    seen = set()
    while stack:
        current = stack.pop()
        if current > 0 and current not in seen:
            seen.add(current)
            yield current
            stack.extend(_children(current))


def process_memory(pid: int) -> tuple[int, int]:
    """Resident and charged bytes of a process and all its descendants, on macOS."""
    # rusage_info_v4: resident_size and phys_footprint after the 16-byte UUID
    # and six 64-bit counters. A child can disappear between the two calls.
    rss = footprint = 0
    for child in _tree(pid):
        stats = (ctypes.c_uint64 * 128)()
        if _lib().proc_pid_rusage(child, 4, ctypes.byref(stats)) == 0:
            rss += stats[8]
            footprint += stats[9]
        elif child == pid:
            raise OSError("cannot read process memory counters")
    return rss, footprint


def _memory_mib() -> int:
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // _MIB


def _is_small(limit_mib: int | None) -> bool:
    return limit_mib is not None and limit_mib * _SMALL_SHARE <= _memory_mib()


def _lock_file() -> Path:
    # _CS_DARWIN_USER_TEMP_DIR stays the same when a child overrides TMPDIR.
    root = os.confstr(65537)
    if not root:
        raise OSError("macOS user temporary directory unavailable")
    return Path(root) / f"equity-batch-{os.getuid()}.lock"


def _slot_files(limit_mib: int | None) -> list[Path]:
    path = _lock_file()
    if not _is_small(limit_mib):
        return [path]
    # The first keeps the name earlier versions use, so they and this one see each other.
    names = ["small", *(f"small-{n}" for n in range(2, _SMALL_SLOTS + 1))]
    return [path.with_name(f"{path.stem}-{name}{path.suffix}") for name in names]


def _open_slot(path: Path) -> int:
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
        os.close(fd)
        raise OSError("unsafe batch lock")
    return fd


def _unlock(fd: int) -> None:
    import fcntl

    fcntl.flock(fd, fcntl.LOCK_UN)


def _lock_one(fds: list[int]) -> int | None:
    import fcntl

    for fd in fds:
        with contextlib.suppress(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
    return None


@contextlib.contextmanager
def _acquire(
    timeout: float, patience: float = _PATIENCE, *, limit_mib: int | None = None
) -> Iterator[None]:
    fds: list[int] = []
    try:
        for path in _slot_files(limit_mib):
            fds.append(_open_slot(path))
        if _is_small(limit_mib):
            patience = 0
        start = time.monotonic()
        end, calm = start + timeout, start + min(patience, timeout)
        while True:
            held = _lock_one(fds)
            if held is not None:
                # A warning is common on a machine in use, so it only delays a large start.
                level = memory_pressure()
                if level == _NORMAL or (level < _CRITICAL and time.monotonic() >= calm):
                    break
                _unlock(held)
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("batch slot busy or memory pressure critical")
            time.sleep(min(0.5, remaining))
        yield
    finally:
        for fd in fds:
            os.close(fd)


class MemoryGuard:
    """Says when a job and its children must stop, for whoever can stop them.

    They must when they pass *limit_mib*, or when memory pressure stays critical. A small
    job gives way to that pressure sooner than a large one. Ask often: how long the
    pressure has lasted is measured between the calls.
    """

    def __init__(self, pid: int, limit_mib: int) -> None:
        self.pid = pid
        self.limit_mib = limit_mib
        self._grace = _SMALL_GRACE if _is_small(limit_mib) else _GRACE
        self._critical_since: float | None = None

    def breach(self) -> str | None:
        """Why the job must stop now, or None. Raises ``OSError`` if memory cannot be read."""
        rss, footprint = process_memory(self.pid)
        level = memory_pressure()
        now = time.monotonic()
        if level < _CRITICAL:
            self._critical_since = None
        elif self._critical_since is None:
            self._critical_since = now
        lasting = self._critical_since is not None and now - self._critical_since >= self._grace
        if max(rss, footprint) <= self.limit_mib * _MIB and not lasting:
            return None
        return (
            f"rss={rss // _MIB} MiB footprint={footprint // _MIB} MiB "
            f"budget={self.limit_mib} MiB pressure={level}"
        )


def stopped_for_memory() -> str | None:
    """What the guard of the last :func:`batch_slot` of this process measured when it
    interrupted the job, or None: the job sees only an ordinary interrupt."""
    return _stopped


def _watch(guard: MemoryGuard, stop: threading.Event) -> None:
    global _stopped
    while not stop.wait(0.1):
        try:
            reason = guard.breach()
        except OSError as exc:
            reason = str(exc)
        if reason is None:
            continue
        if not stop.is_set():
            _stopped = reason
            print(f"Batch interrupted by memory guard ({reason})", file=sys.stderr, flush=True)
            os.kill(guard.pid, signal.SIGINT)
        return


def _check(timeout: float, limit_mib: int) -> None:
    if not 0 <= timeout < float("inf") or not isinstance(limit_mib, int) or limit_mib < 1:
        raise ValueError("invalid batch timeout or memory limit")


def _needs_no_slot() -> bool:
    """Whether there is no slot here, or this process already runs inside one."""
    if sys.platform != "darwin" or os.environ.get(_SWITCH) == "0":
        return True
    pid = os.getpid()
    if getattr(_local, "pid", None) == pid:
        return True
    owner = os.environ.get(_OWNER, "")
    if not (owner.isdecimal() and len(owner) <= 10 and 1 < int(owner) < 2**31):
        return False
    return int(owner) != pid and pid in _tree(int(owner))


def child_environment(limit_mib: int) -> dict[str, str]:
    """What tells a child process that this process holds the slot it runs in, and its budget.

    Put it in the child's environment only. In this process's own it would lend the slot to
    every other child.
    """
    return {_OWNER: str(os.getpid()), _LIMIT: str(limit_mib)}


@contextlib.contextmanager
def hold_slot(*, timeout: float, limit_mib: int) -> Iterator[None]:
    """Take the slot :func:`batch_slot` takes, for a job in a child process.

    Nothing is watched and this process's environment stays as it is: the caller stops the
    child when a :class:`MemoryGuard` says so. Raises ``TimeoutError`` when the slot stays
    busy or memory pressure critical.
    """
    _check(timeout, limit_mib)
    if _needs_no_slot():
        yield
        return
    with _acquire(timeout, limit_mib=limit_mib):
        yield


@contextlib.contextmanager
def batch_slot(*, timeout: float = 3600, limit_mib: int | None = None) -> Iterator[None]:
    """Serialize a foreground job and its children on macOS.

    Enter after claiming the application job, before any expensive read. Reuse
    a parent's budget only in its actual descendants. The monitor requests
    normal interruption so transaction rollback and job cleanup can run: when the
    job passes *limit_mib* (default: half of the machine's memory), or when memory
    pressure stays critical. Pressure at the warning level only delays the start, by at
    most a minute. A job whose *limit_mib* is at most an eighth of the machine's memory
    takes one of two small slots instead: it waits neither for a large job nor at the
    warning level, and gives way first.
    ``EQUITYLAKE_BATCH_SLOT=0`` in the environment turns all of it off.
    """
    if limit_mib is None:
        limit_mib = _memory_mib() // 2 if sys.platform == "darwin" else 1
    _check(timeout, limit_mib)
    if _needs_no_slot():
        yield
        return
    owner = os.environ.get(_OWNER)
    with _acquire(timeout, limit_mib=limit_mib):
        pid = os.getpid()
        if max(process_memory(pid)) > limit_mib * _MIB:
            raise MemoryError("process already over batch memory limit")
        global _stopped
        _stopped = None
        stop = threading.Event()
        monitor = threading.Thread(
            target=_watch,
            args=(MemoryGuard(pid, limit_mib), stop),
            daemon=True,
            name="batch-memory",
        )
        monitor.start()
        try:
            _local.pid = pid
            os.environ.update(child_environment(limit_mib))
            yield
        finally:
            stop.set()
            monitor.join()
            _local.pid = None
            os.environ.pop(_LIMIT, None)
            if owner is None:
                os.environ.pop(_OWNER, None)
            else:
                os.environ[_OWNER] = owner
