"""One local batch slot across data roots. Only macOS supplies these counters."""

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

__all__ = ["batch_slot"]

_OWNER = "EQUITYLAKE_BATCH_OWNER"
#: The running job's budget in MiB, from which its database connections take their default.
_LIMIT = "EQUITYLAKE_BATCH_LIMIT_MIB"
#: Set to 0 to run without the shared slot and its memory budget.
_SWITCH = "EQUITYLAKE_BATCH_SLOT"
_MIB = 1024**2
#: macOS pressure levels: 1 normal, 2 warning, 4 critical.
_NORMAL, _CRITICAL = 1, 4
#: How long a start waits for other programs to leave the warning level.
_PATIENCE = 300
#: How long pressure stays critical before the job gives way.
_GRACE = 10
#: A job whose budget is at most this share of memory runs beside a large one, in a
#: slot of its own, and is the first to give way.
_SMALL_SHARE = 8
_SMALL_GRACE = 3
_local = threading.local()


@lru_cache(maxsize=1)
def _lib():
    return ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)


def _pressure() -> int:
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


def _memory(pid: int) -> tuple[int, int]:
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


@contextlib.contextmanager
def _acquire(
    timeout: float, patience: float = _PATIENCE, *, limit_mib: int | None = None
) -> Iterator[None]:
    import fcntl

    path = _lock_file()
    if _is_small(limit_mib):
        path = path.with_name(f"{path.stem}-small{path.suffix}")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise OSError("unsafe batch lock")
        start = time.monotonic()
        end, calm = start + timeout, start + min(patience, timeout)
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                # A warning is common on a machine in use, so it only delays the start.
                level = _pressure()
                if level == _NORMAL or (level < _CRITICAL and time.monotonic() >= calm):
                    break
                fcntl.flock(fd, fcntl.LOCK_UN)
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("batch slot busy or memory pressure critical")
            time.sleep(min(0.5, remaining))
        yield
    finally:
        os.close(fd)


def _watch(pid: int, budget: int, stop: threading.Event, grace: float = _GRACE) -> None:
    critical_since = None
    while not stop.wait(0.1):
        try:
            rss, footprint = _memory(pid)
            level = _pressure()
            if level < _CRITICAL:
                critical_since = None
            elif critical_since is None:
                critical_since = time.monotonic()
            if max(rss, footprint) <= budget:
                if critical_since is None or time.monotonic() - critical_since < grace:
                    continue
            reason = f"rss={rss // _MIB} MiB footprint={footprint // _MIB} MiB pressure={level}"
        except OSError as exc:
            reason = str(exc)
        if not stop.is_set():
            print(f"Batch interrupted by memory guard ({reason})", file=sys.stderr, flush=True)
            os.kill(pid, signal.SIGINT)
        return


@contextlib.contextmanager
def batch_slot(*, timeout: float = 3600, limit_mib: int | None = None) -> Iterator[None]:
    """Serialize a foreground job and its children on macOS.

    Enter after claiming the application job, before any expensive read. Reuse
    a parent's budget only in its actual descendants. The monitor requests
    normal interruption so transaction rollback and job cleanup can run: when the
    job passes *limit_mib* (default: half of the machine's memory), or when memory
    pressure stays critical. Pressure at the warning level only delays the start.
    A job whose *limit_mib* is at most an eighth of the machine's memory takes a second
    slot, so a short job need not wait for a long one; it gives way first.
    ``EQUITYLAKE_BATCH_SLOT=0`` in the environment turns all of it off.
    """
    if (
        sys.platform != "darwin"
        or os.environ.get(_SWITCH) == "0"
        or getattr(_local, "pid", None) == os.getpid()
    ):
        yield
        return
    if limit_mib is None:
        limit_mib = _memory_mib() // 2
    if not 0 <= timeout < float("inf") or not isinstance(limit_mib, int) or limit_mib < 1:
        raise ValueError("invalid batch timeout or memory limit")
    owner = os.environ.get(_OWNER)
    if owner and owner.isdecimal() and 1 < int(owner) < 2**31:
        if int(owner) != os.getpid() and os.getpid() in _tree(int(owner)):
            yield
            return
    with _acquire(timeout, limit_mib=limit_mib):
        pid = os.getpid()
        if max(_memory(pid)) > limit_mib * _MIB:
            raise MemoryError("process already over batch memory limit")
        stop = threading.Event()
        monitor = threading.Thread(
            target=_watch,
            args=(pid, limit_mib * _MIB, stop, _SMALL_GRACE if _is_small(limit_mib) else _GRACE),
            daemon=True,
            name="batch-memory",
        )
        monitor.start()
        try:
            _local.pid = pid
            os.environ[_OWNER] = str(pid)
            os.environ[_LIMIT] = str(limit_mib)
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
