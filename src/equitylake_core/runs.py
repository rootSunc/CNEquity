"""Run locks, and the rule that tells a running run from an interrupted one.

A run holds ``<root>/locks/<run>.lock`` for as long as it works. The kernel
releases the lock the moment the process dies, however it dies, so "is the
lock held" is the liveness test: no pid guesses, no timeouts measured against
a run that may legitimately take hours. The same lock also keeps two processes
from running the same named job at once.

Each market keeps its own run records (when a run started, what it did); this
module only answers whether the owner of a record that has not finished is
still there (:func:`run_state`).
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

from equitylake_core import hooks
from equitylake_core.lock import (
    DEFAULT_LOCK_WAIT_SECONDS,
    LockLevel,
    LockUnavailable,
    _held_count,
    describe_holder,
    exclusive_lock,
    is_locked,
)
from equitylake_core.lock_domain import overlapping_kernels, record_kernel

__all__ = [
    "held_elsewhere",
    "held_here",
    "is_run_locked",
    "reentrant_run_lock",
    "run_lock",
    "run_state",
    "RunLockError",
    "RunState",
    "UNLOCKED_RUN_GRACE_SECONDS",
]

#: How long an unlocked, unfinished run is given before it counts as
#: interrupted. It only covers the gap between writing the start record and
#: taking the lock, so a minute is generous; liveness itself is the lock.
UNLOCKED_RUN_GRACE_SECONDS = 60.0

RunState = Literal["running", "starting", "interrupted"]


class RunLockError(RuntimeError):
    """Another process holds the run lock."""


def lock_path(root: Path, run_id: str) -> Path:
    """The lock file for *run_id* under *root*."""
    return Path(root) / "locks" / f"{run_id}.lock"


def is_run_locked(root: Path, run_id: str) -> bool:
    """True when a process currently holds *run_id*'s lock."""
    return is_locked(lock_path(root, run_id))


def held_here(root: Path, run_id: str) -> bool:
    """True when this thread already holds *run_id*'s lock."""
    return bool(_held_count(lock_path(root, run_id)))


def held_elsewhere(root: Path, run_id: str) -> bool:
    """True when *run_id*'s lock is held, but not by this thread."""
    return not held_here(root, run_id) and is_run_locked(root, run_id)


def run_state(
    root: Path,
    run_id: str,
    *,
    last_activity: datetime,
    grace: float = UNLOCKED_RUN_GRACE_SECONDS,
    now: datetime | None = None,
) -> RunState:
    """What became of an unfinished run: held lock, just started, or gone.

    *last_activity* is the latest sign of life the market recorded (at least
    the start time). ``starting`` means unlocked but within *grace* of it.
    """
    if is_run_locked(root, run_id):
        return "running"
    now = now or datetime.now(timezone.utc)
    if last_activity <= now - timedelta(seconds=max(0.0, grace)):
        return "interrupted"
    return "starting"


@contextlib.contextmanager
def run_lock(
    root: Path,
    run_id: str,
    *,
    blocking: bool = False,
    timeout: float | None = DEFAULT_LOCK_WAIT_SECONDS,
) -> Iterator[None]:
    """Exclusive lock scoped to *run_id* (or a job name shared by many runs).

    Non-blocking by default (contention should fail loud); ``blocking=True``
    queues instead. A blocking wait is bounded: a crashed holder releases its
    lock as the kernel reaps it, so a lock still held after the deadline is
    held by a process that is alive and stuck.
    """
    path = lock_path(root, run_id)
    started = time.monotonic()
    with contextlib.ExitStack() as stack:
        try:
            stack.enter_context(
                exclusive_lock(
                    path,
                    blocking=blocking,
                    timeout=timeout,
                    record_holder=True,
                    level=LockLevel.JOB,
                )
            )
        except LockUnavailable as exc:
            waited = time.monotonic() - started
            if blocking and timeout is not None and waited >= timeout:
                raise RunLockError(_stalled_message(run_id, path, waited)) from exc
            message = hooks.run_busy(run_id) or (
                f"Run {run_id} is locked by another process; wait for it to finish before retrying."
            )
            holder = describe_holder(path)
            if holder:
                message += f" Held by {holder}."
            raise RunLockError(message) from exc
        _note_kernel(path.parent)
        try:
            yield
        finally:
            record_kernel(path.parent)


logger = logging.getLogger(__name__)
_WARNED_KERNELS: set[str] = set()


def _note_kernel(lock_dir: Path) -> None:
    """Record this kernel's use of *lock_dir*; warn once if another overlaps."""
    record_kernel(lock_dir)
    others = overlapping_kernels(lock_dir)
    if not others or str(lock_dir) in _WARNED_KERNELS:
        return
    _WARNED_KERNELS.add(str(lock_dir))
    seen = "; ".join(
        f"{use.host} ({use.platform}) {use.first_seen:%Y-%m-%d %H:%M}–{use.last_seen:%Y-%m-%d %H:%M} UTC"
        for use in others
    )
    logger.warning(
        "This data root has been used from more than one machine or VM in the same period (%s). "
        "File locks only keep processes apart within one kernel, unless the filesystem "
        "passes locks on (NFSv4 between Linux hosts does; Docker Desktop and OrbStack "
        "host mounts and SMB do not). Run every process that writes it on one side.",
        seen,
    )


def _stalled_message(run_id: str, path: Path, waited: float) -> str:
    holder = describe_holder(path)
    held_by = f"It is held by {holder}. " if holder else ""
    return (
        f"Gave up waiting for the {run_id} lock after {int(waited)}s. {held_by}"
        f"A crashed holder would have released it immediately, so {path} is held "
        "by a process that is alive and stuck. Find it with "
        f"`lsof {path}` (or `fuser {path}`), then stop it or wait for it; "
        f"{hooks.status_command()} shows what that run was doing."
    )


#: Run locks this process holds, path -> owning thread. Process-wide because
#: the file lock is: a registry per caller would let a second caller in this
#: process be told "another process holds it", which is certainly wrong.
_HELD_RUN_LOCKS: dict[str, int] = {}
_HELD_RUN_LOCKS_GUARD = threading.Lock()


@contextlib.contextmanager
def reentrant_run_lock(root: Path, run_id: str) -> Iterator[None]:
    """Hold *run_id*'s lock, or pass through if this thread already holds it."""
    path = str(lock_path(root, run_id))
    owner = threading.get_ident()
    with _HELD_RUN_LOCKS_GUARD:
        held_by = _HELD_RUN_LOCKS.get(path)
    if held_by == owner:
        yield
        return
    if held_by is not None:
        raise RunLockError(
            f"Run {run_id} is locked by another thread in this process "
            f"(thread {held_by}). This is a bug in the caller, not contention: "
            "run locks are not shared between threads."
        )
    with run_lock(root, run_id, blocking=False):
        with _HELD_RUN_LOCKS_GUARD:
            _HELD_RUN_LOCKS[path] = owner
        try:
            yield
        finally:
            with _HELD_RUN_LOCKS_GUARD:
                _HELD_RUN_LOCKS.pop(path, None)
