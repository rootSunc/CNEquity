"""The lock a scheduled or panel job holds on its schedule group.

The daily and events jobs started from the operations page or its timer hold
``{name}.scheduler.lock`` for their whole run, so two of them never work one
session. It is an operating-system file lock: the kernel lets go of it however
its process ends, so nothing has to judge later whether a recorded owner is
still alive. The directory-and-marker lock it replaces had to, by host name,
MAC address, PID and process start time; when a Linux machine's MAC address
changed, a dead owner read as a live one on another host and held the lock
until someone deleted it by hand (#78).

``CNE_SCHEDULER_LOCK_DIR`` and the older ``CNE_LOCK_DIR`` still win. Otherwise
the directory is ``{data.root}/locks``, which is where a ``cne serve`` process
can see it.
"""

from __future__ import annotations

import os
import shutil
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

from cnequity.config import Config
from equitylake_core.lock import (
    LockLevel,
    LockUnavailable,
    describe_holder,
    exclusive_lock,
    is_locked,
)

IS_WINDOWS = sys.platform == "win32"


class SchedulerLockError(RuntimeError):
    """``code`` 1: another job holds the lock; 2: it could not be taken."""

    def __init__(self, message: str, *, code: int):
        super().__init__(message)
        self.code = code


def lock_directory(config: Config) -> Path:
    """Where scheduled and panel jobs keep their schedule-group locks."""
    override = os.environ.get("CNE_SCHEDULER_LOCK_DIR") or os.environ.get("CNE_LOCK_DIR")
    if override:
        return Path(override).expanduser().resolve()
    return Path(config.data_root).resolve() / "locks"


def _proc_state(stat_text: str) -> str | None:
    """The state field from ``/proc/<pid>/stat``. ``comm`` may contain spaces."""
    end = stat_text.rfind(")")
    if end < 0:
        return None
    fields = stat_text[end + 1 :].split()
    return fields[0] if fields else None


def _zombie(pid: int) -> bool:
    """An exited process whose parent has not waited is not doing work.

    ``os.kill(pid, 0)`` still succeeds for that pid, which made a cancelled
    panel job look running until the parent reaped it.
    """
    try:
        text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return False
    return _proc_state(text) == "Z"


def pid_alive(pid: int) -> bool:
    """Whether *pid* is a live process.

    ``os.kill(pid, 0)`` on Windows is not a probe: it terminates the process.
    A handle query is the equivalent of the shell's ``kill -0``.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if IS_WINDOWS:
        from equitylake_core.windows_process import pid_alive as windows_pid_alive

        return windows_pid_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return not _zombie(pid)


def _path(root: Path, name: str) -> Path:
    if name not in {"daily", "events"}:
        raise ValueError("invalid scheduler lock name")
    return Path(root) / f"{name}.scheduler.lock"


def _drop_legacy(root: Path, name: str) -> None:
    """Remove the directory lock of 0.28 and earlier, which nothing reads now."""
    shutil.rmtree(Path(root) / f"{name}.lock", ignore_errors=True)


def scheduler_lock_holder(root: Path, name: str) -> str | None:
    """Who holds the *name* lock (``"held"`` when that is unknown), or ``None``."""
    path = _path(root, name)
    if not is_locked(path):
        return None
    return describe_holder(path) or "held"


@contextmanager
def scheduler_lock(root: Path, name: str) -> Iterator[None]:
    path = _path(root, name)
    with ExitStack() as stack:
        # Only taking the lock is translated: an error from the job itself
        # passes through untouched.
        try:
            stack.enter_context(
                exclusive_lock(path, blocking=False, record_holder=True, level=LockLevel.JOB)
            )
        except LockUnavailable as exc:
            raise SchedulerLockError(f"调度锁 {name} 正被占用。", code=1) from exc
        except OSError as exc:
            raise SchedulerLockError(f"无法取得调度锁 {name}（{exc}）", code=2) from exc
        _drop_legacy(root, name)
        yield
