"""The locks an older cne holds, for tests of this version waiting on one."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from cnequity.orchestrator.scheduler_lock import lock_directory
from equitylake_core.lock import LockLevel, exclusive_lock


@contextmanager
def old_scheduler_lock(config, name: str) -> Iterator[None]:
    """Hold ``{name}.scheduler.lock`` as an older version's job did."""
    path = lock_directory(config) / f"{name}.scheduler.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(path, blocking=False, record_holder=True, level=LockLevel.JOB):
        yield
