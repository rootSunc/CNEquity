"""The schedule-group locks older versions held, still read for one release.

Before the lake's job queue, a daily or events job started from the
operations page or its timer held ``{name}.scheduler.lock`` for its whole run.
The queue keeps such jobs apart now and this version takes no such lock. An
older ``cne`` still running beside it (a timer pinned to an older install, a
server started before the upgrade) still does, so the executor and the console
only *read* these locks, and wait for such a holder. Remove after the release
that introduced the queue.

``CNE_SCHEDULER_LOCK_DIR`` and the older ``CNE_LOCK_DIR`` still say where an
older timer kept them; otherwise they are in ``{data.root}/locks``.
"""

from __future__ import annotations

import os
from pathlib import Path

from cnequity.config import Config
from equitylake_core.lock import describe_holder, is_locked


def lock_directory(config: Config) -> Path:
    """Where older scheduled and panel jobs kept their schedule-group locks."""
    override = os.environ.get("CNE_SCHEDULER_LOCK_DIR") or os.environ.get("CNE_LOCK_DIR")
    if override:
        return Path(override).expanduser().resolve()
    return Path(config.data_root).resolve() / "locks"


def scheduler_lock_holder(root: Path, name: str) -> str | None:
    """Who holds the *name* lock (``"held"`` when that is unknown), or ``None``."""
    if name not in {"daily", "events"}:
        raise ValueError("invalid scheduler lock name")
    path = Path(root) / f"{name}.scheduler.lock"
    if not is_locked(path):
        return None
    return describe_holder(path) or "held"
