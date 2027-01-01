"""The one job lock left: the event sweep's.

The lake's job queue keeps jobs apart (``cnequity.ops.executor.conflicts_between``),
with one exception: a daily update ends with an event sweep inside its own job,
which may meet an events job the queue let run beside it. Every event sweep
takes ``events_ingestion`` (:data:`EVENTS_SWEEP_LOCK`) and the later one is
skipped.

:func:`command_args` reads which command a queued job runs, for every layer
that has to tell jobs apart by it.
"""

from __future__ import annotations

from collections.abc import Sequence

#: Held by every event sweep, so two never cover the same feeds at once.
EVENTS_SWEEP_LOCK = "events_ingestion"


def lock_busy_message(run_id: str) -> str | None:
    if run_id == EVENTS_SWEEP_LOCK:
        return (
            "Another event sweep is still running, so this one is skipped. Event "
            "sweeps are cheap and frequent, so a skipped one costs nothing: the "
            "next one re-reads the same window. Check `cne status` if they are "
            "skipping every time."
        )
    return None


def command_args(argv: Sequence[str] | None) -> list[str]:
    """``cne`` *argv* from the command's name on, without a ``--config`` given before it."""
    words = list(argv or ())
    while words and words[0].startswith("-"):
        words = words[2:] if words[0] in ("--config", "-c") else words[1:]
    return words
