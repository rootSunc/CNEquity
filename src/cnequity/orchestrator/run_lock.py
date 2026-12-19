"""The one job lock left: the event sweep's.

The lake's job queue keeps jobs apart (``cnequity.ops.executor.conflicts_between``),
with one exception: a daily update ends with an event sweep inside its own job,
which may meet an events job the queue let run beside it. Every event sweep
takes ``events_ingestion`` (:data:`EVENTS_SWEEP_LOCK`) and the later one is
skipped.
"""

from __future__ import annotations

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
