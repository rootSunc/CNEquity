"""Job locks: the one event sweeps still take, and those older versions held.

Before the lake's job queue, a daily update held ``daily_ingestion``, an event
sweep ``events_ingestion`` and ``cne init`` ``init_job`` for their whole run,
and refused to start beside one another through them. The queue decides that
now (``cnequity.ops.executor.conflicts_between``), with one exception: a daily
update ends with an event sweep inside its own job, which may meet an events
job the queue let run beside it. Every event sweep still takes
``events_ingestion`` (:data:`EVENTS_SWEEP_LOCK`) and the later one is skipped.

``daily_ingestion`` and ``init_job`` this version never takes. An older
``cne`` still running beside it (a timer pinned to an older install, a command
started before the upgrade) still does, so the executor and the console only
*read* them, and wait for such a holder. Remove those two after the release
that introduced the queue.
"""

from __future__ import annotations

DAILY_INGESTION_LOCK = "daily_ingestion"
EVENTS_INGESTION_LOCK = "events_ingestion"
INIT_JOB_LOCK = "init_job"

#: Held by every event sweep, so two never cover the same feeds at once.
EVENTS_SWEEP_LOCK = EVENTS_INGESTION_LOCK


def lock_busy_message(run_id: str) -> str | None:
    if run_id == EVENTS_SWEEP_LOCK:
        return (
            "Another event sweep is still running, so this one is skipped. Event "
            "sweeps are cheap and frequent, so a skipped one costs nothing: the "
            "next one re-reads the same window. Check `cne status` if they are "
            "skipping every time."
        )
    return None
