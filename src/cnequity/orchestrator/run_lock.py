"""CNEquity's named ingestion jobs and which of them may overlap.

The run lock itself is :mod:`equitylake_core.runs`; this module names the jobs
that share one, and supplies their busy messages through the core hooks.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path

from equitylake_core.runs import RunLockError, held_elsewhere, held_here, run_lock

# Shared by every scheduled `daily*` group, so only one can ingest at a time.
DAILY_INGESTION_LOCK = "daily_ingestion"

# The same contract for the continuous event streams, and deliberately a
# *different* lock: those feeds publish around the clock and must not queue
# behind — or be skipped because of — a heavy evening batch. The two jobs write
# disjoint datasets (enforced in `validate_config`), so letting them overlap
# costs nothing but bandwidth.
EVENTS_INGESTION_LOCK = "events_ingestion"

# Held for the whole of `cne init`, and the reason it is a fixed name rather
# than the run id: the question it answers is "is an init running *now*", asked
# by a different process that does not yet know which run it would be joining.
# A killed init releases it the moment the kernel reaps the process, which is
# what lets a retry tell "someone else is initialising" from "my last attempt
# died" — the two cases that used to produce the same refusal.
INIT_JOB_LOCK = "init_job"


# Which ingestion jobs an init may not overlap, in either direction. Init
# builds the lake's spine — instruments, calendar, the full bar history — and
# a daily group or event sweep started alongside it writes against a lake that
# does not exist yet while doubling the load on the same sources. Daily and
# event jobs still overlap each other (disjoint datasets, see above), and a
# backfill does not hold the daily job off: a skipped day loses its snapshot
# datasets for good, which costs more than sharing the sources for a while.
INIT_EXCLUDES = (DAILY_INGESTION_LOCK, EVENTS_INGESTION_LOCK)


@contextlib.contextmanager
def init_job_lock(meta_root: Path) -> Iterator[None]:
    """Hold ``init_job`` for one init, refusing to start beside daily or event jobs.

    Re-entrant per thread: `cne init --resume` takes it and then resumes, while
    `cne run retry --run-id <init>` resumes directly and used to take nothing,
    so a retried init could run beside a second `cne init` or a daily update.
    """
    if held_here(meta_root, INIT_JOB_LOCK):
        yield
        return
    with run_lock(meta_root, INIT_JOB_LOCK, blocking=False):
        refuse_init_overlap(meta_root)
        yield


def refuse_overlap_with_init(meta_root: Path) -> None:
    """Raise when an init is running; for any ingestion job other than init."""
    if held_elsewhere(meta_root, INIT_JOB_LOCK):
        raise RunLockError(
            "An init is running on this lake. Ingestion waits until it finishes: "
            "`cne status` shows its progress, and `cne init` continues it if it stops."
        )


def refuse_init_overlap(meta_root: Path) -> None:
    """Raise when a daily or event job is running; for `cne init`."""
    busy = [name for name in INIT_EXCLUDES if held_elsewhere(meta_root, name)]
    if busy:
        jobs = " and ".join(
            "a daily update" if name == DAILY_INGESTION_LOCK else "an event sweep" for name in busy
        )
        raise RunLockError(
            f"Not starting init while {jobs} is running on this lake. "
            "Wait for it to finish, then run `cne init` again."
        )


def lock_busy_message(run_id: str) -> str | None:
    if run_id == DAILY_INGESTION_LOCK:
        # Every scheduled group shares this one lock, so the realistic cause is
        # a previous group still running — not "another operator". Naming the
        # lock alone sent people looking for a stuck process when the answer
        # was that `core` had simply overrun its slot and this group was about
        # to be skipped for the day.
        return (
            "Another daily group is still running (they share one ingestion lock, "
            "and this one does not queue — it is skipped). Usually the previous "
            "group overran its start-time gap: check `cne status`, then widen the "
            "spacing in [job.daily.groups] so the slowest group fits its window."
        )
    if run_id == EVENTS_INGESTION_LOCK:
        return (
            "Another events group is still running (they share one ingestion lock, "
            "and this one does not queue — it is skipped). Event sweeps are cheap "
            "and frequent, so a skipped one costs nothing: the next tick re-reads "
            "the same window. Check `cne status` if they are skipping every time."
        )
    return None
