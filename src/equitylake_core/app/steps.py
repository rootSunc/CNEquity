"""Running a market's named steps in dependency order, each failure kept to its own step.

A step is a name, a callable, the steps it needs (``depends_on``) and the
steps it only runs after (``after``). :func:`execute` runs them one at a time
in :func:`order`; a step that raises ends ``failed`` with its traceback and the
run goes on, and a step whose ``depends_on`` failed is ``blocked`` without
running. An ``after`` step that failed blocks nothing: the dependent runs and
judges its own input (CNEquity's steps read the committed lake and refuse an
input that is not there, so a failed upstream costs them nothing). Every step ends in one status word and an
optional reason code, and so does the run (:func:`overall`).

The words are CNEquity's step vocabulary: ``success``, ``degraded`` (a usable
result that covers less than asked), ``failed``, ``skipped`` (nothing was due;
the reason says why) and ``blocked``.
"""

from __future__ import annotations

import time
import traceback
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol


class Status(StrEnum):
    RUNNING = "running"
    SUCCESS = "success"
    DEGRADED = "degraded"
    FAILED = "failed"
    SKIPPED = "skipped"
    BLOCKED = "blocked"
    INTERRUPTED = "interrupted"


#: Ends that let a dependent step run.
USABLE = frozenset({Status.SUCCESS, Status.DEGRADED, Status.SKIPPED})


@dataclass(frozen=True)
class Outcome:
    status: Status
    #: Why, as a stable code (``execution_error``, ``not_due``, ``source_unavailable``…).
    reason: str | None = None
    #: Text for people: a message, or a traceback.
    detail: str | None = None
    rows: int = 0
    #: Snapshots the step committed.
    snapshots: tuple[int, ...] = ()

    @classmethod
    def success(cls, *, rows: int = 0, snapshots: Iterable[int] = ()) -> Outcome:
        return cls(Status.SUCCESS, rows=rows, snapshots=tuple(snapshots))

    @classmethod
    def skipped(cls, reason: str) -> Outcome:
        return cls(Status.SKIPPED, reason)

    @classmethod
    def failed(cls, reason: str, detail: str | None = None) -> Outcome:
        return cls(Status.FAILED, reason, detail)


@dataclass(frozen=True)
class Step:
    name: str
    #: Returns the step's outcome; None means success.
    run: Callable[[], Outcome | None]
    #: Steps whose failure blocks this one.
    depends_on: tuple[str, ...] = field(default=())
    #: Steps this one runs after, whatever they end in.
    after: tuple[str, ...] = field(default=())

    @property
    def runs_after(self) -> tuple[str, ...]:
        return self.depends_on + self.after


class StepError(ValueError):
    """The steps cannot be ordered: an unknown dependency, a cycle, a repeated name."""


class Recorder(Protocol):
    """Where :func:`execute` reports each step (a :class:`~equitylake_core.app.journal.Run`)."""

    def step_started(self, step: str) -> None: ...

    def step_finished(self, step: str, outcome: Outcome, seconds: float) -> None: ...


def order(steps: Sequence[Step]) -> list[Step]:
    """*steps* so each comes after what it depends on, otherwise in the given order."""
    by_name: dict[str, Step] = {}
    for step in steps:
        if step.name in by_name:
            raise StepError(f"two steps are named {step.name!r}")
        by_name[step.name] = step
    for step in steps:
        for needed in step.runs_after:
            if needed not in by_name:
                raise StepError(f"{step.name!r} depends on {needed!r}, which is not a step")
    placed: list[Step] = []
    done: set[str] = set()
    waiting = list(steps)
    while waiting:
        ready = next((s for s in waiting if set(s.runs_after) <= done), None)
        if ready is None:
            names = ", ".join(s.name for s in waiting)
            raise StepError(f"the dependencies of {names} form a cycle")
        placed.append(ready)
        done.add(ready.name)
        waiting.remove(ready)
    return placed


def execute(steps: Sequence[Step], recorder: Recorder | None = None) -> dict[str, Outcome]:
    """Run every step once, in :func:`order`; the outcome of each, by name.

    ``KeyboardInterrupt`` and ``SystemExit`` are not a step's failure: they
    stop the run and propagate (the journal records it as interrupted).
    """
    outcomes: dict[str, Outcome] = {}
    for step in order(steps):
        unmet = [name for name in step.depends_on if outcomes[name].status not in USABLE]
        began = time.monotonic()
        if unmet:
            outcome = Outcome(Status.BLOCKED, "dependency_failed", f"needs {', '.join(unmet)}")
        else:
            if recorder is not None:
                recorder.step_started(step.name)
            try:
                outcome = step.run() or Outcome.success()
            except Exception:  # noqa: BLE001 - the step's failure, kept with its traceback
                outcome = Outcome.failed("execution_error", traceback.format_exc())
        outcomes[step.name] = outcome
        if recorder is not None:
            recorder.step_finished(step.name, outcome, time.monotonic() - began)
    return outcomes


def overall(outcomes: Iterable[Outcome]) -> Status:
    """The run's status: the worst of its steps."""
    found = {outcome.status for outcome in outcomes}
    if found & {Status.FAILED, Status.BLOCKED, Status.INTERRUPTED}:
        return Status.FAILED
    if Status.DEGRADED in found:
        return Status.DEGRADED
    if found and found <= {Status.SKIPPED}:
        return Status.SKIPPED
    return Status.SUCCESS


def exit_code(status: Status | str) -> int:
    """0 when the run's result is usable (success, degraded, skipped), else 1."""
    return 0 if Status(status) in USABLE else 1
