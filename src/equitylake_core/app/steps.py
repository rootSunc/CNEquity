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

import threading
import time
import traceback
from collections.abc import Callable, Collection, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

__all__ = [
    "execute",
    "exit_code",
    "Outcome",
    "Recorder",
    "Status",
    "Step",
    "StepError",
]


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


def levels(steps: Sequence[Step]) -> list[list[Step]]:
    """*steps* in rounds: each round needs only earlier rounds, in the given order.

    The steps of one round may run at the same time (:func:`execute` with
    ``workers`` above 1).
    """
    placed = order(steps)  # checks names and cycles
    rounds: list[list[Step]] = []
    round_of: dict[str, int] = {}
    for step in placed:
        level = 1 + max((round_of[name] for name in step.runs_after), default=-1)
        round_of[step.name] = level
        if level == len(rounds):
            rounds.append([])
        rounds[level].append(step)
    given = {step.name: i for i, step in enumerate(steps)}
    return [sorted(level, key=lambda s: given[s.name]) for level in rounds]


def execute(
    steps: Sequence[Step],
    recorder: Recorder | None = None,
    *,
    workers: int = 1,
    stop_when: Callable[[str, Outcome], bool] | None = None,
) -> dict[str, Outcome]:
    """Run every step once; the outcome of each, by name.

    With ``workers=1`` the steps run one at a time in :func:`order`. With more,
    each round of :func:`levels` runs in a pool of up to *workers* threads and
    the next round starts when it is done.

    *stop_when(name, outcome)* returning true ends the run early: steps not yet
    started end ``blocked`` / ``run_stopped`` without running (in a round
    already running, the others finish first).

    ``KeyboardInterrupt`` and ``SystemExit`` are not a step's failure: they
    stop the run and propagate (the journal records it as interrupted).
    """
    if workers < 1:
        raise ValueError("workers must be at least 1")
    outcomes: dict[str, Outcome] = {}
    lock = threading.Lock()
    stopped = False

    def report(method: str, *args: object) -> None:
        if recorder is not None:
            with lock:
                getattr(recorder, method)(*args)

    def run_one(step: Step, halted: bool) -> Outcome:
        began = time.monotonic()
        with lock:
            unmet = [name for name in step.depends_on if outcomes[name].status not in USABLE]
        if halted:
            outcome = Outcome(Status.BLOCKED, "run_stopped")
        elif unmet:
            outcome = Outcome(Status.BLOCKED, "dependency_failed", f"needs {', '.join(unmet)}")
        else:
            report("step_started", step.name)
            try:
                outcome = step.run() or Outcome.success()
            except Exception:  # noqa: BLE001 - the step's failure, kept with its traceback
                outcome = Outcome.failed("execution_error", traceback.format_exc())
        settle(step.name, outcome, halted)
        report("step_finished", step.name, outcome, time.monotonic() - began)
        return outcome

    def settle(name: str, outcome: Outcome, halted: bool) -> None:
        nonlocal stopped
        with lock:
            outcomes[name] = outcome
            if not halted and stop_when is not None and stop_when(name, outcome):
                stopped = True

    if workers == 1:
        for step in order(steps):
            run_one(step, stopped)
        return outcomes
    for level in levels(steps):
        halted = stopped  # decided once per round: a running round finishes
        if len(level) == 1 or halted:
            for step in level:
                run_one(step, halted)
            continue
        with ThreadPoolExecutor(max_workers=min(workers, len(level))) as pool:
            for future in [pool.submit(run_one, step, halted) for step in level]:
                future.result()
    order_index = {step.name: i for i, step in enumerate(order(steps))}
    return dict(sorted(outcomes.items(), key=lambda item: order_index[item[0]]))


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


def exit_code(
    status: Status | str,
    reason: str | None = None,
    *,
    quiet_skips: Collection[str] | None = None,
) -> int:
    """0 when the run's result is usable (success, degraded, skipped), else 1.

    With *quiet_skips*, a skip exits 0 only when its *reason* is one of them
    (CNEquity: a run skipped because the day does not trade did its job; one
    skipped for want of input did not).
    """
    word = Status(status)
    if word == Status.SKIPPED and quiet_skips is not None:
        return 0 if reason in quiet_skips else 1
    return 0 if word in USABLE else 1
