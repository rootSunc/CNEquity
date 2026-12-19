"""The order an init runs its steps in: their dependencies, not the phase list."""

from __future__ import annotations

from dataclasses import dataclass

from cnequity.orchestrator.deps import _deferred_steps, step_execution_levels
from cnequity.orchestrator.init_phases import (
    INIT_PHASE_STEPS,
    blocking_step,
    expected_steps,
    step_backfill,
)
from cnequity.orchestrator.registry import get_step


@dataclass(frozen=True)
class InitUnit:
    """Steps an init runs together in one call, and the phase that shows their progress."""

    steps: tuple[str, ...]
    backfill: bool
    phase: str


def _phase_of(step: str, phases: list[str]) -> str:
    return next((phase for phase in phases if step in INIT_PHASE_STEPS.get(phase, [])), step)


def init_units(phases: list[str], steps: list[str] | None = None) -> list[InitUnit]:
    """The order an init runs *steps* (default: all of *phases*' steps) in.

    The phase list only chooses the steps and labels their progress; the
    order is the steps' own dependencies. Within a fetch level the steps a
    first build cannot do without run before those it may leave owed, so a
    usable lake is never waiting on an optional sweep. The finalize steps
    share one call (compact hands its context to the derivations and the
    audit). A fetch step whose ``input_datasets`` another step of the init
    writes reads them from the committed lake (``trading_status_derive``
    reads the bars), so it runs after that call, with a compact of its own
    to publish what it stages.
    """
    wanted = expected_steps(phases) if steps is None else list(dict.fromkeys(steps))
    # What the whole init fetches, even when only some of it is still owed.
    everything = expected_steps(phases)
    fetched = {d for s in everything if s not in _deferred_steps(everything) for d in _writes(s)}
    deferred = _deferred_steps(wanted)
    restaging = [
        s
        for s in wanted
        if s not in deferred and fetched & (set(_reads_committed(s)) - set(_writes(s)))
    ]
    units: list[InitUnit] = []
    finalize: list[str] = []
    for level in step_execution_levels([s for s in wanted if s not in restaging]):
        if set(level) <= deferred:
            finalize.extend(level)
            continue
        for group in (
            [s for s in level if blocking_step(s)],
            [s for s in level if not blocking_step(s)],
        ):
            if group:
                units.append(
                    InitUnit(
                        tuple(group),
                        any(step_backfill(s, phases) for s in group),
                        _phase_of(group[0], phases),
                    )
                )
    if finalize:
        units.append(InitUnit(tuple(finalize), False, _phase_of(finalize[0], phases)))
    if restaging:
        units.append(
            InitUnit(
                (*restaging, "compact"),
                any(step_backfill(s, phases) for s in restaging),
                _phase_of(restaging[0], phases),
            )
        )
    return units


def _writes(step: str) -> tuple[str, ...]:
    return get_step(step).outputs or (step,)


def _reads_committed(step: str) -> tuple[str, ...]:
    return get_step(step).input_datasets
