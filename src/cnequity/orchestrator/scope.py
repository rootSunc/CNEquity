"""A scope job: "make these datasets whole over this window", planned into work items.

A scope says *what* should hold (datasets × a date window × optionally some
securities, and what counts as owed: ``redo``), not which commands to run.
:func:`work_items` asks the coverage planner what the scope owes and turns it
into one work item per dataset: the window from its first to its last owed
cell. Items come in dependency order, with the datasets every plan reads (the
calendar and the security master) first, so a dataset is filled after what it
is built from.

Planning again is how a scope resumes: whatever an earlier attempt filled is
covered now and drops out, so there is no separate checkpoint to keep.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date

import polars as pl

from cnequity.domain.datasets import DATASETS

#: Cell states a scope still owes: never answered, or waiting on its inputs.
OWED = ("gap", "blocked")


@dataclass(frozen=True)
class ScopeRequest:
    datasets: tuple[str, ...]
    start: date
    end: date
    redo: str = "gaps"
    symbols: tuple[str, ...] | None = None

    def payload(self) -> dict:
        return {
            "datasets": list(self.datasets),
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "redo": self.redo,
            "symbols": None if self.symbols is None else list(self.symbols),
        }

    @classmethod
    def from_payload(cls, payload: dict) -> ScopeRequest:
        symbols = payload.get("symbols")
        return cls(
            datasets=tuple(payload["datasets"]),
            start=date.fromisoformat(payload["start"]),
            end=date.fromisoformat(payload["end"]),
            redo=str(payload.get("redo") or "gaps"),
            symbols=None if symbols is None else tuple(symbols),
        )


@dataclass(frozen=True)
class WorkItem:
    """Fill *dataset* over [*start*, *end*]: the span of the *owed* cells it holds."""

    dataset: str
    start: date
    end: date
    owed: int
    blocked: int = 0


def producer(dataset: str) -> str | None:
    """The step that writes *dataset*."""
    import cnequity.steps  # noqa: F401 — registration is the import
    from cnequity.orchestrator.registry import STEP_REGISTRY

    if dataset in STEP_REGISTRY and dataset in STEP_REGISTRY[dataset].outputs:
        return dataset
    for name, entry in STEP_REGISTRY.items():
        if dataset in entry.outputs:
            return name
    return None


def dependency_order(datasets: Iterable[str]) -> list[str]:
    """*datasets* in the order their producers may run: what a dataset is built from first.

    The planning inputs (``deps.PLANNING_INPUTS``) lead; the rest follow the
    step dependencies, with derivations after every fetch.
    """
    from cnequity.orchestrator.deps import PLANNING_INPUTS, step_execution_levels

    wanted = list(dict.fromkeys(datasets))
    steps = {name: producer(name) for name in wanted}
    known = [step for step in dict.fromkeys(steps.values()) if step is not None]
    rank = {
        step: index
        for index, step in enumerate(
            step for level in step_execution_levels(known) for step in level
        )
    }
    last = len(rank)

    def key(name: str) -> tuple[int, int, str]:
        step = steps[name]
        return (0 if name in PLANNING_INPUTS else 1, rank.get(step, last), name)

    return sorted(wanted, key=key)


def work_items(config, request: ScopeRequest) -> list[WorkItem]:
    """What *request* still owes, one item per dataset, in dependency order.

    A dataset the planner sees no cells of at all has no plan yet (a
    per-security dataset before the security master is in): it owes the whole
    window, as a fill would ask it. One whose cells are all settled owes nothing.
    """
    from cnequity.quality.planned_coverage import declared, ledger, planned
    from equitylake_core.coverage import span
    from equitylake_core.plan import Scope

    unknown = [name for name in request.datasets if name not in DATASETS]
    if unknown:
        raise KeyError(f"unknown dataset(s): {', '.join(unknown)}")
    scope = Scope(
        request.start,
        request.end,
        redo=request.redo,
        entities=None if request.symbols is None else frozenset(request.symbols),
    )
    grains = {name: item.coverage.grain for name, item in declared(config, request.end).items()}
    with ledger(config) as catalog:
        plans = planned(config, catalog, scope, request.datasets)
    items: list[WorkItem] = []
    for name in dependency_order(request.datasets):
        plan = plans.get(name)
        if plan is None or plan.cells.is_empty():
            items.append(WorkItem(name, request.start, request.end, owed=0))
            continue
        owed = plan.cells.filter(pl.col("state").is_in(OWED))
        if owed.is_empty():
            continue
        days = [span(grains[name], period) for period in owed["period"].unique().to_list()]
        items.append(
            WorkItem(
                dataset=name,
                start=max(request.start, min(first for first, _ in days)),
                end=min(request.end, max(last for _, last in days)),
                owed=owed.height,
                blocked=int((owed["state"] == "blocked").sum()),
            )
        )
    return items


def next_item(config, request: ScopeRequest, dataset: str) -> WorkItem | None:
    """*dataset*'s item, planned now: after whatever the scope filled before it."""
    found = work_items(config, ScopeRequest((dataset,), *_rest(request)))
    return found[0] if found else None


def _rest(request: ScopeRequest) -> tuple:
    return request.start, request.end, request.redo, request.symbols
