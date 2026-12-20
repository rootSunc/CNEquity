"""Record that owed cells can no longer be had, or withdraw that record.

A source that drops days for good (a closed endpoint, a feed that stopped
serving its archive) leaves cells the planner would ask about forever. A
person decides they are lost; the decision goes into the lake's answer ledger
(``_attempts``) as ``lost``, with the reason in its ``note``, so the planner
stops asking, the audit and the dataset list show the loss and why, and a
backup carries it. Rows that arrive later cover the cell as usual.

Futures and option bars are owed per exchange by their session receipts, not
by the planner's per-day cells (a day other exchanges filled is covered).
Their receipts still owed in the window are marked ``lost`` with the reason.
"""

from __future__ import annotations

from datetime import date
from uuid import uuid4

import polars as pl

from cnequity.domain.datasets import DATASETS
from equitylake_core.files import write_json_atomic

#: Cells listed in a report; the count is always whole.
_SAMPLE = 20


def mark_lost(
    config,
    dataset: str,
    start: date,
    end: date,
    *,
    reason: str | None,
    symbols: list[str] | None = None,
    apply: bool = False,
    withdraw: bool = False,
) -> dict:
    """Mark *dataset*'s owed cells in [*start*, *end*] lost, or (*withdraw*) owed again.

    Only cells the planner calls ``gap`` are marked: a covered, empty or
    not-yet-due cell is not a loss. Withdrawing takes the cells whose latest
    answer is ``lost`` and records them ``partial``, which the planner owes.
    Nothing is written without *apply*.
    """
    from cnequity.quality.planned_coverage import ledger, planned, record_cell_answers
    from equitylake_core import coverage as cov
    from equitylake_core.plan import Scope

    spec = DATASETS.get(dataset)
    if spec is None:
        raise ValueError(f"unknown dataset {dataset!r}")
    if end < start:
        raise ValueError(f"--end {end} is before --start {start}")
    reason = (reason or "").strip() or None
    if not withdraw and reason is None:
        raise ValueError("say why the cells are lost (--reason)")
    entities = frozenset(symbols) if symbols else None
    with ledger(config) as catalog:
        if withdraw:
            found = cov.attempted(catalog, dataset).filter(pl.col("outcome") == "lost")
        else:
            plan = planned(config, catalog, Scope(start, end, entities=entities), [dataset])
            if not isinstance(plan, dict) or dataset not in plan:
                raise TypeError("planner returned no cells")
            found = plan[dataset].cells
    if not isinstance(found, pl.DataFrame):
        raise TypeError("planned cells are not a frame")
    if withdraw:
        grain = _grain(config, dataset, end)
        cells = []
        for period, entity in found.select("period", "entity").iter_rows():
            first, last = cov.span(grain, period)
            if first <= end and last >= start and (entities is None or entity in entities):
                cells.append((period, entity))
        cells.sort()
        states: dict[str, int] = {"lost": len(cells)}
    else:
        states = {
            str(state): int(n)
            for state, n in found.group_by("state").len().sort("state").iter_rows()
        }
        cells = sorted(
            found.filter(pl.col("state") == "gap").select("period", "entity").iter_rows()
        )
    sessions = _receipts(config, dataset, start, end, withdraw=withdraw) if not entities else []
    report: dict = {
        "applied": False,
        "action": "withdraw" if withdraw else "mark_lost",
        "dataset": dataset,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "symbols": sorted(entities) if entities else None,
        "reason": reason,
        "states_in_window": states,
        "cells": len(cells),
        "first_period": cells[0][0] if cells else None,
        "last_period": cells[-1][0] if cells else None,
        "sample": [{"period": p, "entity": e or None} for p, e in cells[:_SAMPLE]],
    }
    if dataset in _receipt_datasets():
        report["sessions"] = [{"date": d.isoformat(), "exchange": x} for d, x in sessions]
    if not apply or not (cells or sessions):
        return report
    run_id = "mark-lost-" + uuid4().hex[:12]
    run = f"repair:{run_id}" + (":withdraw" if withdraw else "")
    if cells:
        record_cell_answers(
            config,
            dataset,
            cells,
            run=run,
            outcome="partial" if withdraw else "lost",
            note=reason,
        )
    if sessions:
        from cnequity.storage.derivative_evidence import mark_receipts

        mark_receipts(config, dataset, sessions, lost=not withdraw, note=reason, run=run)
    report.update(applied=True, run_id=run_id)
    write_json_atomic(config.meta_root / "repairs" / f"{run_id}.json", report, indent=2)
    return report


def _grain(config, dataset: str, end: date):
    from cnequity.quality.planned_coverage import coverage_of

    return coverage_of(DATASETS[dataset], end, config).grain


def _receipt_datasets() -> tuple[str, ...]:
    from cnequity.storage.derivative_evidence import RECEIPT_DATASETS

    return RECEIPT_DATASETS


def _receipts(config, dataset: str, start: date, end: date, *, withdraw: bool) -> list:
    """Session receipts in the window to mark lost, or (*withdraw*) owed again."""
    if dataset not in _receipt_datasets():
        return []
    from cnequity.storage.derivative_evidence import lost_receipts, owed_receipts

    return (lost_receipts if withdraw else owed_receipts)(config, dataset, start, end)
