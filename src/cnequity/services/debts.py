"""What the lake still owes from earlier days, by dataset and by kind.

Kept apart from how a run ended (``orchestrator.verdict``): a gap from last
week is not a failure of tonight's update, and no exit code reads this.

``fillable``    a due day or key the planner asks for again by itself;
``unverified``  a day that came back short and was never answered in full;
``lost``        no source serves it any more, with the recorded reason;
``retired``     the source stopped publishing, so nothing newer will come.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import timedelta

import polars as pl

KINDS = ("fillable", "unverified", "lost", "retired")


@dataclass(frozen=True)
class Debt:
    dataset: str
    kind: str
    cells: int
    earliest: str
    reason: str | None = None
    command: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)


def debts(cfg) -> list[Debt]:
    """Every debt of the datasets this lake keeps current, up to the last due session."""
    from cnequity.domain.datasets import DATASETS
    from cnequity.orchestrator import upkeep
    from cnequity.orchestrator.run_window import current_anchor
    from cnequity.quality.planned_coverage import SYNC_DAYS, ledger, planned
    from cnequity.query.parquet_scan import has_dataset
    from equitylake_core import coverage as cov
    from equitylake_core.plan import Scope

    # Synthetic rows are dated in 2024 and no source can answer for them.
    if getattr(cfg, "lake_profile", None) in {"sample", "demo"}:
        return []
    anchor = current_anchor(cfg)
    scheduled = upkeep.scheduled_outputs(cfg)
    names = [
        name
        for name in sorted(DATASETS)
        if upkeep.kept_current(cfg, name, scheduled=scheduled) and has_dataset(cfg, name)
    ]
    found: list[Debt] = []
    with ledger(cfg) as catalog:
        plans = planned(cfg, catalog, Scope(anchor - timedelta(days=SYNC_DAYS), anchor), names)
        attempts = cov.attempted(catalog)
        lost = cov.lost_summary(catalog)
    short = attempts.filter(pl.col("outcome") == "partial")
    for name in names:
        gaps = plans[name].cells.filter(pl.col("state") == "gap")
        if gaps.height:
            found.append(
                Debt(
                    name,
                    "fillable",
                    gaps.height,
                    str(gaps["period"].min()),
                    command=f"cne sync --datasets {name}",
                )
            )
        owed = set(gaps["period"].to_list())
        days = short.filter(pl.col("dataset") == name).filter(~pl.col("period").is_in(list(owed)))
        if days.height:
            found.append(Debt(name, "unverified", days.height, str(days["period"].min())))
    for row in lost.iter_rows(named=True):
        found.append(Debt(row["dataset"], "lost", row["cells"], row["first"], row["reason"]))
    for name, spec in sorted(DATASETS.items()):
        ended = spec.source_retired_date
        if ended is not None and ended <= anchor and has_dataset(cfg, name):
            found.append(Debt(name, "retired", 0, ended.isoformat()))
    return found
