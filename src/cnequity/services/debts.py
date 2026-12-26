"""What the lake still owes from earlier days, by dataset and by kind.

Kept apart from how a run ended (``orchestrator.verdict``): a gap from last
week is not a failure of tonight's update, and no exit code reads this.

``fillable``    a due day or key the planner still wants, with the command that
                fills it now;
``undated``     stocks that trade but have no listing date: nothing says which
                sessions they owe, so a missing bar of theirs is not seen;
``unverified``  a day that came back short and was never answered in full;
``lost``        no source serves it any more, with the recorded reason;
``retired``     the source stopped publishing, so nothing newer will come.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import timedelta

import polars as pl

from cnequity.storage.read_cache import MISS, ReadCache

KINDS = ("fillable", "undated", "unverified", "lost", "retired")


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


#: The answer for one catalog snapshot. Raise the version when the rules change.
_KEPT = ReadCache("debts", version=4)

#: Keeps old rows readable beside ``news_headlines``; no catch-up fetches it for itself.
_NOT_CAUGHT_UP = frozenset({"flash_news_wire"})


def fill_command(name: str, coverage, earliest: str) -> str | None:
    """The command that fills what *name* owes since *earliest*; None when none does.

    A plain ``cne sync --datasets`` asks only what lags the last session, so a
    hole behind the newest day needs its window named.
    """
    from cnequity.domain.datasets import DERIVE_COMMAND_DATASETS
    from cnequity.orchestrator.scope import producer
    from equitylake_core.coverage import span

    if name in _NOT_CAUGHT_UP or producer(name) is None:
        return None
    if name in DERIVE_COMMAND_DATASETS:
        return f"cne derive {name}"
    command = f"cne sync --datasets {name}"
    # A quarter too: its window is a sweep of every company, and one just ended
    # has little disclosed. The daily step asks only for the quarters owed.
    if coverage.by == "write" or coverage.grain == "quarter":
        return command
    if coverage.entity is not None:
        return f"{command} --outstanding"
    return f"{command} --start {span(coverage.grain, earliest)[0].isoformat()}"


def debts(cfg) -> list[Debt]:
    """Every debt of the datasets this lake keeps current, up to the last due session."""
    from cnequity import __version__
    from cnequity.domain.datasets import DATASETS
    from cnequity.domain.market_time import shanghai_today
    from cnequity.orchestrator import upkeep
    from cnequity.orchestrator.run_window import current_anchor
    from cnequity.quality.planned_coverage import (
        SYNC_DAYS,
        coverage_of,
        ledger,
        plan_key,
        planned,
        undated_traded,
    )
    from cnequity.query.parquet_scan import has_dataset
    from cnequity.query.reader import freshness_date
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import coverage as cov
    from equitylake_core import snapshot_store
    from equitylake_core.catalog import CATALOG_FILE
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
    scope = Scope(anchor - timedelta(days=SYNC_DAYS), anchor)
    root = lake_root(cfg)
    stamp = None
    with ledger(cfg) as catalog:
        # A lake without a catalog is planned against a throwaway empty one.
        if (root / CATALOG_FILE).is_file():
            ident = snapshot_store.identity(catalog, catalog.snapshot())
            if ident is not None:
                # The day too: an empty answer is asked again until it settles.
                stamp = (
                    ident,
                    plan_key(cfg, catalog, scope, names),
                    sorted(getattr(cfg, "history_from", {}).items()),
                    sorted(getattr(cfg, "history_until", {}).items()),
                    shanghai_today(),
                    __version__,
                )
                kept = _KEPT.get(root, "all", stamp)
                if kept is not MISS:
                    return kept
        plans = planned(cfg, catalog, scope, names)
        attempts = cov.attempted(catalog)
        lost = cov.lost_summary(catalog)
    if "daily_bars" in names:
        undated = undated_traded(cfg, scope.start, anchor)
        if undated:
            found.append(Debt("daily_bars", "undated", len(undated), ""))
    short = attempts.filter(pl.col("outcome") == "partial")
    for name in names:
        gaps = plans[name].cells.filter(pl.col("state") == "gap")
        if gaps.height:
            earliest = str(gaps["period"].min())
            command = fill_command(name, coverage_of(DATASETS[name], anchor, cfg), earliest)
            # Tables only a repair writes are not behind when a session passes.
            if command is not None:
                found.append(Debt(name, "fillable", gaps.height, earliest, command=command))
        owed = set(gaps["period"].to_list())
        days = short.filter(pl.col("dataset") == name).filter(~pl.col("period").is_in(list(owed)))
        if days.height:
            found.append(Debt(name, "unverified", days.height, str(days["period"].min())))
    for row in lost.iter_rows(named=True):
        found.append(Debt(row["dataset"], "lost", row["cells"], row["first"], row["reason"]))
    for name, spec in sorted(DATASETS.items()):
        ended = spec.source_retired_date
        until = (getattr(cfg, "history_until", None) or {}).get(name)
        # Rows past the day this lake gave mean the source is back.
        if ended is None and until is not None and freshness_date(cfg, name) == until:
            ended = until
        if ended is not None and ended <= anchor and has_dataset(cfg, name):
            found.append(Debt(name, "retired", 0, ended.isoformat()))
    if stamp is not None:
        _KEPT.put(root, "all", stamp, found)
    return found
