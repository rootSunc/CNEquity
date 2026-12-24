"""The routine use of the session rules: decide what is known, then refresh what read it.

Runs in daily maintenance. What it finds comes from
:mod:`~cnequity.storage.repairs.session_evidence`, what it writes goes through
:func:`~cnequity.storage.repairs.cell_decisions.decide_cells`, and the derived
tables that read the changed bars are recomputed for the days concerned.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import polars as pl

from cnequity.config import Config
from cnequity.domain.schemas import PRIMARY_KEYS, with_provenance
from cnequity.storage.repairs.cell_decisions import Case, decide_cells

logger = logging.getLogger(__name__)

#: Rows one unattended run may change. More than this is a source or a rule gone
#: wrong, or a backlog somebody should look at first.
RUN_LIMIT = 300


def _with_next(config: Config, days: Iterable[date]) -> list[date]:
    """*days* and the session after each: a return there starts from this close."""
    from cnequity.query.calendar import list_trading_dates

    changed = sorted(set(days))
    if not changed:
        return []
    # The longest closure on record is under three weeks.
    sessions = list_trading_dates(config, changed[0], changed[-1] + timedelta(days=30))
    after = dict(zip(sessions, sessions[1:], strict=False))
    return sorted({*changed, *(after[day] for day in changed if day in after)})


def _held(config: Config, dataset: str, days: list[date]) -> pl.DataFrame:
    """The stored rows of *days*."""
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not days or not has_dataset(config, dataset):
        return pl.DataFrame()
    try:
        return (
            scan_dataset(config, dataset, partition_col="trade_date", start=days[0], end=days[-1])
            .filter(pl.col("trade_date").is_in(days))
            .collect()
        )
    except FileNotFoundError:
        return pl.DataFrame()


def _breadth(config: Config, days: list[date]) -> pl.DataFrame:
    from cnequity.derive.market_breadth import compute_market_breadth

    frames = [f for day in days if not (f := compute_market_breadth(config, day)).is_empty()]
    return pl.concat(frames) if frames else pl.DataFrame()


def _industry(config: Config, days: list[date]) -> pl.DataFrame:
    from cnequity.derive.industry_index import compute_industry_index

    # One pass per stretch of nearby days: a pass costs about the same for one
    # day as for a month.
    stretches: list[list[date]] = []
    for day in days:
        if stretches and (day - stretches[-1][-1]).days <= 31:
            stretches[-1].append(day)
        else:
            stretches.append([day])
    frames = []
    for stretch in stretches:
        found = compute_industry_index(config, stretch[0], stretch[-1])
        if not found.is_empty():
            frames.append(found.filter(pl.col("trade_date").is_in(stretch)))
    return pl.concat(frames) if frames else pl.DataFrame()


#: The tables computed from bars by day, each an ``owed`` kind of its own.
#: Factors are not among them: a bar the rules add comes with its own.
READERS = {"market_breadth": _breadth, "industry_index": _industry}


def _changed_days(dataset: str, stored: pl.DataFrame, computed: pl.DataFrame) -> set[date]:
    """The days on which *computed* says anything else than *stored*."""
    keys = PRIMARY_KEYS[dataset]
    values = [c for c in computed.columns if c not in keys]
    both = stored.select(*keys, *values, here=pl.lit(True)).join(
        computed.select(*keys, *values, there=pl.lit(True)),
        on=keys,
        how="full",
        suffix="_new",
        coalesce=True,
    )

    def differs(name: str) -> pl.Expr:
        old, new = (pl.col(c).cast(pl.Float64) for c in (name, f"{name}_new"))
        apart = (old - new).abs() > 1e-9 * pl.max_horizontal(old.abs(), pl.lit(1.0))
        return (old.is_null() != new.is_null()) | apart.fill_null(False)

    other = pl.any_horizontal(
        pl.col("here").is_null(), pl.col("there").is_null(), *map(differs, values)
    )
    return set(both.filter(other)["trade_date"])


def current_days(config: Config, days: Iterable[date]) -> dict[str, list[date]]:
    """Per table, the days among *days* and their next sessions it holds as its inputs now stand.

    A day computed before its inputs were last completed (a delisted stock's
    history, an earlier industry book) is not one: recomputing it alone would
    set it apart from its neighbours. It waits for a rebuild of the table.
    """
    wanted = _with_next(config, days)
    found = {}
    for dataset, compute in READERS.items():
        stored = _held(config, dataset, wanted)
        if stored.is_empty():
            continue
        held = sorted(set(stored["trade_date"]))
        computed = compute(config, held)
        stale = set(held) if computed.is_empty() else _changed_days(dataset, stored, computed)
        if len(stale) < len(held):
            found[dataset] = [day for day in held if day not in stale]
        if stale:
            logger.info("%s: %d day(s) already behind their inputs, left", dataset, len(stale))
    return found


def refresh(config: Config, dataset: str, days: Iterable[date]) -> int:
    """Recompute *dataset* for *days* and publish it; how many days came out different."""
    from cnequity.storage.repairs.publish import publish_staged
    from cnequity.storage.revisions import RevisionStore

    wanted = sorted(set(days))
    rows = READERS[dataset](config, wanted)
    if rows.is_empty():
        return 0
    changed = _changed_days(dataset, _held(config, dataset, wanted), rows)
    if not changed:
        return 0
    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
    publish_staged(
        config,
        store,
        dataset,
        with_provenance(
            rows.filter(pl.col("trade_date").is_in(sorted(changed))),
            source="derived",
            data_version="v1",
        ),
        run_id=f"decided-{dataset}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}",
        metadata={"reason": "cell_decisions", "days": len(changed)},
    )
    return len(changed)


def decide_and_refresh(config: Config, cases: list[Case], *, limit: int) -> dict:
    """Publish what *cases* settle and bring the derived tables up to date with it.

    The days are written down first (:mod:`cnequity.derive.owed`), so a run that
    dies in between leaves them for the next maintenance.
    """
    from cnequity.derive import owed

    plan = decide_cells(config, cases, limit=limit)
    if plan["rows"] > limit:
        raise ValueError(f"{plan['rows']} rows would change, more than the limit of {limit}")
    if not plan["rows"]:
        # Disputes and confirmations are recorded all the same.
        return decide_cells(config, cases, limit=limit, apply=True)
    symbols = {symbol for symbol, _ in plan["changed"]}
    current = current_days(config, {day for _, day in plan["changed"]})
    with ExitStack() as records:
        debts = {
            dataset: records.enter_context(
                owed.owe(config, dataset, sorted(symbols), [(day, day, day) for day in days])
            )
            for dataset, days in current.items()
        }
        report = decide_cells(config, cases, limit=limit, apply=True)
        report["refreshed"] = {}
        for dataset, days in current.items():
            report["refreshed"][dataset] = refresh(config, dataset, days)
            debts[dataset].settled = True
    return report


def repair_session_decisions(config: Config, today: date) -> dict:
    """Decide the sessions without a bar that a kept answer speaks about."""
    from cnequity.storage.repairs.session_evidence import gather_cases

    cases, found = gather_cases(config, today)
    if not cases:
        return {"applied": False, "rows": 0, **found}
    report = decide_and_refresh(config, cases, limit=RUN_LIMIT)
    logger.info(
        "session decisions: %d case(s), %d row(s) changed, %s; %d waiting for a second source",
        len(cases),
        report["rows"],
        report["verdicts"],
        found["waiting"],
    )
    # A run that only recorded disputes changed no data.
    return {**report, **found, "applied": report["applied"] and report["rows"] > 0}
