"""Plan, publish and reverse historical minute decisions by symbol and session."""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from contextlib import nullcontext
from dataclasses import replace
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets.minute_bars.evidence import BeijingSnapshots
from cnequity.derive.standard_minutes import plan_day, references, split
from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
from cnequity.domain.schemas import MINUTE_BARS_SCHEMA, validate_dataframe
from cnequity.quality.minute_evidence import Lookup
from cnequity.quality.minute_reconciliation import BAR, DAY
from cnequity.query.parquet_scan import collect_folder, has_dataset, scan_dataset
from cnequity.storage.lake_write import DatasetPublish, LakeWrite, planned_on
from cnequity.storage.minute_decisions import (
    COLUMNS,
    INPUTS,
    VERSION,
    Journal,
    decode,
    events,
    retain_decisions,
    reverse,
)


def _sessions(config, start, end, symbols):
    days = set()
    for name in INPUTS:
        if has_dataset(config, name):
            q = scan_dataset(
                config, name, partition_col="trade_date", start=start, end=end, symbols=symbols
            )
            days.update(q.select(pl.col("trade_date").unique()).collect()["trade_date"])
    return dict.fromkeys(sorted(days), symbols)


def _read(config, name, day, write, staged):
    label = f"trade_date={day}"
    if write and name in staged and day in staged[name]:
        return collect_folder(write.checkout(name).partition(label), hive=False).select(COLUMNS)
    if not has_dataset(config, name):
        return pl.DataFrame(schema=MINUTE_BARS_SCHEMA)
    return (
        scan_dataset(config, name, partition_col="trade_date", start=day, end=day, canonical=name)
        .select(COLUMNS)
        .collect()
    )


def _locks(config, log):
    held = defaultdict(lambda: defaultdict(set))
    # A reversal takes precedence over auto-rebuilding with the same rule version.
    for batch in log.filter((pl.col("rule_version") == VERSION) & pl.col("reverts").is_not_null())[
        "batch"
    ].unique():
        for row in events(config, batch=batch).iter_rows(named=True):
            held[row["trade_date"]][row["dataset"]].update(decode(row["payload"])["symbol"])
    return held


def _run(config, days, write, journal, stats, lookup, *, generate, staged=None, openings=None):
    if not days:
        return
    staged = staged or {}
    log = events(config, start=min(days), end=max(days), summary=True)
    locks = _locks(config, log)
    reviewed = set(log["trade_date"]) if staged else set()
    scope = (
        None
        if any(s is None for s in days.values())
        else sorted({s for names in days.values() for s in names})
    )
    daily = references(config, min(days), max(days), scope)
    by_day = daily.partition_by("trade_date", as_dict=True)
    for day, symbols in days.items():
        labels = [_read(config, name, day, write, staged) for name in INPUTS]
        retained = set()
        if write is not None and day in reviewed:
            history = events(config, start=day, end=day)
            for i, name in enumerate(INPUTS):
                if day not in staged.get(name, ()):
                    continue
                held = write.checkout(name).rows(f"trade_date={day}")
                restored = retain_decisions(
                    labels[i], held, history.filter(pl.col("dataset") == name)
                )
                if restored is not labels[i]:
                    retained.add(name)
                    labels[i] = restored
        (one, other_one), (five, other_five) = [split(df, symbols) for df in labels]
        rest: dict[str, pl.DataFrame] = dict(zip(INPUTS, [other_one, other_five], strict=True))
        result = plan_day(
            day,
            one,
            five,
            by_day.get((day,), daily.clear()),
            journal=journal,
            stats=stats,
            lookup=lookup,
            generate=generate,
            protected=locks[day],
            openings=openings,
        )
        for name, part in zip(INPUTS, [one, five], strict=True):
            if name in retained:
                result.setdefault(name, part)
        for name, part in result.items():
            if write is not None:
                rows = pl.concat([rest[name], part.select(COLUMNS)]).sort(BAR)
                write.checkout(name).rewrite(f"trade_date={day}", validate_dataframe(rows, name))


def _undo(config, undo, write, journal):
    history = events(config, batch=undo)
    if history.is_empty() or history["reverts"].is_not_null().any():
        raise ValueError("unknown or already reverted minute decision batch")
    for (name, day), records in history.partition_by(
        ["dataset", "trade_date"], as_dict=True
    ).items():
        current = _read(config, name, day, None, {})
        # A session may include both native evidence and other symbols built from 1m.
        delta = pl.concat([decode(blob) for blob in records["payload"]])
        original = reverse(current, delta)
        journal.add(name, day, delta.rename({"prior": "result", "result": "prior"}))
        if write:
            write.checkout(name).rewrite(f"trade_date={day}", original)


def _publish(config, write, journal):
    from cnequity.quality.publication import evaluate_publication

    names = {x["dataset"] for x in journal.records}
    if not names:
        return {}
    files = {
        name: [p for paths in write.checkout(name).changed().values() for p in paths]
        for name in names
    }
    report = evaluate_publication(
        replace(config, publication_gate="block"),
        write.run_id,
        max(x["trade_date"] for x in journal.records),
        {n: write.checkout(n).root for n in names},
        files,
        lake_write=write,
    )
    if report["blocked"]:
        raise RuntimeError(f"minute publication refused: {report.get('report_path')}")
    revisions = write.publish(
        {
            n: DatasetPublish(
                int(dataset_contract(n)["schema_version"]),
                data_contract_fingerprint(n),
                metadata={"minute_rule_version": VERSION, "reverts": journal.reverts},
            )
            for n in names
        },
        message=f"minute review {journal.batch}",
        record=journal.attach,
    )
    return {n: r.revision_id for n, r in revisions.items()}


def review_minutes(
    config: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    apply: bool = False,
    undo: str | None = None,
    fetch_ticks: bool = False,
    limit: int = 200,
    lookup: Lookup | None = None,
) -> dict:
    """Preview by default. Flipping apply commits the complete plan or nothing."""
    from cnequity.storage.lake_record import require_writable_lake

    if undo is not None and (not undo.strip() or start or end or symbols or fetch_ticks or lookup):
        raise ValueError("undo takes a whole batch without query filters")
    if (start and end and start > end) or limit < 1 or symbols == []:
        raise ValueError("invalid review window, symbol scope or evidence limit")
    if apply:
        require_writable_lake(config)
    batch = f"minute-{uuid.uuid4().hex}"
    journal = Journal(batch, reverts=undo)
    stats: Counter = Counter()
    with (
        planned_on(config) as plan,
        LakeWrite(config, batch) if apply else nullcontext() as write,
        BeijingSnapshots(config, limit) as snapshots,
    ):
        if write and plan:
            for n in (*INPUTS, "daily_bars"):
                write.expect(n, plan.revisions.get(n))
        if undo:
            _undo(config, undo, write, journal)
        else:
            days = _sessions(config, start, end, symbols)
            _run(
                config,
                days,
                write,
                journal,
                stats,
                lookup or (snapshots if fetch_ticks else None),
                generate="5m" in config.minute_bars_frequencies,
            )
        revisions = _publish(config, write, journal) if write else {}
    return {
        "apply": apply,
        "batch": batch if revisions else None,
        "reverts": undo,
        "rule_version": VERSION,
        "changes": sum(x["changes"] for x in journal.records),
        "stats": dict(stats),
        "tick_sessions_requested": snapshots.requests,
        "revisions": revisions,
    }


def during_compact(config, write, staged: dict, *, generate: bool, openings=None):
    """Review only accepted inputs in the writer's checkout before the publication gate."""
    days = defaultdict(set)
    by_dataset = defaultdict(set)
    for name, files in staged.items():
        pairs = pl.scan_parquet(files, hive_partitioning=False).select(DAY).unique().collect()
        for symbol, day in pairs.iter_rows():
            days[day].add(symbol)
            by_dataset[name].add(day)
    journal = Journal(write.run_id)
    stats: Counter = Counter()
    with BeijingSnapshots(config, config.minute_bars_verify_ticks) as snapshots:
        _run(
            config,
            {d: sorted(s) for d, s in sorted(days.items())},
            write,
            journal,
            stats,
            snapshots if config.minute_bars_verify_ticks else None,
            generate=generate,
            staged=by_dataset,
            openings=openings,
        )
        stats["tick_sessions_requested"] = snapshots.requests
    return journal, dict(stats)
