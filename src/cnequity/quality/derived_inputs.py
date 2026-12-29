"""Which days of a derived dataset were built from other input rows than the lake holds now.

A derived day (an industry return, a breadth count) is computed from its
inputs' rows on that day and the session before. Those rows can change after
the day was derived: the weekly deep re-read of ``daily_bars``, a hole
filled by the daily retry, a factor fix. A watermark only moves forward and
the planner's ``covered`` says only that rows are stored, so neither sees it.

Each derivation records, per day, a digest of exactly the input rows it read
(``_derived_inputs``, committed in the same snapshot as the rows it made, or
on its own when the rows came out unchanged). A day whose record is missing
or names other input rows than the lake holds now is derived again. So is one
derived under an earlier ``data_version``: a definition change is a new version,
and the version is part of the digest.
"""

from __future__ import annotations

import hashlib
from bisect import bisect_left
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

import polars as pl

#: The catalog table the records are kept in.
TABLE = "_derived_inputs"

COLUMNS = {
    "dataset": "VARCHAR",
    "period": "VARCHAR",
    "run": "VARCHAR",
    "recorded_at": "TIMESTAMPTZ",
    "inputs": "VARCHAR",
}

#: The finding a derivation reports its records in, for compact to commit.
CHECK = "derived_inputs"

#: Per derived dataset: the inputs it reads on the day itself, and on the session before.
SAME_DAY: dict[str, tuple[str, ...]] = {
    "industry_index": ("daily_bars", "adj_factors"),
    "market_breadth": ("daily_bars", "trading_status", "adj_factors"),
    "limit_prices": ("daily_bars", "trading_status", "adj_factors"),
}
PRIOR_SESSION: dict[str, tuple[str, ...]] = {
    "industry_index": ("daily_bars", "adj_factors"),
    "market_breadth": ("daily_bars", "adj_factors"),
    "limit_prices": ("daily_bars", "adj_factors"),
}

#: How far back a daily run looks for revised days; older ones are ``cne derive``'s.
WINDOW_DAYS = 45


def tracked(dataset: str) -> bool:
    return dataset in SAME_DAY


def input_digests(config, dataset: str, days: Iterable[date]) -> dict[date, str]:
    """One digest per day of every input row *dataset* reads for it.

    Taken before deriving: an input that changes while the day is derived
    leaves a record that no longer matches, so the day is derived again.
    """
    from cnequity.domain.schemas import DEFAULT_DATA_VERSION, data_version_for
    from cnequity.query.calendar import list_trading_dates
    from cnequity.storage.published import day_digests

    days = sorted(set(days))
    if not days:
        return {}
    names = sorted({*SAME_DAY[dataset], *PRIOR_SESSION[dataset]})
    digests = {name: day_digests(config, name) for name in names}
    sessions = list_trading_dates(config, days[0] - timedelta(days=30), days[-1])
    # The first version is left out: its records were written without one.
    version = data_version_for(dataset)
    definition = [] if version == DEFAULT_DATA_VERSION else [f"data_version={version}"]
    out: dict[date, str] = {}
    for day in days:
        at = bisect_left(sessions, day)
        prior = sessions[at - 1] if at else None
        parts = definition + [f"{name}={digests[name].get(day)}" for name in SAME_DAY[dataset]]
        parts += [
            f"{name}@prior={digests[name].get(prior) if prior else None}"
            for name in PRIOR_SESSION[dataset]
        ]
        out[day] = hashlib.sha256("|".join(parts).encode()).hexdigest()
    return out


def finding(dataset: str, digests: dict[date, str]) -> dict:
    """The record of what each of *digests*' days was derived from, for compact to commit."""
    return {
        "dataset": dataset,
        "check": CHECK,
        "severity": "info",
        "message": f"{len(digests)} day(s) derived from the inputs recorded",
        "inputs": {day.isoformat(): digest for day, digest in sorted(digests.items())},
        "asked_at": datetime.now(UTC).isoformat(),
    }


def attach(write, run_id: str, findings: Iterable[dict]) -> int:
    """Add the records in *findings* to this publication."""
    rows = [
        {
            "dataset": item["dataset"],
            "period": period,
            "run": f"run:{run_id}",
            "recorded_at": datetime.fromisoformat(item["asked_at"]),
            "inputs": digest,
        }
        for item in findings
        if item.get("check") == CHECK
        for period, digest in (item.get("inputs") or {}).items()
    ]
    if not rows:
        return 0
    frame = pl.DataFrame(rows).cast({"recorded_at": pl.Datetime("us", "UTC")})
    write.create(TABLE, COLUMNS)
    write.record_frame(TABLE, frame)
    return frame.height


def revised_days(config, dataset: str, start: date, end: date) -> list[date]:
    """The days in [*start*, *end*] with input rows whose record is missing or names others.

    Only days some input holds rows for: a day with none has nothing to derive.
    """
    from cnequity.quality.planned_coverage import ledger
    from cnequity.storage.published import day_digests

    held = {
        day
        for name in SAME_DAY[dataset]
        for day in day_digests(config, name)
        if start <= day <= end
    }
    if not held:
        return []
    current = input_digests(config, dataset, held)
    recorded: dict[str, str] = {}
    with ledger(config) as catalog:
        if catalog.has_table(TABLE):
            rows = (
                catalog.records(TABLE, "dataset, period, recorded_at, inputs")
                .filter(pl.col("dataset") == dataset)
                .sort("recorded_at")
            )
            recorded = dict(zip(rows["period"].to_list(), rows["inputs"].to_list(), strict=True))
    return sorted(day for day, digest in current.items() if recorded.get(day.isoformat()) != digest)
