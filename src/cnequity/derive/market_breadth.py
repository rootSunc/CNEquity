"""Recompute stored market breadth from the lake's current inputs, for ``cne derive``.

The daily step (``steps.finalize``) computes :func:`days_due`: the sessions not stored
yet and those of the last 45 days whose inputs changed. A change further back is
``cne derive market_breadth``'s.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.domain.datasets import DATASETS
from cnequity.domain.market_time import shanghai_today
from cnequity.domain.schemas import data_version_for
from cnequity.query.breadth import (
    MARKET_BREADTH_METRICS,
    _read_trading_status,
    compute_market_breadth,
    compute_market_breadth_days,
)
from equitylake_core.partitions import partition_value_expr

__all__ = [
    "INPUTS",
    "MARKET_BREADTH_METRICS",
    "START",
    "compute_market_breadth",
    "days_due",
    "derive_market_breadth",
    "validate_market_breadth_snapshot",
    "_read_trading_status",
]

#: The datasets a derivation reads.
INPUTS = ("daily_bars", "trading_status", "adj_factors", "trading_calendar")

#: The first day breadth is computed for.
START = date(2001, 1, 1)

_METRICS = frozenset(MARKET_BREADTH_METRICS)


def validate_market_breadth_snapshot(df: pl.DataFrame) -> pl.DataFrame:
    """Reject partial or duplicated derived metric sets before staging."""
    if df.is_empty():
        return df
    required = {"trade_date", "metric_id", "value"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise RuntimeError(
            "market_breadth: derived snapshot is missing required column(s): " + ", ".join(missing)
        )
    if df["trade_date"].n_unique() != 1:
        raise RuntimeError("market_breadth: derived snapshot must contain exactly one trade_date")
    valid = df.filter(pl.col("metric_id").is_in(sorted(_METRICS)) & pl.col("value").is_not_null())
    if df.height != len(_METRICS) or (
        valid.height != len(_METRICS) or valid.get_column("metric_id").n_unique() != len(_METRICS)
    ):
        raise RuntimeError(
            "market_breadth: incomplete derived snapshot; expected exactly "
            f"{len(_METRICS)} unique non-null metrics, got {df.height} row(s)"
        )
    values = {
        row["metric_id"]: row["value"]
        for row in valid.select("metric_id", "value").iter_rows(named=True)
    }
    total = values["total_count"]
    counts = [values[name] for name in ("advance_count", "decline_count", "flat_count")]
    if (
        total is None
        or total <= 0
        or any(
            value < 0 for value in [*counts, values["limit_up_count"], values["limit_down_count"]]
        )
        or not 0 <= values["advance_ratio"] <= 1
        or sum(counts) != total
        or values["limit_up_count"] > values["advance_count"]
        or values["limit_down_count"] > values["decline_count"]
        or abs(values["advance_ratio"] - values["advance_count"] / total) > 1e-6
    ):
        raise RuntimeError("market_breadth: derived snapshot violates count/ratio invariants")
    return df


def days_due(config: Config, through: date) -> list[date]:
    """The sessions a daily run derives: not stored yet, or stored from inputs that changed.

    Changed inputs are looked for ``derived_inputs.WINDOW_DAYS`` back. Missing
    days are looked for as far, or from the watermark when the lake has been
    idle longer; a lake without breadth gets every session it has bars for.
    """
    from cnequity.quality import derived_inputs
    from cnequity.quality.verify import covered_through
    from cnequity.storage.published import day_digests

    window = max(START, through - timedelta(days=derived_inputs.WINDOW_DAYS))
    mark = covered_through(config, "market_breadth")
    first = START if mark is None else min(window, mark + timedelta(days=1))
    held = {day for day in day_digests(config, "daily_bars") if first <= day <= through}
    revised = derived_inputs.revised_days(config, "market_breadth", window, through)
    return sorted((held - day_digests(config, "market_breadth").keys()) | (held & set(revised)))


def derive_market_breadth(
    config: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    full: bool = False,
    days: Iterable[date] | None = None,
    output,
) -> dict:
    """Recompute ``market_breadth`` and write the days that come out different.

    With *days*, exactly those. With *full*, or a window, every day with bars
    (within the window) is recomputed. Otherwise only the days not stored yet
    and those whose input rows are not the ones recorded when they were computed.

    ``records`` in the result is what each day was computed from, to publish
    with the rows. A stored day the inputs no longer give an answer for keeps
    its rows and is named in ``days_without_result``.
    """
    from cnequity.domain.schemas import with_provenance
    from cnequity.quality import derived_inputs
    from cnequity.storage.derived_output import changed_days
    from cnequity.storage.published import day_digests

    name = "market_breadth"
    first, last = max(start or START, START), end or shanghai_today()
    held = {day for day in day_digests(config, "daily_bars") if first <= day <= last}
    if days is not None:
        days = sorted(set(days))
    elif full or start or end:
        days = sorted(held)
    else:
        stored_days = day_digests(config, name).keys()
        revised = derived_inputs.revised_days(config, name, first, last)
        days = sorted((held - stored_days) | (held & set(revised)))
    if not days:
        return {"rows": 0, "days": 0, "note": f"no market_breadth day to derive through {last}"}

    # Before reading the inputs: a change from here on leaves a record that no longer matches.
    derived_from = derived_inputs.input_digests(config, name, days)
    computed, without = [], []
    for day, rows in compute_market_breadth_days(config, days):
        if rows.is_empty():
            without.append(day)
        else:
            computed.append(validate_market_breadth_snapshot(rows))

    spec, version = DATASETS[name], data_version_for(name)
    label = partition_value_expr(pl.col("trade_date"), spec.partition_granularity).cast(pl.Utf8)
    fresh = pl.concat(computed) if computed else pl.DataFrame(schema={"trade_date": pl.Date})
    changed: set[date] = set()
    lost: list[date] = []
    written = 0
    asked = pl.DataFrame({"trade_date": days}).with_columns(label.alias("period"))
    for (period,), group in sorted(asked.partition_by("period", as_dict=True).items()):
        partition = f"{spec.partition_col}={period}"
        stored = output.rows(partition)
        here = group["trade_date"].to_list()
        mine = fresh.filter(pl.col("trade_date").is_in(here))
        if stored is not None:
            lost += sorted(set(without) & set(here) & set(stored["trade_date"]))
        if mine.is_empty():
            continue
        if stored is None:
            different = set(mine["trade_date"])
        else:
            days_computed = pl.col("trade_date").is_in(mine["trade_date"].unique().to_list())
            before = stored.filter(days_computed)
            # An equal count under an earlier definition is rewritten too, or a
            # reader could not tell which definition a day follows.
            earlier = before.filter(pl.col("data_version") != version)
            different = changed_days(name, before, mine) | set(earlier["trade_date"])
        if not different:
            continue
        rows = with_provenance(
            mine.filter(pl.col("trade_date").is_in(sorted(different))),
            source="derived",
            data_version=version,
        )
        written += rows.height
        if stored is not None:
            kept = stored.filter(~pl.col("trade_date").is_in(sorted(different)))
            rows = pl.concat([kept, rows.select(kept.columns).cast(dict(kept.schema))])
        output.write(partition, rows.sort("trade_date", "metric_id"), "part-000.parquet")
        changed |= different
    return {
        "rows": written,
        "days": len(days),
        "days_changed": len(changed),
        "first": str(days[0]),
        "last": str(days[-1]),
        "days_without_result": [str(day) for day in lost],
        "records": [derived_inputs.finding(name, derived_from)],
    }
