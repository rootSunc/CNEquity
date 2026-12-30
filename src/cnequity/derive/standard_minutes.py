"""Plan one session of historical minute bars. No writes or implicit network."""

from __future__ import annotations

import json
from collections import Counter
from datetime import date, timedelta
from functools import cache

import polars as pl

from cnequity.domain.market_time import is_session_final, shanghai_today
from cnequity.domain.schemas import DAILY_BARS_SCHEMA, MINUTE_BARS_SCHEMA
from cnequity.quality.minute_evidence import Lookup, verify_prices, verify_shifts
from cnequity.quality.minute_reconciliation import (
    ACTIVE,
    BAR,
    DAY,
    PRICES,
    VALUES,
    compare_intervals,
    counts,
    daily_comparison,
    eligible,
)
from cnequity.query.minute_opening import reconcile_beijing_openings
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.query.resample import RESAMPLE_VERSION, resample_minute_history
from cnequity.storage.minute_decisions import COLUMNS, FIVE, ONE, Journal


def references(config, start: date, end: date, symbols: list[str] | None = None) -> pl.DataFrame:
    """A missing prior close is not evidence that a 5m extreme was carried."""
    empty = pl.DataFrame(schema=DAILY_BARS_SCHEMA)
    if not has_dataset(config, "daily_bars"):
        return empty
    data = scan_dataset(
        config,
        "daily_bars",
        partition_col="trade_date",
        start=start - timedelta(days=21),
        end=end,
        symbols=symbols,
        canonical="daily_bars",
    )
    if not {*DAY, *PRICES, "volume", "amount"} <= set(data.collect_schema().names()):
        return empty
    held = data.filter(ACTIVE).collect().sort(DAY)
    prev = pl.col("close").shift(1).over("symbol")
    if "pre_close" in held.columns:
        prev = pl.coalesce("pre_close", prev)
    return held.with_columns(previous=prev).filter(pl.col("trade_date") >= start)


def split(frame: pl.DataFrame, symbols: list[str] | None) -> tuple[pl.DataFrame, pl.DataFrame]:
    if frame.is_empty():
        blank = pl.DataFrame(schema=MINUTE_BARS_SCHEMA)
        return blank, blank
    if symbols is None:
        return frame, frame.clear()
    mask = pl.col("symbol").is_in(symbols)
    return frame.filter(mask), frame.filter(~mask)


def _changes(
    before: pl.DataFrame, after: pl.DataFrame, method: str, proof: dict | None = None
) -> pl.DataFrame:
    """Interval identities include both the time and, through dataset, the frequency."""
    fields = [*VALUES, "source", "data_version"]
    diff = (
        before.select(*BAR, pl.struct(COLUMNS).alias("prior"))
        .join(
            after.select(*BAR, pl.struct(COLUMNS).alias("result")),
            on=BAR,
            how="full",
            coalesce=True,
            validate="1:1",
        )
        .filter(
            pl.any_horizontal(
                pl.col("prior").struct.field(k).ne_missing(pl.col("result").struct.field(k))
                for k in fields
            )
        )
    )
    if method == "aggregate_1m":
        details = {"input": ONE, "bars": 5, "resample_version": RESAMPLE_VERSION}
        delta = diff.with_columns(rule=pl.lit(method), evidence=pl.lit(json.dumps(details)))
        if proof:
            witnessed = pl.DataFrame(
                [
                    (
                        *key,
                        "aggregate_1m+snapshot",
                        json.dumps({**details, **value}, sort_keys=True),
                    )
                    for key, value in proof.items()
                ],
                schema=[*BAR, "rule", "evidence"],
                orient="row",
            )
            delta = delta.update(witnessed, on=BAR)
        return delta
    if proof:
        evidence = pl.Series(
            "evidence",
            [
                json.dumps(proof[key], sort_keys=True, default=str)
                for key in diff.select(BAR).iter_rows()
            ],
            dtype=pl.String,
        )
    else:
        evidence = pl.lit("{}").alias("evidence")
    rule = pl.lit(method)
    if method == "price" and proof:
        rule = pl.Series(
            "rule",
            [
                "opening+snapshot"
                if "opening" in proof[k] and "hosts" in proof[k]
                else "opening"
                if "opening" in proof[k]
                else "snapshot"
                for k in diff.select(BAR).iter_rows()
            ],
            dtype=pl.String,
        )
    return diff.with_columns(rule.alias("rule"), evidence)


def _patch(frame, valid, daily, step, lookup, stats, at, openings):
    """Apply the auction and snapshot rules together, logging each bar only once."""
    if valid.is_empty() or daily.is_empty():
        return frame, {}
    candidates = valid.filter(
        pl.col("symbol").str.ends_with(".BJ")
        & (pl.col("source") == "tdx_protocol").all().over("symbol")
    )
    if candidates.is_empty():
        return frame, {}
    proof = {}
    reference = daily.filter(pl.col("source").is_in(["bse", "tdx_protocol", "sina"]))
    corrected = candidates
    if not reference.is_empty():
        # A manual preview stays offline. A capture can use the existing,
        # bounded 1m lookup for a carried extreme in a native 5m opening.
        corrected = (
            openings(candidates, f"{step}m", reference)
            if openings is not None
            else reconcile_beijing_openings(
                candidates, f"{step}m", reference, lambda _: pl.DataFrame()
            )
        )
        if corrected is not candidates:
            quotes = {r["symbol"]: r for r in reference.iter_rows(named=True)}
            for row in _changes(candidates, corrected, "opening").iter_rows(named=True):
                key = tuple(row[k] for k in BAR)
                quote = quotes[row["symbol"]]
                proof[key] = {
                    "opening": quote["open"],
                    "source": quote["source"],
                    "observed_at": quote["fetched_at"],
                }
            stats[f"openings_{step}m"] += len(proof)
    if lookup is not None:
        edits, disputed = verify_prices(corrected, daily, step, lookup)
        stats["unresolved_evidence"] += len(disputed)
        if edits:
            stats[f"verified_{step}m"] += len(edits)
            corrected = corrected.update(pl.DataFrame([r for r, _ in edits]), on=BAR)
            for row, evidence in edits:
                proof.setdefault(tuple(row[k] for k in BAR), {}).update(evidence)
    if not proof:
        return frame, {}
    keys = pl.DataFrame(list(proof), schema=BAR, orient="row")
    patches = corrected.join(keys, on=BAR, how="semi").select(*BAR, *PRICES, fetched_at=pl.lit(at))
    return frame.update(patches, on=BAR), proof


def _report(stats, frame, daily, step, stage):
    if frame.is_empty() or daily.is_empty():
        return
    summary = counts(daily_comparison(frame, daily))
    stats.update({f"{stage}_{step}m_{key}": value for key, value in summary.items()})


def plan_day(
    day: date,
    one: pl.DataFrame,
    five: pl.DataFrame,
    daily: pl.DataFrame,
    *,
    journal: Journal,
    stats: Counter,
    lookup: Lookup | None = None,
    generate: bool = True,
    openings=None,
    protected: dict[str, set[str]] | None = None,
) -> dict[str, pl.DataFrame]:
    """Draft whole symbol-days, preserving unresolved and partial native inputs."""
    if day > shanghai_today() or not is_session_final(day):
        stats["unsettled_days"] += 1
        return {}
    protected = protected or {}
    # Price and boundary checks share one snapshot request per symbol-day.
    if lookup is not None:
        lookup = cache(lookup)
    fine = eligible(one, 1)
    native = eligible(five, 5)
    stats["incomplete_1m"] += one.filter(ACTIVE)["symbol"].n_unique() - fine["symbol"].n_unique()
    stats["incomplete_5m"] += five.filter(ACTIVE)["symbol"].n_unique() - native["symbol"].n_unique()
    _report(stats, fine, daily, 1, "before")
    _report(stats, native, daily, 5, "before")
    allowed = fine.filter(~pl.col("symbol").is_in(sorted(protected.get(ONE, set()))))
    updated, proof = _patch(one, allowed, daily, 1, lookup, stats, journal.at, openings)
    out = {}
    if proof:
        journal.add(ONE, day, _changes(one, updated, "price", proof))
        fine = eligible(updated, 1)
        out[ONE] = updated
    _report(stats, fine, daily, 1, "after")
    # Never use a partial 1m day as permission to patch the 5m day underneath it.
    fallback = native.join(one.select(DAY).unique(), on=DAY, how="anti")
    locked = sorted(protected.get(FIVE, set()))
    fallback = fallback.filter(~pl.col("symbol").is_in(locked))
    coarse, proof = _patch(five, fallback, daily, 5, lookup, stats, journal.at, openings)
    if proof:
        journal.add(FIVE, day, _changes(five, coarse, "price", proof))
        out[FIVE] = coarse
    build = fine.filter(~pl.col("symbol").is_in(locked))
    if not generate:
        build = build.join(five.select(DAY).unique(), on=DAY, how="semi")
    if not build.is_empty():
        # A conflicting reference can't make known bad finer bars replace good coarser ones.
        if not daily.is_empty():
            conflicts = daily_comparison(build, daily).filter(pl.col("price_diff"))
            stats["unresolved_1m"] += conflicts.height
            build = build.join(conflicts.select(DAY), on=DAY, how="anti")
        if not build.is_empty():
            rolled = resample_minute_history(build, coarse.clear(), "5m").drop("resampled_from")
            group = build.select(DAY).unique()
            original = coarse.join(group.select(DAY), on=DAY, how="semi")
            compared = compare_intervals(rolled, original)
            native_days = original.filter(pl.col("source") != "derived").select(DAY).unique()
            stats.update({"input_5m_" + k: v for k, v in counts(compared).items()})
            disputed = compared.join(native_days, on=DAY, how="semi").filter(
                pl.col("volume_diff")
                | pl.col("amount_diff")
                | (pl.col("close") != pl.col("close_expected"))
            )
            conflict = disputed.select(DAY).unique()
            shifts = {}
            if lookup is not None and not disputed.is_empty():
                shifts = verify_shifts(disputed, build, native, daily, lookup)
                if shifts:
                    accepted = (
                        pl.DataFrame(list(shifts), schema=BAR, orient="row").select(DAY).unique()
                    )
                    stats["verified_5m_shift_days"] += accepted.height
                    conflict = conflict.join(accepted, on=DAY, how="anti")
            stats["conflicting_5m_days"] += conflict.height
            group = group.join(conflict, on=DAY, how="anti")
            # A bar the vendor states alike stays as captured: relabelling it would
            # rewrite the row and log a decision that changes no value.
            replaced = compared.filter(
                pl.any_horizontal("missing", "price_diff", "volume_diff", "amount_diff")
            ).select(BAR)
            rebuilt = (
                rolled.join(group, on=DAY)
                .join(replaced, on=BAR, how="semi")
                .with_columns(
                    source=pl.lit("derived"),
                    data_version=pl.lit("v1"),
                    fetched_at=pl.lit(journal.at),
                )
                .select(COLUMNS)
            )
            old = original.join(rebuilt.select(BAR), on=BAR, how="semi")
            delta = _changes(old, rebuilt, "aggregate_1m", shifts)
            if not delta.is_empty():
                journal.add(FIVE, day, delta)
                stats["aggregated_5m_days"] += delta.select(DAY).n_unique()
                rest = coarse.join(rebuilt.select(BAR), on=BAR, how="anti")
                coarse = pl.concat([rest.select(COLUMNS), rebuilt]).sort(BAR)
                out[FIVE] = coarse
    _report(stats, eligible(coarse, 5), daily, 5, "after")
    return out
