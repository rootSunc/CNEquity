"""Corroborate price corrections and 5m interval boundaries in a settled session."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from datetime import date, timedelta

import polars as pl

from cnequity.datasets.minute_bars.evidence import Evidence
from cnequity.quality.minute_reconciliation import (
    BAR,
    DAY,
    PRICES,
    amount_tolerance,
    daily_comparison,
)
from cnequity.query.resample import resample_trade_bars

Lookup = Callable[[str, date], Evidence | None]


def _end(clock: int, step: int) -> int:
    if clock == 565:
        return 570 + step
    start, stop = (570, 690) if clock <= 690 else (780, 900)
    return min(stop, start + ((clock - start) // step + 1) * step)


def _buckets(obs: Evidence, step: int):
    buckets = defaultdict(list)
    for clock, price, lots in obs.prints:
        buckets[_end(clock, step)].append((clock, price / 100, lots))
    return buckets


def _offsets(left: dict, right: dict) -> bool:
    """Only redistribute volume and turnover within an adjacent pair."""
    if right["bar_time"] - left["bar_time"] != timedelta(minutes=5):
        return False
    for row in (left, right):
        if not (row["volume_diff"] and row["amount_diff"]):
            return False
        shares = row["volume_expected"] - row["volume"]
        amount = row["amount_expected"] - row["amount"]
        if shares * amount <= 0 or row["volume_expected"] <= 0 or row["amount_expected"] <= 0:
            return False
    volume = left["volume"] + right["volume"]
    if volume != left["volume_expected"] + right["volume_expected"]:
        return False
    turnover = left["amount"] + right["amount"]
    expected = left["amount_expected"] + right["amount_expected"]
    return abs(turnover - expected) <= amount_tolerance(turnover)


def verify_shifts(
    conflicts: pl.DataFrame,
    fine: pl.DataFrame,
    native: pl.DataFrame,
    daily: pl.DataFrame,
    lookup: Lookup,
) -> dict:
    """Return evidence only if every disagreement in a complete day is explained.

    Snapshots verify share counts and final prices. They cannot establish turnover
    from rounded lots, so take amounts only from 1m and require pair conservation.
    """
    days = conflicts.filter(pl.col("symbol").str.ends_with(".BJ")).select(DAY).unique()
    if days.is_empty() or daily.is_empty():
        return {}
    for frame in (fine, native):
        days = (
            frame.join(days, on=DAY, how="semi")
            .group_by(DAY)
            .agg((pl.col("source") == "tdx_protocol").fill_null(False).all().alias("tdx"))
            .filter("tdx")
            .select(DAY)
        )
    if days.is_empty():
        return {}
    checked = daily_comparison(fine.join(days, on=DAY, how="semi"), daily)
    matches = checked.filter(~pl.col("price_diff") & ~pl.col("amount_diff")).select(DAY)
    candidates = conflicts.join(matches, on=DAY, how="semi").sort(BAR)
    proof = {}
    for (symbol, day), bars in candidates.partition_by(DAY, as_dict=True).items():
        rows = bars.to_dicts()
        if len(rows) % 2 or not all(
            _offsets(a, b) for a, b in zip(rows[::2], rows[1::2], strict=True)
        ):
            continue
        obs = lookup(symbol, day)
        if not obs or len({host.partition(":")[0] for host in obs.hosts}) != 2:
            continue
        buckets = _buckets(obs, 5)
        verified = {}
        for i, row in enumerate(rows):
            at = row["bar_time"]
            tape = buckets[at.hour * 60 + at.minute]
            if not tape:
                break
            lots = sum(t[2] for t in tape)
            if lots * 100 != row["volume_expected"] or tape[-1][1] != row["close_expected"]:
                break
            verified[symbol, day, at] = {
                "hosts": obs.hosts,
                "interval_lots": lots,
                "last": tape[-1][1],
                "paired_with": rows[i - 1 if i % 2 else i + 1]["bar_time"].isoformat(),
            }
        else:
            proof.update(verified)
    return proof


def _propose(rows: pl.DataFrame, reference: dict, obs: Evidence, step: int):
    buckets = _buckets(obs, step)
    changed_sides = {
        side
        for side, extreme in (("high", max), ("low", min))
        if extreme(rows.filter((pl.col("volume") > 0) | (pl.col("amount") > 0))[side])
        != reference[side]
    }
    changes = []
    for bar in rows.iter_rows(named=True):
        at = bar["bar_time"]
        slot = at.hour * 60 + at.minute
        tape = buckets[slot]
        if not tape or not (bar["volume"] > 0 or bar["amount"] > 0):
            continue
        if tape[-1][1] != bar["close"] or sum(r[2] for r in tape) * 100 != bar["volume"]:
            continue
        patch = {}
        proof = []
        auction = tape[0]
        if auction[0] == 565 and auction[2] == 0 and auction[1] == reference["open"] != bar["open"]:
            patch["open"] = auction[1]
            proof.append(auction)
        for side, extreme in (("high", max), ("low", min)):
            if side not in changed_sides:
                continue
            target = reference[side]
            observed = extreme(tape, key=lambda r: r[1])
            # Only widen with a witnessed price. A daily high alone never
            # tells us which interval traded there.
            if (
                observed[1] == target
                and observed[2] == 0
                and extreme(target, bar[side]) != bar[side]
            ):
                patch[side] = target
                proof.append(observed)
            # To shrink, the first interval itself must reach the daily
            # bound. A compatible extreme *later* in the day proves nothing.
            if (
                step == 5
                and slot == 575
                and bar[side] == reference.get("previous")
                and extreme(bar[side], target) != target
                and bar["open"] == reference["open"]
                and 571 <= obs.prints[0][0] < 575
                and extreme(observed[1], bar["open"], bar["close"]) == target
            ):
                patch[side] = target
                proof.append(observed)
        if patch:
            opening = patch.get("open", bar["open"])
            patch["high"] = max(patch.get("high", bar["high"]), opening)
            patch["low"] = min(patch.get("low", bar["low"]), opening)
            updates = {key: patch.get(key, bar[key]) for key in PRICES[:3]}
            changes.append(
                (
                    {**{k: bar[k] for k in BAR}, **updates},
                    {
                        "hosts": obs.hosts,
                        "observations": proof,
                        "interval_lots": bar["volume"] // 100,
                        "last": tape[-1][1],
                        "first_minute": tape[0][0],
                        "daily": {k: reference[k] for k in PRICES},
                        "previous": reference.get("previous"),
                    },
                )
            )
    if not changes:
        return []
    candidate = rows.update(pl.DataFrame([x[0] for x in changes]), on=BAR)
    rolled = resample_trade_bars(candidate, "1d")
    if rolled.select(PRICES).rows() != [tuple(reference[k] for k in PRICES)]:
        return []
    return changes


def verify_prices(frame: pl.DataFrame, daily: pl.DataFrame, step: int, lookup: Lookup):
    """Only request evidence for OHLC mismatches. Returns edits and unresolved keys."""
    eligible = frame.filter(
        pl.col("symbol").str.ends_with(".BJ")
        & (pl.col("source") == "tdx_protocol").all().over("symbol")
    )
    if eligible.is_empty() or daily.is_empty():
        return [], []
    comp = daily_comparison(eligible, daily)
    wrong = comp.filter(pl.col("price_diff") & (pl.col("close") == pl.col("close_daily")))
    edits = []
    unresolved = []
    if wrong.is_empty():
        return edits, unresolved
    symbols = wrong["symbol"].sort().to_list()
    targets = eligible.filter(pl.col("symbol").is_in(symbols)).partition_by("symbol", as_dict=True)
    by_symbol = {r["symbol"]: r for r in daily.iter_rows(named=True)}
    for symbol in symbols:
        reference = by_symbol[symbol]
        obs = lookup(symbol, reference["trade_date"])
        proposals = _propose(targets[(symbol,)], reference, obs, step) if obs else []
        if not proposals:
            unresolved.append(symbol)
        edits.extend(proposals)
    return edits, unresolved
