"""Price-only proposals supported by a specific interval of a completed session."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from datetime import date

import polars as pl

from cnequity.datasets.minute_bars.evidence import Evidence
from cnequity.quality.minute_reconciliation import BAR, PRICES, daily_comparison
from cnequity.query.resample import resample_trade_bars

Lookup = Callable[[str, date], Evidence | None]


def _end(clock: int, step: int) -> int:
    if clock == 565:
        return 570 + step
    start, stop = (570, 690) if clock <= 690 else (780, 900)
    return min(stop, start + ((clock - start) // step + 1) * step)


def _propose(rows: pl.DataFrame, reference: dict, obs: Evidence, step: int):
    buckets = defaultdict(list)
    for clock, price, lots in obs.prints:
        buckets[_end(clock, step)].append((clock, price / 100, lots))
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
