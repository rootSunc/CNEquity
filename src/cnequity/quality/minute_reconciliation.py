"""Cross-frequency checks on unadjusted, exchange-local bars."""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.domain.schemas import MINUTE_BARS_SCHEMA
from cnequity.query.resample import continuous_bar_slot, resample_trade_bars
from cnequity.storage.minute_decisions import BAR as BAR

DAY = BAR[:2]
PRICES = ["open", "high", "low", "close"]
VALUES = [*PRICES, "volume", "amount"]
ACTIVE = (pl.col("volume") > 0) | (pl.col("amount") > 0)


def eligible(frame: pl.DataFrame, minutes: int) -> pl.DataFrame:
    """Isolate bad sessions rather than letting one rejected key poison a batch."""
    if frame.is_empty():
        return frame
    stamp = pl.col("bar_time")
    clock = stamp.dt.hour().cast(pl.Int32) * 60 + stamp.dt.minute()
    good = (
        (pl.col("frequency") == f"{minutes}m")
        & (stamp.dt.date() == pl.col("trade_date"))
        & (stamp.dt.second() == 0)
        & (stamp.dt.microsecond() == 0)
        & (clock % minutes == 0)
        & (clock.is_between(570 + minutes, 690) | clock.is_between(780 + minutes, 900))
        & pl.all_horizontal(pl.col(k).is_finite() for k in VALUES)
        & (pl.col("low") > 0)
        & (pl.col("low") <= pl.min_horizontal("open", "close"))
        & (pl.col("high") >= pl.max_horizontal("open", "close"))
        & (pl.col("volume") >= 0)
        & (pl.col("amount") >= 0)
    )
    complete = frame.group_by(DAY).agg(
        (
            good.fill_null(False).all()
            & ACTIVE.any()
            & (pl.len() == 240 // minutes)
            & (continuous_bar_slot(minutes).n_unique() == pl.len())
        ).alias("_ok")
    )
    return frame.join(complete.filter("_ok"), on=DAY, how="semi")


def daily_comparison(frame: pl.DataFrame, daily: pl.DataFrame) -> pl.DataFrame:
    """Compare only complete sessions and unique, traded daily references."""
    if "data_version" in daily.columns:
        # Legacy daily v1 reported lots for some providers, not shares.
        daily = daily.with_columns(
            volume=pl.when(pl.col("data_version") == "v2").then(pl.col("volume"))
        )
    reference = daily.filter((pl.len().over(DAY) == 1) & ACTIVE).select(*DAY, *VALUES)
    return (
        resample_trade_bars(frame, "1d")
        .join(reference, on=DAY, suffix="_daily")
        .with_columns(
            price_diff=pl.any_horizontal(
                (pl.col(k) - pl.col(k + "_daily")).abs() >= 0.005 for k in PRICES
            ),
            volume_diff=((pl.col("volume") - pl.col("volume_daily")).abs() > 100).fill_null(False),
            amount_diff=(
                (pl.col("amount_daily") > 0)
                & (
                    (pl.col("amount") - pl.col("amount_daily")).abs()
                    > pl.col("amount_daily") * 1e-4
                )
            ).fill_null(False),
        )
    )


def amount_tolerance(amount):
    """Allow cent rounding and the precision of the vendor's turnover field."""
    return 0.01 + amount * 1e-6


def compare_intervals(expected: pl.DataFrame, actual: pl.DataFrame) -> pl.DataFrame:
    """Keep intraday discrepancies even when adjacent volume errors cancel."""
    return (
        actual.select(*BAR, *VALUES)
        .join(expected.select(*BAR, *VALUES), on=BAR, how="full", coalesce=True, suffix="_expected")
        .with_columns(
            missing=pl.col("open").is_null() | pl.col("open_expected").is_null(),
            price_diff=pl.any_horizontal(pl.col(k) != pl.col(k + "_expected") for k in PRICES),
            volume_diff=pl.col("volume") != pl.col("volume_expected"),
            amount_diff=(pl.col("amount") - pl.col("amount_expected")).abs()
            > amount_tolerance(pl.col("amount")),
        )
    )


def counts(diff: pl.DataFrame) -> dict[str, int]:
    cols = [c for c in ("missing", "price_diff", "volume_diff", "amount_diff") if c in diff.columns]
    return {"compared": diff.height, **diff.select(cols).sum().row(0, named=True)}


def cross_frequency_findings(config, start: date, end: date) -> list[dict]:
    from cnequity.domain.datasets import RESAMPLED_MINUTE_DATASETS
    from cnequity.query.parquet_scan import has_dataset, scan_dataset
    from cnequity.query.resample import resample_minute_history

    names = {"minute_bars": "1m", "minute_bars_5m": "5m", **RESAMPLED_MINUTE_DATASETS}
    sources = {
        n: scan_dataset(config, n, partition_col="trade_date", start=start, end=end, canonical=n)
        for n in [*names, "daily_bars"]
        if has_dataset(config, n)
    }
    sources = {
        n: q for n, q in sources.items() if set([*DAY, *VALUES]) <= set(q.collect_schema().names())
    }
    if len(sources) < 2:
        return []
    days = set()
    for name in names:
        if name in sources:
            days.update(sources[name].select(pl.col("trade_date").unique()).collect()["trade_date"])
    findings = []

    def report(name, check, day, diff):
        summary = counts(diff)
        if not any(n for k, n in summary.items() if k != "compared"):
            return
        flags = [k for k in summary if k != "compared"]
        wrong = diff.filter(pl.any_horizontal(flags))
        findings.append(
            dict(
                dataset=name,
                check=check,
                severity="warning",
                trade_date=str(day),
                message=f"{day}: {wrong.height} mismatches in {summary['compared']} comparisons",
                **summary,
                symbols=wrong["symbol"].n_unique(),
                examples=wrong.select("symbol", pl.col("bar_time").cast(pl.String))
                .head(5)
                .to_dicts(),
            )
        )

    for day in sorted(days):
        frames = {n: q.filter(pl.col("trade_date") == day).collect() for n, q in sources.items()}

        empty = pl.DataFrame(schema=MINUTE_BARS_SCHEMA)
        fine = frames.get("minute_bars", empty)
        coarse = frames.get("minute_bars_5m", empty)
        one = eligible(fine, 1)
        five = eligible(coarse, 5)
        for name, valid in (("minute_bars", one), ("minute_bars_5m", five)):
            if not valid.is_empty() and "daily_bars" in frames:
                report(
                    name, "minute_daily_values", day, daily_comparison(valid, frames["daily_bars"])
                )
        # An incomplete finer day still owns its key. Never substitute the other feed.
        fallback = five.join(fine.select(DAY).unique(), on=DAY, how="anti")
        for name, freq in names.items():
            if name not in frames or freq == "1m":
                continue
            if freq == "5m":
                expected = resample_trade_bars(one, "5m")
                actual = coarse.join(one.select(DAY).unique(), on=DAY, how="semi")
            else:
                expected = resample_minute_history(one, fallback, freq)
                actual = frames[name].join(expected.select(DAY).unique(), on=DAY, how="semi")
            report(name, "minute_cross_frequency", day, compare_intervals(expected, actual))
    return findings
