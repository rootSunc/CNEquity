"""Import intraday history the source no longer serves, from the user's own files.

TDX keeps ~95 sessions of 1-minute bars and ~491 of 5-minute bars, so older
intraday history can only come from somewhere else. This imports it from local
parquet or csv files in the ``minute_bars`` contract, under three rules:

* **Only before the source horizon.** A day TDX still serves is fetched with
  ``cne backfill``, which leaves raw evidence; an imported day is never one
  the lake could fetch, so imported and fetched rows never meet.
* **A symbol-day is the unit.** It is accepted whole or rejected whole, and a
  symbol-day the lake already holds (from any source) is left alone.
* **Checked against ``daily_bars``.** The day's minute turnover, volume and
  last close must agree with the separately fetched daily bar. That is what
  catches a 手 file (volume 100× short), adjusted prices (close off the raw
  daily close) and the wrong symbol or day. Measured on 136,432 fetched
  symbol-days (2026-11-03..28): turnover, volume and close all agreed within
  these bounds, every one of them. Run over the lake's own fetched bars from
  before the horizon (1m 2026-04-01..03, 5m 2025-03-03..05), 97% passed; the
  rest were zero-volume padding days of untraded funds, which have no daily
  bar, and 12 (1m) / 14 (5m) thin Shenzhen LOFs whose minute turnover TDX
  reports above its own daily figure.

Not checked: minute highs and lows against the daily range. On the same sample
1,429 fund symbol-days (LOFs/ETFs) had a minute high or low outside the daily
bar's, with volume, turnover and close all matching, so it would reject good
data. Zero-volume bars may also break OHLC order (a padding bar carries a
stale close), so the order check covers traded bars only.

Rows are stamped ``source="user_import"``. Nothing is copied: the receipt under
``meta/imports/<dataset>/`` keeps each file's sha256, what was accepted and
why the rest was rejected.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl

from cnequity.datasets.minute_bars.source import SESSIONS, bars_per_session
from cnequity.domain.datasets import get_dataset, intraday_datasets
from cnequity.domain.market_time import shanghai_today
from cnequity.domain.schemas import normalize_with_source
from cnequity.meta_layout import IMPORT_RECEIPTS
from cnequity.quality.intraday_checks import (
    DAILY_BARS_SHARES_VERSION,
    LOT_SHARES,
    RECONCILE_HIGH,
    RECONCILE_LOW,
)
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.steps.common import write_simple
from equitylake_core.files import write_json_atomic

SOURCE = "user_import"
FREQUENCY_DATASETS = {frequency: intraday_datasets()[frequency] for frequency in ("1m", "5m")}
#: The day's last minute close against the daily close. Exact on the measured
#: sample; the slack is for the Shanghai close before 2018-08-20, which was the
#: last minute's VWAP rather than a trade. Adjusted prices sit further off.
CLOSE_TOLERANCE = 0.01
#: Trading days read and checked at a time: a full market of 1m bars is about
#: 1.2M rows a day, so a batch stays near 6M rows however large the file is.
DAYS_PER_BATCH = 5
SAMPLES_PER_REASON = 5

_PRICES = ("open", "high", "low", "close")
_COLUMNS = ("symbol", "trade_date", "bar_time", "frequency", *_PRICES, "volume", "amount")
_SYMBOL = r"^\d{6}\.(SH|SZ|BJ)$"

#: Why a symbol-day was rejected, in the order they are tested. A symbol-day
#: is reported under its first reason only.
REASONS = (
    "bad_symbol",
    "null_values",
    "wrong_frequency",
    "trade_date_mismatch",
    "off_session",
    "duplicate_bars",
    "too_many_bars",
    "bad_prices",
    "not_before_horizon",
    "no_daily_bar",
    "daily_amount",
    "daily_volume",
    "daily_close",
)


class ImportFileError(ValueError):
    """A file that cannot be read as the contract at all."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _scan(path: Path) -> pl.LazyFrame:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        lf = pl.scan_parquet(path)
    elif suffix == ".csv":
        # Everything as text, then the same casts as parquet: an inferred
        # schema would read a symbol like 000001 as the number 1.
        lf = pl.scan_csv(path, infer_schema=False)
    else:
        raise ImportFileError(f"{path.name}: only .parquet and .csv files are accepted")
    try:
        schema = lf.collect_schema()
    except (pl.exceptions.PolarsError, OSError) as exc:
        raise ImportFileError(f"{path.name}: unreadable: {exc}") from exc
    missing = [column for column in _COLUMNS if column not in schema]
    if missing:
        raise ImportFileError(
            f"{path.name}: missing column(s) {', '.join(missing)}; "
            "see `cne contract show minute_bars`"
        )
    return lf.select([_cast(column, schema[column]) for column in _COLUMNS])


def _cast(column: str, dtype: pl.DataType) -> pl.Expr:
    """Cast one contract column; a value that does not parse becomes null."""
    col = pl.col(column)
    if column == "bar_time":
        if dtype == pl.Utf8:
            col = col.str.to_datetime(strict=False, time_unit="us")
        elif isinstance(dtype, pl.Datetime) and dtype.time_zone is not None:
            col = col.dt.convert_time_zone("Asia/Shanghai").dt.replace_time_zone(None)
        return col.cast(pl.Datetime("us"), strict=False).alias(column)
    if column == "trade_date":
        if dtype == pl.Utf8:
            col = col.str.to_date(strict=False)
        return col.cast(pl.Date, strict=False).alias(column)
    if column in ("symbol", "frequency"):
        return col.cast(pl.Utf8, strict=False).alias(column)
    # Volume stays float until checked: 1.5 shares must be rejected, not truncated.
    return col.cast(pl.Float64, strict=False).alias(column)


def _session_minute(frequency: str) -> pl.Expr:
    """True where ``bar_time`` is a closing-minute label of *frequency*."""
    step = int(frequency[:-1])
    clock = pl.col("bar_time").dt.hour().cast(pl.Int32) * 60 + pl.col("bar_time").dt.minute()
    legal = pl.lit(False)
    for lo, hi in SESSIONS:
        first, last = lo.hour * 60 + lo.minute, hi.hour * 60 + hi.minute
        opens = first - 1
        legal = legal | (clock.is_between(first, last) & ((clock - opens) % step == 0))
    return (
        legal & (pl.col("bar_time").dt.second() == 0) & (pl.col("bar_time").dt.microsecond() == 0)
    )


def _bar_reasons(frame: pl.DataFrame, frequency: str, floor: date) -> pl.DataFrame:
    """The first failing check per symbol-day, from the bars alone."""
    prices = [pl.col(c) for c in _PRICES]
    traded = pl.col("volume") > 0
    flagged = frame.with_columns(
        bad_symbol=~pl.col("symbol").str.contains(_SYMBOL),
        null_values=pl.any_horizontal([pl.col(c).is_null() for c in _COLUMNS]),
        wrong_frequency=pl.col("frequency") != frequency,
        trade_date_mismatch=pl.col("bar_time").dt.date() != pl.col("trade_date"),
        off_session=~_session_minute(frequency),
        bad_prices=pl.any_horizontal([p <= 0 for p in prices])
        | (pl.col("volume") < 0)
        | (pl.col("amount") < 0)
        | (pl.col("volume") % 1 != 0)
        | (traded & (pl.col("low") > pl.min_horizontal("open", "close")))
        | (traded & (pl.col("high") < pl.max_horizontal("open", "close"))),
    )
    flags = ["bad_symbol", "null_values", "wrong_frequency", "trade_date_mismatch", "off_session"]
    per_day = flagged.group_by("symbol", "trade_date").agg(
        *[pl.col(flag).fill_null(True).any() for flag in [*flags, "bad_prices"]],
        duplicate_bars=pl.col("bar_time").n_unique() < pl.len(),
        too_many_bars=pl.len() > bars_per_session(frequency),
    )
    per_day = per_day.with_columns(not_before_horizon=pl.col("trade_date") >= floor)
    order = [
        *flags,
        "duplicate_bars",
        "too_many_bars",
        "bad_prices",
        "not_before_horizon",
    ]
    reason = pl.lit(None, dtype=pl.Utf8)
    for name in reversed(order):
        reason = pl.when(pl.col(name)).then(pl.lit(name)).otherwise(reason)
    return per_day.select("symbol", "trade_date", reason.alias("reason"))


def _daily_reasons(minute: pl.DataFrame, daily: pl.DataFrame | None) -> pl.DataFrame:
    """The first disagreement with ``daily_bars`` per symbol-day."""
    totals = minute.group_by("symbol", "trade_date").agg(
        minute_volume=pl.col("volume").sum(),
        minute_amount=pl.col("amount").sum(),
        traded_bars=(pl.col("volume") > 0).sum(),
        last_close=pl.col("close").sort_by("bar_time").last(),
    )
    if daily is None or daily.is_empty():
        return totals.select("symbol", "trade_date", reason=pl.lit("no_daily_bar"))
    joined = totals.join(daily, on=["symbol", "trade_date"], how="left")
    amount_ratio = pl.col("minute_amount") / pl.col("daily_amount")
    volume_ratio = pl.col("minute_volume") / pl.col("daily_volume")
    amount_off = (
        pl.when(pl.col("daily_amount").is_null())
        .then(False)
        .when(pl.col("daily_amount") > 0)
        .then(~amount_ratio.is_between(RECONCILE_LOW, RECONCILE_HIGH))
        .otherwise(pl.col("minute_amount") > 0)
    )
    # Volume only against 股 rows (data_version v2), with the lot rounding the
    # audit allows: a thin name's minute bars each round their own odd lots.
    volume_off = (
        pl.when(
            pl.col("daily_version").ne(DAILY_BARS_SHARES_VERSION).fill_null(True)
            | pl.col("daily_volume").is_null()
        )
        .then(False)
        .when(pl.col("daily_volume") > 0)
        .then(
            ~volume_ratio.is_between(RECONCILE_LOW, RECONCILE_HIGH)
            & (
                (pl.col("minute_volume") - pl.col("daily_volume")).abs()
                > LOT_SHARES * (pl.col("traded_bars") + 1)
            )
        )
        .otherwise(pl.col("minute_volume") > 0)
    )
    close_off = (pl.col("last_close") / pl.col("daily_close") - 1).abs() > CLOSE_TOLERANCE
    reason = (
        pl.when(pl.col("daily_close").is_null())
        .then(pl.lit("no_daily_bar"))
        .when(amount_off)
        .then(pl.lit("daily_amount"))
        .when(volume_off)
        .then(pl.lit("daily_volume"))
        .when(close_off)
        .then(pl.lit("daily_close"))
        .otherwise(pl.lit(None, dtype=pl.Utf8))
    )
    return joined.select("symbol", "trade_date", reason.alias("reason"))


def _daily_bars(config, start: date, end: date) -> pl.DataFrame | None:
    if not has_dataset(config, "daily_bars"):
        return None
    try:
        lf = scan_dataset(
            config,
            "daily_bars",
            partition_col="trade_date",
            start=start,
            end=end,
            canonical="daily_bars",
        )
    except FileNotFoundError:
        return None
    return lf.select(
        "symbol",
        "trade_date",
        pl.col("volume").cast(pl.Float64).alias("daily_volume"),
        pl.col("amount").alias("daily_amount"),
        pl.col("close").alias("daily_close"),
        pl.col("data_version").alias("daily_version"),
    ).collect()


def _held(config, dataset: str, start: date, end: date) -> pl.DataFrame:
    """Symbol-days the lake already holds in *dataset*, from any source."""
    empty = pl.DataFrame(schema={"symbol": pl.Utf8, "trade_date": pl.Date})
    if not has_dataset(config, dataset):
        return empty
    try:
        lf = scan_dataset(config, dataset, partition_col="trade_date", start=start, end=end)
    except FileNotFoundError:
        return empty
    return lf.select("symbol", "trade_date").unique().collect()


@dataclass
class _Tally:
    rows_read: int = 0
    rows_written: int = 0
    unkeyed_rows: int = 0
    symbol_days: int = 0
    accepted: int = 0
    protected: int = 0
    rejected: dict[str, int] = field(default_factory=dict)
    samples: dict[str, list[dict]] = field(default_factory=dict)
    first: date | None = None
    last: date | None = None

    def reject(self, frame: pl.DataFrame) -> None:
        for (reason,), group in frame.group_by("reason"):
            self.rejected[reason] = self.rejected.get(reason, 0) + group.height
            kept = self.samples.setdefault(reason, [])
            for row in (
                group.sort("symbol", "trade_date").head(SAMPLES_PER_REASON).iter_rows(named=True)
            ):
                if len(kept) < SAMPLES_PER_REASON:
                    kept.append({"symbol": row["symbol"], "trade_date": row["trade_date"]})

    def span(self, days: list[date]) -> None:
        if days:
            self.first = min(days) if self.first is None else min(self.first, min(days))
            self.last = max(days) if self.last is None else max(self.last, max(days))


def import_minute_bars(
    config,
    run_id: str | None,
    files: list[Path],
    *,
    frequency: str = "1m",
    today: date | None = None,
) -> dict:
    """Check *files* and, given a *run_id*, stage what passes; returns the receipt.

    Without *run_id* nothing is written: the same checks run and the receipt is
    returned as a preview.
    """
    if frequency not in FREQUENCY_DATASETS:
        raise ValueError(f"frequency must be one of {', '.join(FREQUENCY_DATASETS)}")
    dataset = FREQUENCY_DATASETS[frequency]
    today = today or shanghai_today()
    floor = get_dataset(dataset).earliest_available(today)
    assert floor is not None  # both intraday datasets declare a horizon
    paths = [Path(path).resolve(strict=True) for path in files]
    if len(set(paths)) != len(paths):
        raise ImportFileError("the same file is named twice")
    sources = [
        {"path": str(path), "sha256": _sha256(path), "bytes": path.stat().st_size} for path in paths
    ]
    scan = pl.concat([_scan(path) for path in paths], how="vertical")

    tally = _Tally()
    keyed = pl.col("symbol").is_not_null() & pl.col("trade_date").is_not_null()
    counts = scan.select(pl.len(), (~keyed).sum().alias("unkeyed")).collect()
    tally.rows_read = int(counts["len"][0])
    tally.unkeyed_rows = int(counts["unkeyed"][0])
    days = sorted(
        scan.filter(keyed).select(pl.col("trade_date").unique()).collect()["trade_date"].to_list()
    )
    for index in range(0, len(days), DAYS_PER_BATCH):
        batch_days = days[index : index + DAYS_PER_BATCH]
        start, end = batch_days[0], batch_days[-1]
        frame = scan.filter(keyed & pl.col("trade_date").is_in(batch_days)).collect()
        reasons = _bar_reasons(frame, frequency, floor)
        tally.symbol_days += reasons.height
        held = _held(config, dataset, start, end)
        protected = reasons.join(held, on=["symbol", "trade_date"], how="semi")
        tally.protected += protected.height
        reasons = reasons.join(held, on=["symbol", "trade_date"], how="anti")
        tally.reject(reasons.filter(pl.col("reason").is_not_null()))
        passing = reasons.filter(pl.col("reason").is_null()).select("symbol", "trade_date")
        if passing.is_empty():
            continue
        # Only bars that passed are reconciled: the volume cast is safe now.
        bars = frame.join(passing, on=["symbol", "trade_date"], how="semi").with_columns(
            pl.col("volume").cast(pl.Int64)
        )
        daily = _daily_reasons(bars, _daily_bars(config, start, end))
        tally.reject(daily.filter(pl.col("reason").is_not_null()))
        accepted = daily.filter(pl.col("reason").is_null()).select("symbol", "trade_date")
        if accepted.is_empty():
            continue
        tally.accepted += accepted.height
        tally.span(accepted["trade_date"].unique().to_list())
        rows = bars.join(accepted, on=["symbol", "trade_date"], how="semi").sort(
            "trade_date", "symbol", "bar_time"
        )
        if run_id is not None:
            staged = normalize_with_source(rows, SOURCE, dataset=dataset)
            out = write_simple(config, run_id, dataset, staged, batch_id=f"import-{index:05d}")
            tally.rows_written += int(out.get("rows_written", rows.height))
        else:
            tally.rows_written += rows.height

    rejected = sum(tally.rejected.values())
    receipt = {
        "version": 1,
        "run_id": run_id,
        "applied": run_id is not None,
        "dataset": dataset,
        "frequency": frequency,
        "source": SOURCE,
        "files": sources,
        "horizon_floor": floor.isoformat(),
        "imported_at": datetime.now(timezone.utc).isoformat(),
        "rows_read": tally.rows_read,
        "rows_written": tally.rows_written,
        "unkeyed_rows": tally.unkeyed_rows,
        "symbol_days": tally.symbol_days,
        "accepted_symbol_days": tally.accepted,
        "protected_symbol_days": tally.protected,
        "rejected_symbol_days": rejected,
        "rejected_by_reason": {r: tally.rejected[r] for r in REASONS if r in tally.rejected},
        "rejected_samples": {
            r: [{**s, "trade_date": s["trade_date"].isoformat()} for s in tally.samples[r]]
            for r in REASONS
            if r in tally.samples
        },
        "accepted_range": [
            tally.first.isoformat() if tally.first else None,
            tally.last.isoformat() if tally.last else None,
        ],
    }
    clean = not rejected and not tally.unkeyed_rows and tally.rows_read > 0
    receipt["status"] = "success" if clean else "warning"
    if run_id is not None:
        write_json_atomic(config.meta_root / IMPORT_RECEIPTS / dataset / f"{run_id}.json", receipt)
    return receipt
