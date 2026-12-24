"""Fill the amount and previous close Beijing bars were published without.

The Beijing board's day comes from one exchange snapshot. When that is refused,
a fallback's bar can lack the turnover, the previous close, or both. The rest of
the row is right, so nothing counts it as owed and no later run asks again.

Two sources state the missing fields for a past session:

* the exchange board kept for it in the raw archive: both fields, offline;
* TDX's daily K-line: the amount only.

A field is filled only where it is null and the source's open, high, low and
close equal the stored ones. The previous close is never computed: where no
board was kept it stays null, and a reader uses the prior close and the factor.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, timedelta
from uuid import uuid4

import polars as pl

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_lazy_by_primary_key
from cnequity.domain.schemas import data_version_for, with_provenance
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import publish_staged, scan_published
from cnequity.storage.revisions import RevisionStore

logger = logging.getLogger(__name__)

DATASET = "daily_bars"
KEYS = ["symbol", "trade_date"]
_PRICES = ("open", "high", "low", "close")
#: Whose rows may be completed. A row the rules decided keeps what they wrote.
_FETCHED = ("bse", "sina", "ths", "tdx_protocol")
#: TDX counts volume in lots of this many shares.
_LOT = 100


def _incomplete(config: Config, start: date, end: date) -> pl.DataFrame:
    """The traded Beijing bars of [*start*, *end*] without an amount or a previous close."""
    rows = scan_published(config, DATASET, partition_col="trade_date", start=start, end=end)
    if rows is None:
        return pl.DataFrame()
    try:
        return (
            dedupe_lazy_by_primary_key(rows.filter(pl.col("symbol").str.ends_with(".BJ")), DATASET)
            .filter(
                (pl.col("volume") > 0)
                & pl.col("source").is_in(_FETCHED)
                & (pl.col("amount").is_null() | pl.col("pre_close").is_null())
            )
            .collect()
        )
    except FileNotFoundError:
        return pl.DataFrame()


def _kept_boards(config: Config, days: Iterable[date]) -> pl.DataFrame:
    """The bars of the exchange boards kept for *days*."""
    from cnequity.datasets.daily_bars.bse import fetch_daily_quotes
    from cnequity.sources.bse import BseMarketDataError

    frames = []
    for day in sorted(set(days)):
        try:
            frames.append(fetch_daily_quotes(day, config=config, replay=True))
        except BseMarketDataError:
            continue  # none kept, or not a whole board
    return pl.concat(frames) if frames else pl.DataFrame()


def _tdx_history(config: Config, rows: pl.DataFrame) -> pl.DataFrame:
    """TDX's bars for the keys of *rows*; what it does not answer is left out."""
    from cnequity.datasets.daily_bars.tdx import fetch_daily_bars

    if rows.is_empty() or not config.tdx_enabled or not config.sources.get("tdx_protocol", True):
        return pl.DataFrame()
    symbols = sorted(set(rows["symbol"]))
    start, end = min(rows["trade_date"]), max(rows["trade_date"])
    frames = []
    for index in range(0, len(symbols), config.batch_size):
        batch = symbols[index : index + config.batch_size]
        try:
            found = fetch_daily_bars(
                batch, start, end, rate_limit=config.tdx_rate_limit_spec(), config=config
            )
        except Exception as exc:  # noqa: BLE001 — these keep their null until the next run
            logger.warning("TDX gave no amounts for Beijing bars: %s", exc)
            break  # no symbol of a whole batch answered: the source is down
        if not found.is_empty():
            frames.append(found.select(*KEYS, *_PRICES, "volume", "amount"))
    return pl.concat(frames) if frames else pl.DataFrame()


def _filled(rows: pl.DataFrame, reading: pl.DataFrame, source: str, *, within: int) -> pl.DataFrame:
    """*rows* with the null fields *reading* states for the same bar.

    The same bar: equal prices, and volumes less than *within* shares apart. A
    row that gains its amount takes *source* as its own, as the daily fetch does.
    """
    if rows.is_empty() or reading.is_empty():
        return rows
    if "pre_close" not in reading.columns:
        reading = reading.with_columns(pl.lit(None, dtype=pl.Float64).alias("pre_close"))
    stated = reading.unique(KEYS, keep="last").select(
        *KEYS,
        *(pl.col(name).alias(f"_{name}") for name in (*_PRICES, "volume", "amount", "pre_close")),
    )
    same = pl.all_horizontal(
        *((pl.col(name) - pl.col(f"_{name}")).abs() < 1e-6 for name in _PRICES),
        (pl.col("volume") - pl.col("_volume")).abs() < within,
    ).fill_null(False)
    gains = same & pl.col("amount").is_null() & pl.col("_amount").is_not_null()
    return (
        rows.join(stated, on=KEYS, how="left")
        .with_columns(
            pl.when(gains).then(pl.lit(source)).otherwise(pl.col("source")).alias("source"),
            *(
                pl.when(same)
                .then(pl.coalesce(name, f"_{name}"))
                .otherwise(pl.col(name))
                .alias(name)
                for name in ("amount", "pre_close")
            ),
        )
        .select(rows.columns)
    )


def _completed(rows: pl.DataFrame, boards: pl.DataFrame, tdx: pl.DataFrame) -> pl.DataFrame:
    """The rows of *rows* that gained a field, the exchange's reading first."""
    filled = _filled(rows, boards, "bse", within=1)
    filled = _filled(filled, tdx, "tdx_protocol", within=_LOT)
    return filled.join(rows, on=[*KEYS, "amount", "pre_close"], how="anti", nulls_equal=True)


def repair_bar_fields(config: Config, today: date, *, apply: bool = False) -> dict:
    """Fill the empty amounts and previous closes of recent Beijing bars.

    Covers the ``SYNC_DAYS`` before *today*. A preview reads the same sources
    and publishes nothing.
    """
    from cnequity.quality.planned_coverage import SYNC_DAYS

    start = today - timedelta(days=SYNC_DAYS)
    rows = _incomplete(config, start, today)
    report: dict = {"applied": False, "targets": rows.height, "rows": 0, "revision": None}
    if rows.is_empty():
        return report
    boards = _kept_boards(config, rows["trade_date"])
    unanswered = _filled(rows, boards, "bse", within=1).filter(pl.col("amount").is_null())
    tdx = _tdx_history(config, unanswered)
    # Read again: the sources took time, and a daily run may have published meanwhile.
    with planned_on(config):
        done = _completed(_incomplete(config, start, today), boards, tdx)
        report["rows"] = done.height
        report["days"] = sorted({day.isoformat() for day in done["trade_date"]})
        if done.is_empty() or not apply:
            return report
        published = publish_staged(
            config,
            RevisionStore(config.meta_root, config.curated_root, config.derived_root),
            DATASET,
            with_provenance(
                done.drop("fetched_at"),
                source="tdx_protocol",
                data_version=data_version_for(DATASET),
            ),
            run_id=f"bar-fields-{uuid4().hex}",
            metadata={"reason": "beijing_bar_fields", "rows": done.height, "days": report["days"]},
        )
    if published is not None:
        report.update(applied=True, revision=published["revision"])
    return report
