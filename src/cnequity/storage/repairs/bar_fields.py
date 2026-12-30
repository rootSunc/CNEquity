"""Fill the amount and previous close recent bars were published without.

A day's board or quotes state both; a fallback's K-line states no previous
close, and Sina's no amount either. The rest of the row is right, so nothing
counts it as owed and no later run asks again.

Three sources state the missing fields for a past session:

* the exchange's own board for it: the BSE's gives both fields, SSE's and
  SZSE's the previous close. The kept answer is read; only SZSE can still be
  asked for a session nobody kept;
* TDX's daily K-line: a Beijing bar's amount only.

SZSE's totals count trades outside the auction, so no amount is taken from it.
A field is filled only where it is null and the source's prices equal the
stored ones. One stored value is replaced: a Beijing volume below the kept
board's for the same prices. The exchange counts block trades, and a vendor
read the same evening may not have added them yet, so the board's volume and
amount stand. The previous close is never computed: where no board states it, it
stays null, and a reader uses the prior close and the factor.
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
from cnequity.domain.source_routes import source_enabled
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import publish_staged, scan_published
from cnequity.storage.revisions import RevisionStore

logger = logging.getLogger(__name__)

DATASET = "daily_bars"
KEYS = ["symbol", "trade_date"]
_PRICES = ("open", "high", "low", "close")
#: Whose rows may be completed. A row the rules decided keeps what they wrote.
_FETCHED = ("bse", "exchange", "sina", "ths", "tdx_protocol", "tdx_protocol_quote")
#: TDX counts volume in lots of this many shares.
_LOT = 100
_BEIJING = pl.col("symbol").str.ends_with(".BJ")


def _incomplete(config: Config, start: date, end: date) -> pl.DataFrame:
    """The traded bars of [*start*, *end*] a board may complete.

    Those without a previous close, or in Beijing an amount, and every Beijing
    bar a vendor stated: only the board can show its volume short.
    """
    rows = scan_published(config, DATASET, partition_col="trade_date", start=start, end=end)
    if rows is None:
        return pl.DataFrame()
    try:
        return (
            dedupe_lazy_by_primary_key(rows, DATASET)
            .filter(
                (pl.col("volume") > 0)
                & pl.col("source").is_in(_FETCHED)
                & (
                    pl.col("pre_close").is_null()
                    | (_BEIJING & (pl.col("amount").is_null() | (pl.col("source") != "bse")))
                )
            )
            .collect()
        )
    except FileNotFoundError:
        return pl.DataFrame()


def _kept_boards(config: Config, days: Iterable[date]) -> pl.DataFrame:
    """The bars of the Beijing boards kept for *days*."""
    from cnequity.datasets.daily_bars.bse import fetch_daily_quotes
    from cnequity.sources.bse import BseMarketDataError

    frames = []
    for day in sorted(set(days)):
        try:
            frames.append(fetch_daily_quotes(day, config=config, replay=True))
        except BseMarketDataError:
            continue  # none kept, or not a whole board
    return pl.concat(frames) if frames else pl.DataFrame()


def _previous_closes(config: Config, rows: pl.DataFrame) -> pl.DataFrame:
    """What SSE and SZSE published for the sessions of *rows* that lack it."""
    from cnequity.datasets.daily_bars.exchange import fetch_previous_closes

    lacking = rows.filter(~_BEIJING & pl.col("pre_close").is_null())
    wanted: dict[date, set[str]] = {}
    for day, exchange in (
        lacking.select("trade_date", pl.col("symbol").str.slice(-2)).unique().iter_rows()
    ):
        wanted.setdefault(day, set()).add(exchange)
    return fetch_previous_closes(wanted, config=config) if wanted else pl.DataFrame()


def _tdx_history(config: Config, rows: pl.DataFrame) -> pl.DataFrame:
    """TDX's bars for the keys of *rows*; what it does not answer is left out."""
    from cnequity.datasets.daily_bars.tdx import fetch_daily_bars

    if rows.is_empty() or not source_enabled(config, "tdx_protocol"):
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


def _recounted(rows: pl.DataFrame, boards: pl.DataFrame) -> pl.DataFrame:
    """*rows* with the volume and amount of *boards* where the stored volume is short.

    Short by a lot or more, at equal prices: less than a lot is TDX's rounding.
    """
    if rows.is_empty() or boards.is_empty():
        return rows
    stated = boards.unique(KEYS, keep="last").select(
        *KEYS, *(pl.col(name).alias(f"_{name}") for name in (*_PRICES, "volume", "amount"))
    )
    short = pl.all_horizontal(
        _BEIJING,
        pl.col("_volume") - pl.col("volume") >= _LOT,
        pl.col("_amount") > 0,
        *((pl.col(name) - pl.col(f"_{name}")).abs() < 1e-6 for name in _PRICES),
    ).fill_null(False)
    return (
        rows.join(stated, on=KEYS, how="left")
        .with_columns(
            pl.when(short).then(pl.lit("bse")).otherwise(pl.col("source")).alias("source"),
            *(
                pl.when(short).then(pl.col(f"_{name}")).otherwise(pl.col(name)).alias(name)
                for name in ("volume", "amount")
            ),
        )
        .select(rows.columns)
    )


def _filled(
    rows: pl.DataFrame, reading: pl.DataFrame, source: str, *, within: int | None = None
) -> pl.DataFrame:
    """*rows* with the null fields *reading* states for the same bar.

    The same bar: equal closes, equal other prices where *reading* states them
    (SZSE's fund report has only the close), and with *within* volumes less
    than that many shares apart. A row that gains its amount takes *source* as
    its own, as the daily fetch does.
    """
    if rows.is_empty() or reading.is_empty():
        return rows
    reading = reading.with_columns(
        pl.lit(None, dtype=pl.Float64).alias(name)
        for name in ("volume", "amount", "pre_close")
        if name not in reading.columns
    )
    stated = reading.unique(KEYS, keep="last").select(
        *KEYS,
        *(pl.col(name).alias(f"_{name}") for name in (*_PRICES, "volume", "amount", "pre_close")),
    )
    same = pl.all_horizontal(
        pl.col("_close").is_not_null(),
        *(
            pl.col(f"_{name}").is_null() | ((pl.col(name) - pl.col(f"_{name}")).abs() < 1e-6)
            for name in _PRICES
        ),
        pl.lit(True) if within is None else (pl.col("volume") - pl.col("_volume")).abs() < within,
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


def _completed(
    rows: pl.DataFrame, boards: pl.DataFrame, closes: pl.DataFrame, tdx: pl.DataFrame
) -> pl.DataFrame:
    """The rows of *rows* that changed, the exchange's reading first."""
    filled = _filled(_recounted(rows, boards), boards, "bse", within=1)
    filled = _filled(filled, closes, "exchange")
    filled = _filled(filled, tdx, "tdx_protocol", within=_LOT)
    return filled.join(
        rows, on=[*KEYS, "volume", "amount", "pre_close"], how="anti", nulls_equal=True
    )


def repair_bar_fields(config: Config, today: date, *, apply: bool = False) -> dict:
    """Fill the empty previous closes of recent bars, and Beijing's empty amounts and short volumes.

    Covers the ``SYNC_DAYS`` before *today*. A preview reads the same sources
    and publishes nothing.
    """
    from cnequity.quality.planned_coverage import SYNC_DAYS

    start = today - timedelta(days=SYNC_DAYS)
    rows = _incomplete(config, start, today)
    report: dict = {"applied": False, "targets": rows.height, "rows": 0, "revision": None}
    if rows.is_empty():
        return report
    beijing = rows.filter(_BEIJING)
    boards = _kept_boards(config, beijing["trade_date"])
    closes = _previous_closes(config, rows)
    answered = _filled(_recounted(beijing, boards), boards, "bse", within=1)
    unanswered = answered.filter(pl.col("amount").is_null())
    tdx = _tdx_history(config, unanswered)
    # Read again: the sources took time, and a daily run may have published meanwhile.
    with planned_on(config):
        done = _completed(_incomplete(config, start, today), boards, closes, tdx)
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
            metadata={"reason": "bar_fields", "rows": done.height, "days": report["days"]},
        )
    if published is not None:
        report.update(applied=True, revision=published["revision"])
    return report
