"""The log of corrections made by rule (``cell_decisions``), and what it says of a session.

``storage.repairs.cell_decisions`` writes it, in the commit that changes the rows.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any

import polars as pl

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.storage.read_context import ReadContext

DATASET = "cell_decisions"
_STATUS = "trading_status"
_CELL = ["dataset", "symbol", "trade_date"]

Row = dict[str, Any]
Key = tuple[str, date]


def encode_row(row: Row | None) -> str | None:
    if row is None:
        return None

    def plain(value: Any) -> Any:
        if isinstance(value, datetime):  # one spelling per instant
            value = value.astimezone(timezone.utc)
        return value.isoformat() if isinstance(value, date) else value

    return json.dumps(
        {name: plain(value) for name, value in row.items()},
        ensure_ascii=False,
        separators=(",", ":"),
    )


def decode_row(dataset: str, text: str | None) -> Row | None:
    if text is None:
        return None
    row = json.loads(text)
    for name, dtype in DATASET_SCHEMAS[dataset].items():
        if row.get(name) is None:
            continue
        if dtype == pl.Date:
            row[name] = date.fromisoformat(row[name])
        elif isinstance(dtype, pl.Datetime):
            row[name] = datetime.fromisoformat(row[name])
    return row


def scan_rows(config: Config, dataset: str, context: ReadContext | None, **filters) -> pl.DataFrame:
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if has_dataset(config, dataset, context=context):
        try:
            return scan_dataset(config, dataset, context=context, **filters).collect()
        except FileNotFoundError:  # no rows in the window
            pass
    return pl.DataFrame(schema=DATASET_SCHEMAS[dataset])


def decision_log(
    config: Config, context: ReadContext | None, **window: date | None
) -> pl.DataFrame:
    return scan_rows(config, DATASET, context, partition_col="trade_date", **window)


def last_of_each(log: pl.DataFrame) -> pl.DataFrame:
    return log.sort("decided_at").unique(subset=_CELL, keep="last", maintain_order=True)


def in_force_of_each(log: pl.DataFrame) -> pl.DataFrame:
    """The decision each session stands on. A later dispute changed nothing, so it is passed over."""
    return last_of_each(log.filter(pl.col("verdict") != "disputed"))


def latest_decisions(
    config: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    read_context: ReadContext | None = None,
) -> pl.DataFrame:
    """The last thing said about each session, a dispute included."""
    return last_of_each(decision_log(config, read_context, start=start, end=end))


def decided_rows(
    config: Config, dataset: str, *, start: date | None = None, end: date | None = None
) -> pl.DataFrame:
    """The rows of *dataset* a decision in force stands behind, as it left them."""
    found = in_force_of_each(decision_log(config, None, start=start, end=end)).filter(
        (pl.col("dataset") == dataset)
        & pl.col("verdict").is_in(["settled", "agrees"])
        & pl.col("after").is_not_null()
    )
    return pl.DataFrame(
        [decode_row(dataset, text) for text in found["after"]], schema=DATASET_SCHEMAS[dataset]
    )


def decided_no_print_keys(
    config: Config, *, start: date | None = None, end: date | None = None
) -> set[Key]:
    """Sessions found open without a trade: no bar is owed for them."""
    found = in_force_of_each(decision_log(config, None, start=start, end=end)).filter(
        (pl.col("dataset") == _STATUS)
        & (pl.col("state") == "no_print")
        & pl.col("verdict").is_in(["settled", "agrees"])
    )
    return set(found.select("symbol", "trade_date").iter_rows())
