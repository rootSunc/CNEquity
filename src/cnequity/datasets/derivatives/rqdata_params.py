"""Explicit offline import of a dated futures.get_trading_parameters export."""

from __future__ import annotations

import math
import re
from datetime import date
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.datasets.derivatives.params import SCHEMA, Row, _fee, _number, _row
from cnequity.domain.futures_products import PRODUCTS
from cnequity.domain.source_routes import source_enabled

SOURCE = "rqdata"
_FEES = {
    "open": "open_commission",
    "close": "close_commission",
    "close_today": "close_commission_today",
}
_FIELDS = ("long_margin_ratio", "short_margin_ratio", "min_order_quantity", *_FEES.values())
_VENUES: dict[str, set[str]] = {}
for _spec in PRODUCTS:
    if _spec.kind == "future":
        _VENUES.setdefault(_spec.product, set()).add(_spec.exchange)


def _contract(raw: Row, exchanges: set[str]) -> Row | None:
    code, day = raw["order_book_id"], raw["trading_date"]
    match = re.fullmatch(r"([A-Za-z]+)\d{4}", code or "")
    venues = _VENUES.get(match[1].upper()) if match else None
    if not venues or len(venues) != 1:
        raise ValueError(f"RQData: expected an unambiguous monthly contract, got {code!r}")
    exchange = next(iter(venues))
    if exchange not in exchanges:
        return None
    row = _row(code, exchange, day, "reference", source=SOURCE)
    if code[-4:] < day.strftime("%y%m"):
        raise ValueError(f"RQData: expired contract {code} on {day}")
    for side in ("long", "short"):
        if (rate := raw[side + "_margin_ratio"]) is not None:
            row[side + "_margin_rate"] = _number(rate, margin=True)
    # max_order_quantity is a daily opening limit, not a per-order limit.
    if (lots := raw["min_order_quantity"]) is not None:
        if not math.isfinite(lots) or lots <= 0 or int(lots) != lots:
            raise ValueError(f"RQData: invalid opening quantity for {code}")
        row["min_open_lots"] = int(lots)
    for side, field in _FEES.items():
        if (fee := raw[field]) is None:
            continue
        basis = raw["commission_type"]
        if basis == "by_money":
            _fee(row, side, fee, 0)
        elif basis == "by_volume":
            _fee(row, side, 0, fee)
        else:
            raise ValueError(f"RQData: unknown fee basis {basis!r}")
    return row


def read_export(config: Config, start: date, end: date, exchanges: set[str]) -> pl.DataFrame:
    """Read just this backfill slice. Preserve unknowns in a partial export."""
    if not source_enabled(config, SOURCE) or not config.futures_rqdata_params:
        raise ValueError(
            "RQData: enable the source and set [futures].rqdata_params to a local Parquet file"
        )
    path = Path(config.futures_rqdata_params).expanduser()
    if not path.is_absolute() and config.config_path:
        path = config.config_path.parent / path
    if not path.is_file():
        raise ValueError("RQData: [futures].rqdata_params file not found")
    scan = pl.scan_parquet(path, glob=False)
    schema = scan.collect_schema()
    if "order_book_id" not in schema and "order_book_ids" in schema:
        scan = scan.rename({"order_book_ids": "order_book_id"})
    elif "order_book_id" not in schema:
        raise ValueError("RQData: missing order_book_id")
    if schema.get("trading_date") not in (pl.Date, pl.Datetime):
        raise ValueError("RQData: trading_date must be a date or datetime")
    if not any(k in schema for k in _FIELDS):
        raise ValueError("RQData: no recognized trading parameters")
    data = (
        scan.with_columns(pl.col("trading_date").cast(pl.Date))
        .filter(pl.col("trading_date").is_between(start, end))
        .select(
            "order_book_id",
            "trading_date",
            pl.col("commission_type")
            if "commission_type" in schema
            else pl.lit(None).alias("commission_type"),
            *(
                (pl.col(k).cast(pl.Float64).fill_nan(None) if k in schema else pl.lit(None)).alias(
                    k
                )
                for k in _FIELDS
            ),
        )
        .filter(pl.any_horizontal(pl.col(k).is_not_null() for k in _FIELDS))
        .collect()
    )
    rows = [row for raw in data.iter_rows(named=True) if (row := _contract(raw, exchanges))]
    result = pl.DataFrame(rows, schema=SCHEMA)
    if result.select("symbol", "trade_date").is_duplicated().any():
        raise ValueError("RQData: duplicate contract date")
    return result
