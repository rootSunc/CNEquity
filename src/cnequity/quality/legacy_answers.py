"""Reconcile migrated empty daily-bar answers with explicit stock prints."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal

import polars as pl

from cnequity.datasets.daily_bars.baostock_history import reviewed_observation
from cnequity.datasets.daily_bars.exchange_history import PARAMS, SZ_URL_ROOT, URL_ROOT
from cnequity.domain.symbols import is_baostock_stock, to_baostock_symbol
from cnequity.domain.trading_status import DERIVED_BAR_GAP_SOURCE, independent_suspension_keys
from cnequity.quality.planned_coverage import ledger
from cnequity.query.calendar import list_trading_dates
from cnequity.query.parquet_scan import scan_dataset
from cnequity.sources.exchange import full_url
from cnequity.storage.instrument_catalog import load_curated_trading_status
from equitylake_core import coverage

KINDS = ("restated_volume", "legacy_zero")
FIELDS = ("open", "high", "low", "close", "volume", "amount")


def reviewed_capture(packet, url, day):
    raw = base64.b64decode(packet["payload"], validate=True)
    captured = datetime.fromisoformat(packet["captured_at"])
    if (
        packet["url"] != url
        or captured.tzinfo is None
        or captured.date() <= day
        or captured > datetime.now(UTC)
        or hashlib.sha256(raw).hexdigest() != packet["sha256"]
    ):
        raise ValueError("Invalid reviewed source capture")
    return raw


def reviewed_dayk(packet, symbol, day):
    root = URL_ROOT if symbol.endswith(".SH") else SZ_URL_ROOT
    raw = reviewed_capture(packet, full_url(root + symbol[:6], PARAMS), day)
    response = json.loads(raw, parse_float=Decimal)
    lines = response["kline"]
    if (
        not isinstance(lines, list)
        or response["code"] != symbol[:6]
        or response["begin"] != 0
        or response["end"] != len(lines)
        or response["total"] != len(lines)
        or any(
            not isinstance(row, list) or len(row) != 7 or type(row[0]) is not int for row in lines
        )
        or len({row[0] for row in lines}) != len(lines)
    ):
        raise ValueError("Wrong security or incomplete exchange history")
    return next((r[1:] for r in lines if r[0] == int(day.strftime("%Y%m%d"))), None)


def verified_print(batch):
    """Require one exact stock print. Absence can never establish zero turnover."""
    symbol, kind = batch["symbol"], batch["kind"]
    [row] = batch["rows"]
    day = date.fromisoformat(row["trade_date"])
    if kind not in KINDS or not is_baostock_stock(symbol) or row["symbol"] != symbol:
        raise ValueError("Expected one reviewed stock session")
    prior = row["prior_status"]
    packet = batch["bao"][str(day.year)]
    obs = reviewed_observation(packet, to_baostock_symbol(symbol), day)
    prices = [Decimal(obs[key]) for key in FIELDS]
    o, h, low, c, v, a = prices
    printed = reviewed_dayk(batch["dayk"], symbol, day)
    st = obs["isST"] == "1"
    if (
        not printed
        or any(type(n) not in (int, Decimal) for n in printed)
        or printed != prices
        or not all(n.is_finite() for n in prices)
        or obs["tradestatus"] != "1"
        or obs["isST"] not in ("0", "1")
        or prior["symbol"] != symbol
        or prior["trade_date"] != str(day)
        or prior["source"] != DERIVED_BAR_GAP_SOURCE
        or prior["status"] != "suspended"
        or prior["is_trading"] is not False
        or (prior["risk_warning"] is not None and prior["risk_warning"] is not st)
        or not 0 < low <= min(o, c) <= max(o, c) <= h
    ):
        raise ValueError(f"Unconfirmed print or prior state for {symbol} on {day}")
    if kind == "legacy_zero":
        if not (low == h and v == a == 0 and row["factor"] is None):
            raise ValueError("Expected explicit zero volume and turnover at a flat price")
    elif not (0 < v < 2**63 and v == int(v) and low * v <= a <= h * v):
        raise ValueError("Invalid traded volume or turnover")
    return dict(
        trade_date=day,
        open=float(o),
        high=float(h),
        low=float(low),
        close=float(c),
        volume=int(v),
        amount=float(a),
        risk_warning=st,
        fetched_at=datetime.fromisoformat(packet["captured_at"]),
    )


def check_session(config, batch, day):
    symbol = batch["symbol"]
    master = scan_dataset(config, "instruments", symbols=[symbol]).collect()
    stock = batch["master"]
    if (
        json.loads(master.write_json()) != [stock]
        or stock["asset_type"] != "stock"
        or stock["symbol"] != symbol
        or stock["list_date"] > str(day)
        or (stock["delist_date"] and stock["delist_date"] <= str(day))
        or day not in list_trading_dates(config, day, day)
    ):
        raise ValueError("Stock identity or calendar changed after review")

    # An issuer notice can establish a halt even with only an inferred raw state.
    status = load_curated_trading_status(config, start=day, end=day, symbols=[symbol])
    if status is not None and not independent_suspension_keys(status).is_empty():
        raise ValueError("A trading halt conflicts with the reviewed dates")

    def read(name):
        return scan_dataset(
            config,
            name,
            symbols=[symbol],
            partition_col="trade_date",
            start=day,
            end=day,
        ).collect()

    if (
        not read("daily_bars").is_empty()
        or not read("adj_factors").is_empty()
        or json.loads(read("trading_status").write_json())
        != [r["prior_status"] for r in batch["rows"]]
    ):
        raise ValueError("Stock rows changed after review")


def answered(config, batch, run):
    """A committed answer can outlive a crash before its external receipt."""
    with ledger(config) as catalog:
        attempts = coverage.attempted(catalog, "daily_bars")
    [row] = batch["rows"]
    latest = attempts.filter(
        pl.col("entity") == batch["symbol"], pl.col("period") == row["trade_date"]
    )
    if latest.select("run", "outcome").rows() == [(run, "empty")]:
        return True
    if latest.select("run", "outcome", "at", "note").rows() != [
        ("seed:meta-state:answered", "empty", datetime.fromisoformat(row["prior_at"]), None)
    ]:
        raise ValueError("Legacy coverage answer changed after review")
    return False


def proof_digest(batch):
    raw = json.dumps(batch, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def legacy_zero_keys(config, start, end):
    """Only a live receipt matching the exact approved packet certifies zero turnover."""
    keys = set()
    for path in (config.meta_root / "repairs" / "reviewed").glob("legacy_zero-*.json"):
        try:
            receipt = json.loads(path.read_bytes())
            batch = receipt["batch"]
            [item] = batch["rows"]
            day = date.fromisoformat(item["trade_date"])
            if not start <= day <= end:
                continue
            digest = receipt["approval_sha256"]
            if (
                path.name != f"legacy_zero-{digest}.json"
                or receipt["result"]["evidence_sha256"] != proof_digest(batch)
                or digest != proof_digest(batch)
                or batch["kind"] != "legacy_zero"
                or batch["schema_version"] != 1
                or batch["data_root"] != str(config.data_root.resolve())
                or not answered(config, batch, f"repair:legacy_zero:{digest}")
            ):
                continue
            verified_print(batch)
            check_session(config, batch, day)
            keys.add((item["symbol"], day))
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            ArithmeticError,
            pl.exceptions.PolarsError,
        ):
            continue
    return keys
