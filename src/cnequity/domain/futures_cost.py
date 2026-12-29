"""Resolve independent futures observations and estimate a single new limit order."""

from __future__ import annotations

import math
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

import polars as pl

from cnequity.domain.derivatives import parse_future_code
from cnequity.domain.futures_products import product_spec
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.domain.schemas import FETCHED_AT_DTYPE, FUTURES_TRADING_PARAMS_SCHEMA

# Use a single observation window across both sides of the night session.
SNAPSHOT_CUTOFF = time(18)
Row = dict[str, Any]
ORDER_FIELDS = ("min_open_lots", "min_close_lots", "max_open_lots", "max_close_lots")
MARGINS = (
    "long_margin_rate",
    "short_margin_rate",
    "hedge_long_margin_rate",
    "hedge_short_margin_rate",
)
FEES = tuple(k for k in FUTURES_TRADING_PARAMS_SCHEMA if "_fee_" in k and not k.startswith("hedge"))
PARAMS = {
    "symbol": pl.String,
    "product": pl.String,
    "exchange": pl.String,
    "trade_date": pl.Date,
    "multiplier": pl.Float64,
    **{k: FUTURES_TRADING_PARAMS_SCHEMA[k] for k in (*ORDER_FIELDS, *MARGINS, *FEES)},
    **{f"{kind}_source": pl.String for kind in ("order", "fee", "margin")},
    **{f"{kind}_date": pl.Date for kind in ("order", "fee", "margin")},
    **{f"{kind}_updated_at": FETCHED_AT_DTYPE for kind in ("order", "fee", "margin")},
    "params_status": pl.String,
    "source": pl.String,
}
COST = {
    "price": pl.Float64,
    "price_basis": pl.String,
    "side": pl.String,
    "margin_rate": pl.Float64,
    "fee_rate": pl.Float64,
    "fee_per_lot": pl.Float64,
    "min_open_fee": pl.Float64,
    "min_margin": pl.Float64,
    "min_capital": pl.Float64,
    "within_budget": pl.Boolean,
    "cost_status": pl.String,
}


def resolve_params(
    observations: pl.DataFrame, day: date, *, previous: date, at: datetime
) -> pl.DataFrame:
    """Only terms applicable to trading. Never promote a same-day settlement to an opening rate."""
    groups: dict[str, dict[str, Row]] = {}
    for row in observations.iter_rows(named=True):
        if row["trade_date"] != day:
            continue
        if row.get("published_at") and row["published_at"] > at:
            continue
        phase = row["phase"]
        # The export combines pre-session quantities and post-close commissions.
        # It has no publication time, so use it only after the session date.
        if phase == "reference" and at.astimezone(SHANGHAI_TZ).date() <= day:
            continue
        # The CFFEX schedule includes the whole contract list and is published
        # only when terms change. Its date alone does not establish intraday availability.
        if phase == "settlement" and (row["exchange"] != "CFE" or row["source_date"] >= day):
            continue
        groups.setdefault(row["symbol"], {})[phase] = row
    result = []
    start = datetime.combine(previous, SNAPSHOT_CUTOFF, tzinfo=SHANGHAI_TZ)
    end = datetime.combine(day, SNAPSHOT_CUTOFF, tzinfo=SHANGHAI_TZ)

    def stale(row: Row) -> bool:
        stamp = row["published_at"]
        return row["phase"] in ("orders", "fees") and (stamp is None or not start <= stamp < end)

    for symbol, group in groups.items():
        first = next(iter(group.values()))
        contract = parse_future_code(first["exchange_code"], first["exchange"], day)
        if (contract.year, contract.month) < (day.year, day.month):
            continue
        spec = product_spec(
            contract.exchange, contract.product, "future", on=day, delivery=contract.delivery_month
        )
        out: Row = dict(
            symbol=symbol,
            product=contract.product,
            exchange=contract.exchange,
            trade_date=day,
            multiplier=spec.multiplier if spec else None,
        )
        issues = []
        sources = []
        for kind, fields, raw in (
            ("order", ORDER_FIELDS, group.get("orders")),
            ("fee", FEES, group.get("settlement") or group.get("fees")),
            (
                "margin",
                MARGINS,
                group.get("trading") or group.get("settlement") or group.get("fees"),
            ),
        ):
            if raw is None or stale(raw) or raw.get(fields[0]) is None:
                reference = group.get("reference")
                if reference is not None and any(reference.get(k) is not None for k in fields):
                    raw = reference
            if raw is None:
                issues.append("missing_" + kind)
                continue
            stamp = raw["published_at"]
            sources.append(raw["source"])
            out[kind + "_source"] = raw["source"]
            out[kind + "_date"] = raw["source_date"]
            out[kind + "_updated_at"] = stamp
            if stale(raw):
                issues.append("stale_" + kind)
                continue
            out.update({k: raw.get(k) for k in fields})
            if raw.get(fields[0]) is None:
                issues.append("missing_" + kind)
        out["params_status"] = ",".join(issues) or "ok"
        out["source"] = "+".join(dict.fromkeys(sources))
        result.append(out)
    return pl.DataFrame(result, schema=PARAMS).sort("symbol")


def validate_options(
    *,
    side: str,
    capital: float | None,
    margin_rate: float | None,
    fee_rate: float | None,
    fee_per_lot: float | None,
    price: float | None,
) -> None:
    if side not in ("long", "short"):
        raise ValueError("side must be long or short")
    for name, value in (
        ("capital", capital),
        ("margin_rate", margin_rate),
        ("fee_rate", fee_rate),
        ("fee_per_lot", fee_per_lot),
        ("price", price),
    ):
        if value is not None and (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value < 0
        ):
            raise ValueError(f"{name} must be finite and non-negative")
    if margin_rate is not None and not 0 < margin_rate <= 1:
        raise ValueError("margin_rate must be a fraction in (0, 1]")
    if price == 0:
        raise ValueError("price must be positive")


def estimate(
    params: pl.DataFrame,
    quotes: pl.DataFrame,
    *,
    side: str = "long",
    capital: float | None = None,
    margin_rate: float | None = None,
    fee_rate: float | None = None,
    fee_per_lot: float | None = None,
    price: float | None = None,
) -> pl.DataFrame:
    """Estimate at the given price or fresh last trade. An override replaces the entire fee."""
    validate_options(
        side=side,
        capital=capital,
        margin_rate=margin_rate,
        fee_rate=fee_rate,
        fee_per_lot=fee_per_lot,
        price=price,
    )
    prices = {q["symbol"]: q for q in quotes.iter_rows(named=True)}
    override = fee_rate is not None or fee_per_lot is not None
    result = []
    for row in params.iter_rows(named=True):
        quote = prices.get(row["symbol"], {})
        last = price if price is not None else quote.get("last")
        basis = "input" if price is not None else "last"
        stale = (
            price is None
            and quote
            and (quote.get("is_stale") or quote.get("session_date") != row["trade_date"])
        )
        margin = margin_rate if margin_rate is not None else row[side + "_margin_rate"]
        rate = (fee_rate or 0.0) if override else row["open_fee_rate"]
        fixed = (fee_per_lot or 0.0) if override else row["open_fee_per_lot"]
        row.update(
            price=last,
            price_basis=basis,
            side=side,
            margin_rate=margin,
            fee_rate=rate,
            fee_per_lot=fixed,
        )
        lots = row["min_open_lots"]
        multiplier = row["multiplier"]
        # A per-lot fee is known even if the contract has never traded.
        if lots and rate == 0 and fixed is not None:
            row["min_open_fee"] = float(lots * Decimal(str(fixed)))
        if not lots:
            status = "unknown_lots"
        elif not multiplier:
            status = "unknown_multiplier"
        elif stale:
            status = "stale_price"
        elif last is None or not math.isfinite(last) or last <= 0:
            status = "missing_price"
        else:
            amount = Decimal(str(last)) * Decimal(str(multiplier)) * lots
            fee = (
                None
                if rate is None or fixed is None
                else amount * Decimal(str(rate)) + lots * Decimal(str(fixed))
            )
            deposit = None if margin is None else amount * Decimal(str(margin))
            if fee is not None:
                row["min_open_fee"] = float(fee)
            if deposit is not None:
                row["min_margin"] = float(deposit)
            if fee is not None and deposit is not None:
                total = deposit + fee
                row["min_capital"] = float(total)
                if capital is not None:
                    row["within_budget"] = total <= Decimal(str(capital))
                status = "ok"
            else:
                status = "unknown_fee" if fee is None else "unknown_margin"
        row["cost_status"] = status
        result.append(row)
    return pl.DataFrame(result, schema={**PARAMS, **COST}).sort(
        "min_capital", "symbol", nulls_last=True
    )
