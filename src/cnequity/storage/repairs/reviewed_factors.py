"""Bind a full fund rebuild to reviewed old rows, event evidence and new levels."""

from __future__ import annotations

import json
from datetime import date

import polars as pl

from cnequity.derive.fund_factors import SOURCE


def check_rebuild(config, context, batch, before, changed, events):
    """Allow later daily appends only if they leave the approved repair identical."""
    from cnequity.derive.adj_factors import _action_terms

    rows = batch["rows"]
    [symbol] = {r["symbol"] for r in rows}
    terms = _action_terms(config, [symbol], date.min, date.max, read_context=context)
    path = config.meta_root / "adj_factors_cache" / f"{symbol.replace('.', '_')}_hfq.parquet"
    vendor = pl.read_parquet(path, columns=["trade_date", "factor"])
    if (
        json.loads(terms.sort("ex_date").write_json()) != batch["terms"]
        or json.loads(vendor.sort("trade_date").write_json()) != batch["vendor"]
        or not events
        or any("reason" in e for e in events)
        or events != batch["events"]
    ):
        raise ValueError("Fund conversion evidence changed")
    dates = [date.fromisoformat(r["trade_date"]) for r in rows]
    stored = before.filter(pl.col("trade_date").is_in(dates)).sort("trade_date")
    if (
        stored.height != len(rows)
        or set(stored["source"]) != {SOURCE}
        or set(stored["adjust_type"]) != {"hfq"}
    ):
        raise ValueError("Missing or conflicting historical fund factors")
    ordered = sorted(rows, key=lambda r: r["trade_date"])
    expected = [
        dict(
            symbol=symbol,
            trade_date=r["trade_date"],
            adjust_type="hfq",
            factor=r["factor"],
            source=SOURCE,
        )
        for r in ordered
    ]
    if changed.is_empty():
        # A committed revision can outlive a crash before the approval receipt.
        if json.loads(stored.select(*expected[0]).write_json()) != expected:
            raise ValueError("Reviewed factor levels were not recovered")
        return
    if (
        json.loads(stored.write_json()) != [r["prior"] for r in ordered]
        or json.loads(changed.sort("trade_date").write_json()) != expected
    ):
        raise ValueError("Fund repair differs from reviewed rows")


def reviewed_factors(config, batch, digest, apply):
    from cnequity.storage.repairs.adj_factors import repair_adj_factors

    [symbol] = {r["symbol"] for r in batch["rows"]}
    report = repair_adj_factors(config, symbols=[symbol], apply=apply, fund_review=(batch, digest))
    if report.get("approval_sha256") != digest:
        raise ValueError("Reviewed fund rebuild unavailable")
    return {k: report[k] for k in ("applied", "rows", "plan_id", "revision") if k in report}
