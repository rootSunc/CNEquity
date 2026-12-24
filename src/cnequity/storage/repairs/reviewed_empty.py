"""Review one migrated daily-bar answer without creating a second price series."""

from __future__ import annotations

import json
import math
from contextlib import nullcontext
from datetime import datetime
from uuid import uuid4

import polars as pl

from cnequity.domain.security_identifiers import restated_listings
from cnequity.meta_layout import lake_dir
from cnequity.quality.legacy_answers import (
    answered,
    check_session,
    proof_digest,
    verified_print,
)
from cnequity.quality.planned_coverage import record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.instrument_catalog import load_curated_instruments
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext, revision_store
from cnequity.storage.repairs.publish import publish_staged
from equitylake_core.lock import lake_mutation_lock


def _restated_volume(config, batch, quote, digest, apply):
    """Only restore the remainder of an existing successor's whole-lot count."""
    (row,) = batch["rows"]
    old, day = batch["symbol"], quote["trade_date"]
    symbol = row["current_bar"]["symbol"]
    context = ReadContext.capture(
        config,
        [
            "daily_bars",
            "trading_status",
            "adj_factors",
            "instruments",
            "announcement_index",
            "trading_calendar",
        ],
        {},
    )
    master = load_curated_instruments(config, read_context=context)
    if master is None or restated_listings(master).get(old) != symbol:
        raise ValueError("Unverified successor listing")

    def read(name):
        return scan_dataset(
            config,
            name,
            context=context,
            symbols=[symbol],
            partition_col="trade_date",
            start=day,
            end=day,
        ).collect()

    current = read("daily_bars")
    prior = row["current_bar"]
    status = read("trading_status")
    factors = read("adj_factors")
    shares = quote["volume"]
    captured = quote["fetched_at"]
    if (
        current.height != 1
        or prior["trade_date"] != str(day)
        or prior["source"] != "tushare"
        or not 0 < prior["volume"] == shares // 100 * 100 < shares
        or captured <= datetime.fromisoformat(prior["fetched_at"])
        or any(prior[k] != quote[k] for k in ("open", "high", "low", "close"))
        or not math.isclose(prior["amount"], quote["amount"], rel_tol=0, abs_tol=1e-6)
        or json.loads(status.write_json()) != [row["current_status"]]
        or status["is_trading"].item() is not True
        or status["status"].item() != "normal"
        or status["risk_warning"].item() not in (None, quote["risk_warning"])
        or json.loads(factors.write_json()) != [row["current_factor"]]
        or factors["adjust_type"].item() != "hfq"
        or not 0 < factors["factor"].item() < math.inf
    ):
        raise ValueError("Conflicting successor price, volume, status or factor")
    # Keep the original price/turnover attribution. The revision records the
    # volume source separately and the review retains both raw responses.
    replacement = current.with_columns(
        pl.lit(shares, dtype=current.schema["volume"]).alias("volume"),
        pl.lit(captured, dtype=current.schema["fetched_at"]).alias("fetched_at"),
    )
    expected = {
        **prior,
        "volume": shares,
        "fetched_at": json.loads(replacement.write_json())[0]["fetched_at"],
    }
    if current.equals(replacement) and json.loads(current.write_json()) == [expected]:
        return {"applied": False, "rows": 0, "recovered": True}
    if json.loads(current.write_json()) != [prior]:
        raise ValueError("Original successor bar changed after review")
    if not apply:
        return {"applied": False, "rows": 1}
    result = publish_staged(
        config,
        revision_store(config),
        "daily_bars",
        replacement,
        run_id=f"reviewed-volume-{uuid4().hex}",
        input_revisions=dict(context.revisions),
        metadata={
            "reason": batch["kind"],
            "approval_sha256": digest,
            "prior_rows": [prior],
            "volume_source": "exchange",
            "volume_confirmation": "baostock",
            "amount_unchanged": True,
        },
    )
    if result is None:
        raise RuntimeError("Share correction produced no revision")
    return {"applied": True, "rows": 1, **result}


def reviewed_empty(config, batch, digest, apply):
    from cnequity.storage.repairs.reviewed import held_bar_keys

    # The receipt is re-encoded for independent read-side verification.
    if proof_digest(batch) != digest:
        raise ValueError("Expected a canonical stock approval")
    quote = verified_print(batch)
    day = quote["trade_date"]
    zero = batch["kind"] == "legacy_zero"
    run = f"repair:{batch['kind']}:{digest}"
    lock = lake_mutation_lock(lake_dir(config.meta_root), blocking=True) if zero else nullcontext()
    with lock, planned_on(config) as scope:
        held = held_bar_keys(config)
        if scope is None or (batch["symbol"], str(day)) in held:
            raise ValueError("Expected an unheld historical stock session")
        check_session(config, batch, day)
        recorded = answered(config, batch, run)
        if not zero:
            if recorded or (batch["rows"][0]["current_bar"]["symbol"], str(day)) in held:
                raise ValueError("Unexpected successor coverage or hold")
            return _restated_volume(config, batch, quote, digest, apply)
        proof = proof_digest(batch)
        if recorded:
            return {"applied": False, "rows": 0, "evidence_sha256": proof}
        if apply:
            record_cell_answers(
                config,
                "daily_bars",
                [(str(day), batch["symbol"])],
                run=run,
                note="Reviewed zero turnover",
            )
        return {"applied": apply, "rows": 1, "evidence_sha256": proof}
