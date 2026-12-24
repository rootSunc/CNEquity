"""Record previously validated zero-turnover evidence under the lake writer lock."""

from __future__ import annotations

import hashlib
import json
from datetime import date

import polars as pl

from cnequity.meta_layout import lake_dir
from cnequity.quality.reviewed_stock_zero import KINDS as KINDS
from cnequity.quality.reviewed_stock_zero import _check_current, _evidence_hash, _validate
from cnequity.quality.reviewed_stock_zero import _notice as _notice
from cnequity.quality.reviewed_stock_zero import reviewed_zero_keys as reviewed_zero_keys
from equitylake_core import coverage
from equitylake_core.lock import lake_mutation_lock


def _check_hold(config, batch):
    from cnequity.storage.repairs.reviewed import approval_directory

    [item] = batch["rows"]
    key = {k: item[k] for k in ("symbol", "trade_date")}
    raw = (approval_directory(config) / "daily-bars-hold.json").read_bytes()
    hold = json.loads(raw)
    if (
        hashlib.sha256(raw).hexdigest() != batch["hold_sha256"]
        or hold["data_root"] != batch["data_root"]
        or hold["rows"].count(key) != 1
    ):
        raise ValueError("Shanghai stock hold changed after review")


def reviewed_stock_zero(config, batch, digest, apply):
    from cnequity.quality.planned_coverage import ledger, owed_cells, record_cell_answers

    _validate(batch)
    rows = batch["rows"]
    keys = [(item["trade_date"], item["symbol"]) for item in rows]
    run = f"repair:{batch['kind']}:{digest}"
    with lake_mutation_lock(lake_dir(config.meta_root)):
        if batch["kind"] == "stock_zero_sse":
            _check_hold(config, batch)
        _check_current(config, rows)
        with ledger(config) as catalog:
            attempts = coverage.attempted(catalog, "daily_bars")
        previous = {
            (p, s): (r, o)
            for p, s, r, o in attempts.filter(pl.col("period").is_in(sorted({d for d, _ in keys})))
            .select("period", "entity", "run", "outcome")
            .iter_rows()
        }
        if all(previous.get(k) == (run, "empty") for k in keys):
            return {"applied": False, "rows": 0, "evidence_sha256": _evidence_hash(batch)}
        days = [date.fromisoformat(d) for d, _ in keys]
        gaps = set(owed_cells(config, "daily_bars", min(days), max(days)))
        if any((d, s) in previous or (s, date.fromisoformat(d)) not in gaps for d, s in keys):
            raise ValueError("Stock coverage changed after review")
        if apply:
            record_cell_answers(
                config, "daily_bars", keys, run=run, note="Reviewed historical zero turnover"
            )
        return {"applied": apply, "rows": len(keys), "evidence_sha256": _evidence_hash(batch)}
