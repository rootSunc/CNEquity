"""Recover a verified share remainder from an approved whole-lot bar."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from uuid import uuid4

import polars as pl

from cnequity.domain.bse_codes import represented_renames
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.instrument_catalog import load_curated_instruments
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext, revision_store
from cnequity.storage.repairs.publish import publish_staged
from cnequity.storage.repairs.reviewed_lots import LOT_KINDS, validate_lot_total

_BARS = "daily_bars"
_KEY = ["symbol", "trade_date"]


def _validated_volume(item, captured, kind):
    prior = item["prior_bar"]
    symbol, day = item["symbol"], item["trade_date"]
    sina, ths, tdx = item["sina"], item["ths"], item["tdx"]
    volume = sina["volume"]
    renamed = kind == "renamed_volume"
    if (
        not symbol.startswith("920")
        or not symbol.endswith(".BJ")
        or len(symbol) != 9
        or not symbol[:6].isdigit()
        or type(volume) is not int
        or volume <= 0
        # A missing block alone can explain the entire difference.
        or (kind != "lot_block" and volume % 100 == 0)
        or volume // 100 * 100 != prior["volume"]
        or prior["volume"] <= 0
        or prior["source"] not in ("sina", "tdx_protocol")
        or prior["data_version"] != "v2"
        or captured <= datetime.fromisoformat(prior["fetched_at"])
        or type(ths["volume"]) is not int
        or (kind != "lot_block" and ths["volume"] != volume)
        or type(tdx["volume"]) is not int
        or tdx["volume"] % 100 != 0
        or abs(tdx["volume"] - ths["volume"]) >= 100
        or not ths["amount"] > 0
        or not tdx["amount"] > 0
    ):
        raise ValueError("Unconfirmed share remainder")
    if prior["source"] == "tdx_protocol":
        if not renamed or prior["volume"] != tdx["volume"] or prior["amount"] != tdx["amount"]:
            raise ValueError("TDX observation differs from the original bar")
    elif prior["amount"] is not None:
        raise ValueError("Unexpected amount on a historical Sina bar")
    peers = [(symbol, row) for row in (prior, sina, ths, tdx)]
    if renamed:
        old = item["prev_symbol"]
        legacy = item["legacy_bar"]
        if (
            not old
            or legacy["source"] != "sina"
            or legacy["volume"] != volume
            or item["legacy_sina"]["volume"] != volume
        ):
            raise ValueError("Legacy shares disagree")
        peers.extend([(old, legacy), (old, item["legacy_sina"])])
    elif any(item.get(k) is not None for k in ("prev_symbol", "legacy_bar", "legacy_sina")):
        raise ValueError("A rename requires its own review")
    for code, row in peers:
        if (
            row["symbol"] != code
            or row["trade_date"] != day
            or not all(row[k] == prior[k] > 0 for k in ("open", "high", "low", "close"))
        ):
            raise ValueError("Daily-bar identity or price mismatch")
    if kind in LOT_KINDS:
        validate_lot_total(item, kind)
    return ths["volume"]


def reviewed_volume(config, batch, digest, apply):
    """Check all approvals against one snapshot and publish only current-code keys."""
    items = sorted(batch["rows"], key=lambda r: (r["symbol"], r["trade_date"]))
    captured = datetime.fromisoformat(batch["captured_at"])
    if captured.tzinfo is None or captured > datetime.now(UTC):
        raise ValueError("Invalid volume evidence time")
    kind = batch["kind"]
    renamed = kind == "renamed_volume"
    volumes = [_validated_volume(item, captured, kind) for item in items]
    source = "ths" if kind == "lot_block" else "sina"
    targets = [(r["symbol"], date.fromisoformat(r["trade_date"])) for r in items]
    previous = (
        [(r["prev_symbol"], d) for r, (_, d) in zip(items, targets, strict=True)] if renamed else []
    )
    dates = [d for _, d in targets]
    if captured.date() <= max(dates):
        raise ValueError("Expected historical daily bars")
    with planned_on(config):
        inputs = [_BARS, "instruments", "trading_status", "adj_factors"]
        if kind in LOT_KINDS:
            inputs.append("block_trades")
        context = ReadContext.capture(config, inputs, {})
        master = load_curated_instruments(config, read_context=context)
        if master is None:
            raise ValueError("Missing security master")
        mapping = represented_renames(master)
        listings = {r["symbol"]: r for r in master.iter_rows(named=True)}
        for r, (symbol, day) in zip(items, targets, strict=True):
            listing = listings.get(symbol)
            if (
                not listing
                or listing["asset_type"] != "stock"
                or not listing["list_date"]
                or day < listing["list_date"]
                or (listing["delist_date"] and day >= listing["delist_date"])
            ):
                raise ValueError("Outside current listing")
            if renamed:
                old = r["prev_symbol"]
                if (
                    mapping.get(old) != symbol
                    or listing.get("prev_symbol") != old
                    or day >= listings[old]["delist_date"]
                ):
                    raise ValueError("Unverified legacy code")

        def selected(dataset, pairs, *, optional=False):
            wanted = pl.DataFrame(
                pairs, orient="row", schema={"symbol": pl.String, "trade_date": pl.Date}
            )
            rows = (
                scan_dataset(
                    config,
                    dataset,
                    context=context,
                    partition_col="trade_date",
                    symbols=sorted(set(wanted["symbol"])),
                    start=min(dates),
                    end=max(dates),
                )
                .join(wanted.lazy(), on=_KEY, how="semi")
                .sort(_KEY)
                .collect()
            )
            if (not optional and rows.height != len(pairs)) or rows.select(
                _KEY
            ).is_duplicated().any():
                raise ValueError(f"Missing or duplicate {dataset} key")
            return rows

        if kind in LOT_KINDS:
            if not context.revisions["block_trades"]:
                raise ValueError("Block trade history unavailable")
            blocks = selected("block_trades", targets, optional=True)
            expected_blocks = [r["block_trade"] for r in items if "block_trade" in r]
            if json.loads(blocks.write_json()) != expected_blocks:
                raise ValueError("Block trade history changed after review")
        if renamed:
            legacy = selected(_BARS, previous)
            expected = sorted(
                (r["legacy_bar"] for r in items), key=lambda r: (r["symbol"], r["trade_date"])
            )
            if json.loads(legacy.write_json()) != expected:
                raise ValueError("Legacy bar changed after review")
        statuses = selected("trading_status", targets)
        factors = selected("adj_factors", targets)
        if (
            not statuses["is_trading"].fill_null(False).all()
            or not (statuses["status"] == "normal").fill_null(False).all()
            or not (
                (factors["factor"] > 0)
                & factors["factor"].is_finite()
                & (factors["adjust_type"] == "hfq")
            )
            .fill_null(False)
            .all()
        ):
            raise ValueError("Conflicting status or factor")
        current = selected(_BARS, targets)
        prior = [r["prior_bar"] for r in items]
        original = (
            pl.DataFrame(
                [
                    {
                        **row,
                        "trade_date": date.fromisoformat(row["trade_date"]),
                        "fetched_at": datetime.fromisoformat(row["fetched_at"]),
                    }
                    for row in prior
                ],
                infer_schema_length=None,
            )
            .cast(current.schema)
            .select(current.columns)
        )
        replacement = original.with_columns(
            pl.Series("volume", volumes, dtype=current.schema["volume"]),
            pl.lit(source).alias("source"),
            pl.lit(captured, dtype=current.schema["fetched_at"]).alias("fetched_at"),
        )
        if current.equals(replacement):
            return {"applied": False, "rows": 0}
        if json.loads(current.write_json()) != prior:
            raise ValueError("Original bar changed after review")
        if not apply:
            return {"applied": False, "rows": len(items)}
        result = publish_staged(
            config,
            revision_store(config),
            _BARS,
            replacement,
            run_id=f"reviewed-volume-{uuid4().hex}",
            input_revisions=dict(context.revisions),
            metadata={
                "reason": batch["kind"],
                "approval_sha256": digest,
                "prior_rows": prior,
                "evidence": items,
                "amount_unchanged": True,
                "volume_source": source,
                "volume_confirmation": "sina_plus_block_trades" if source == "ths" else "ths",
            },
        )
        if result is None:
            raise RuntimeError("Share correction produced no revision")
        return {"applied": True, "rows": len(items), **result}
