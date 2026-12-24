"""Restate an approved BSE volume and missing turnover from one archived board."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import uuid4

import polars as pl

from cnequity.datasets.daily_bars.bse import _row_to_quote
from cnequity.domain.market_time import A_SHARE_FINAL_AT, SHANGHAI_TZ
from cnequity.domain.schemas import data_version_for, with_provenance
from cnequity.query.parquet_scan import scan_dataset
from cnequity.sources.bse import _complete_session
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext, revision_store
from cnequity.storage.repairs.publish import publish_staged

_BARS = "daily_bars"
_PRICES = ("open", "high", "low", "close")


def _replacement(item, quote, day, captured):
    """Require the block to explain both differences exactly. Never add it to the bar."""
    prior, sina, block = item["prior_bar"], item["sina_quote"], item["block_trade"]
    if (
        quote is None
        or any(
            row["symbol"] != item["symbol"] or row["trade_date"] != str(day)
            for row in (item, prior, sina, block)
        )
        or prior["source"] != "sina"
        or prior["amount"] is not None
        or captured <= datetime.fromisoformat(prior["fetched_at"])
        or not all(quote[k] == prior[k] == sina[k] > 0 for k in _PRICES)
        or not quote["volume"] > prior["volume"] == sina["volume"] > 0
    ):
        raise ValueError(f"Unverified BSE comparison for {item['symbol']} on {day}")

    # The reviewed block feed reports ten thousand shares and ten thousand yuan.
    shares = Decimal(str(block["volume"])) * 10_000
    yuan = Decimal(str(block["amount"])) * 10_000
    if (
        not shares.is_finite()
        or not yuan.is_finite()
        or yuan <= 0
        or yuan != shares * Decimal(str(block["price"]))
        or quote["volume"] - prior["volume"] != shares
        or not 0 < Decimal(str(sina["amount"])) == Decimal(str(quote["amount"])) - yuan
    ):
        raise ValueError(f"Block trade does not explain {item['symbol']} on {day}")
    return {
        **prior,
        "trade_date": day,
        "volume": quote["volume"],
        "amount": quote["amount"],
        "source": "bse",
        "fetched_at": captured,
    }


def reviewed_bse(config, batch, digest, apply):
    """Compare every selected key to its reviewed before image before publishing."""
    day = date.fromisoformat(batch["trade_date"])
    captured = datetime.fromisoformat(batch["captured_at"])
    market = captured.astimezone(SHANGHAI_TZ)
    if (
        not config.sources.get("bse", False)
        or captured.tzinfo is None
        or captured > datetime.now(UTC)
        or market.date() < day
        or (market.date() == day and market.time() < A_SHARE_FINAL_AT)
        or not _complete_session(batch["board"], batch["total"], day)
    ):
        raise ValueError("Invalid BSE closing board")
    board = {str(row["hqzqdm"]).strip() + ".BJ": row for row in batch["board"]}
    items = batch["rows"]
    symbols = [item["symbol"] for item in items]
    if len(set(symbols)) != len(items) or not set(symbols) <= board.keys():
        raise ValueError("Unverified BSE selection")
    replacements = [
        _replacement(item, _row_to_quote(board[item["symbol"]], day), day, captured)
        for item in items
    ]
    with planned_on(config):
        context = ReadContext.capture(config, [_BARS], {})
        current = scan_dataset(
            config,
            _BARS,
            context=context,
            symbols=symbols,
            partition_col="trade_date",
            start=day,
            end=day,
        ).collect()
        rows = (
            with_provenance(
                pl.DataFrame(replacements, infer_schema_length=None),
                source="bse",
                data_version=data_version_for(_BARS),
                preserve_fetched_at=True,
            )
            .cast(current.schema)
            .select(current.columns)
        )
        if current.sort("symbol").equals(rows.sort("symbol")):
            return {"applied": False, "rows": 0}
        prior = json.loads(current.sort("symbol").write_json())
        if prior != sorted([r["prior_bar"] for r in items], key=lambda r: r["symbol"]):
            raise ValueError("BSE bar changed since review")
        if not apply:
            return {"applied": False, "rows": len(items)}
        result = publish_staged(
            config,
            revision_store(config),
            _BARS,
            rows,
            run_id=f"reviewed-bse-{uuid4().hex}",
            input_revisions=dict(context.revisions),
            metadata={
                "reason": "reviewed_bse_volume",
                "approval_sha256": digest,
                "prior_rows": prior,
                "evidence": [{**item, "bse": board[item["symbol"]]} for item in items],
            },
        )
        if result is None:
            raise RuntimeError("BSE correction produced no revision")
        return {"applied": True, "rows": len(items), **result}
