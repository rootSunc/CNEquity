"""One held Shenzhen fund session backed by its original exchange report."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, date, datetime

import polars as pl

from cnequity.datasets.daily_bars.fund_quotes import URL, parameters, report_no_print_symbols
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.instrument_catalog import load_curated_instruments
from cnequity.storage.raw_archive import RawPayloadArchive
from equitylake_core.files import write_json_atomic


def _check_session(config, symbol, day):
    master = load_curated_instruments(config)
    if master is None:
        raise ValueError("Missing security master")
    listed = master.filter(pl.col("symbol") == symbol)
    if (
        listed.height != 1
        or listed["asset_type"].item() not in ("etf", "lof")
        or not listed["list_date"].item()
        or day < listed["list_date"].item()
        or (listed["delist_date"].item() and day >= listed["delist_date"].item())
    ):
        raise ValueError("Outside listed fund life")
    for dataset in ("daily_bars", "trading_status", "adj_factors"):
        if (
            has_dataset(config, dataset)
            and not scan_dataset(
                config,
                dataset,
                partition_col="trade_date",
                start=day,
                end=day,
                symbols=[symbol],
            )
            .limit(1)
            .collect()
            .is_empty()
        ):
            raise ValueError(f"Existing {dataset} row conflicts with held session")


def check_fund_report(config, batch, digest, hold_path, *, apply):
    """Check the report before retiring its partial. A retry can reuse the same proof."""
    [item] = batch["rows"]
    symbol = item["symbol"]
    day = date.fromisoformat(item["trade_date"])
    captured = datetime.fromisoformat(batch["captured_at"])
    content = base64.b64decode(batch["workbook"], validate=True)
    identity = {
        "dataset": "daily_bars",
        "source": "exchange",
        "url": URL,
        "request_params": parameters(day),
    }
    hold = hold_path.read_bytes()
    if (
        not config.sources.get("exchange", True)
        or not symbol.endswith(".SZ")
        or captured.tzinfo is None
        or captured > datetime.now(UTC)
        or captured.date() <= day
        or batch["url"] != URL
        or batch["request_params"] != parameters(day)
        or batch["hold_sha256"] != hashlib.sha256(hold).hexdigest()
        or json.loads(hold)
        != {"data_root": batch["data_root"], "rows": [{"symbol": symbol, "trade_date": str(day)}]}
        or item["proof_sha256"] != hashlib.sha256(content).hexdigest()
        or symbol not in report_no_print_symbols(content, identity, day)
    ):
        raise ValueError("Invalid held fund report or scope")
    _check_session(config, symbol, day)
    archive = RawPayloadArchive(config.meta_root, enabled=True, datasets=["daily_bars"])
    # The daily report can cover other names. Never expand or overwrite their selection.
    key = f"{day}-{symbol}"
    path = config.meta_root / "repairs" / "fund_no_print" / f"{key}.json"
    expected = dict(
        schema_version=1,
        trade_date=str(day),
        report_key=key,
        symbols=[symbol],
        approval_sha256=digest,
    )
    if path.exists():
        proof = json.loads(path.read_bytes())
        record = proof.pop("archive")
        if (
            proof != expected
            or archive.read(record) != content
            or any(record.get(k) != v for k, v in identity.items())
        ):
            raise ValueError("Existing report differs from the reviewed proof")
    elif apply:
        record = archive.archive(
            **identity,
            payload=content,
            payload_format="xlsx",
            run_id=f"reviewed-fund-{digest}",
            captured_at=captured,
        )
        if record is None or archive.read(record.to_dict()) != content:
            raise ValueError("Cannot verify archived fund report")
        write_json_atomic(path, {**expected, "archive": record.to_dict()})
