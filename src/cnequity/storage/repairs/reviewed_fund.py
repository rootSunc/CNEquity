"""Review historical fund sessions against a report or two closing responses."""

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


def _closing_payload(item, source, day):
    from cnequity.domain.market_time import A_SHARE_FINAL_AT, SHANGHAI_TZ

    captured = datetime.fromisoformat(item[f"{source}_at"])
    local = captured.astimezone(SHANGHAI_TZ)
    raw = base64.b64decode(item[source], validate=True)
    if (
        captured.tzinfo is None
        or captured > datetime.now(UTC)
        or local.date() != day
        or local.time() < A_SHARE_FINAL_AT
        or hashlib.sha256(raw).hexdigest() != item[f"{source}_sha256"]
    ):
        raise ValueError(f"Invalid closing evidence for {item['symbol']} from {source}")
    return raw


def _check_closing_prints(item, day):
    from cnequity.datasets.daily_bars.exchange_history import dayk_answer
    from cnequity.datasets.daily_bars.tdx import _quiet_closes, page_request, records

    symbol = item["symbol"]
    exchange = dayk_answer(_closing_payload(item, "dayk", day), symbol)
    page = records(page_request(symbol, 0), _closing_payload(item, "tdx", day))
    if (
        exchange.last != day
        or day not in exchange.quiet_closes
        or exchange.quiet_closes[day] != item["close"]
        or _quiet_closes(page, {day}).get(day) != item["close"]
    ):
        raise ValueError(f"Conflicting fund prints for {symbol} on {day}")


def reviewed_closing_prints(config, batch, digest, apply):
    """Replay one session's reviewed closing responses before answering exact gaps."""
    from cnequity.meta_layout import lake_dir
    from cnequity.quality.planned_coverage import ledger, owed_cells, record_cell_answers
    from cnequity.storage.fund_no_print import DUAL_ZERO_RUN
    from equitylake_core import coverage
    from equitylake_core.lock import lake_mutation_lock

    rows = batch["rows"]
    [day] = {date.fromisoformat(item["trade_date"]) for item in rows}
    keys = [(str(day), item["symbol"]) for item in rows]
    if (
        config.tdx_allow_mock
        or not config.sources.get("exchange")
        or not config.sources.get("tdx_protocol", True)
    ):
        raise ValueError("Both original fund feeds are required")
    for item in rows:
        _check_closing_prints(item, day)

    note = f"Reviewed closing prints {digest}"
    with lake_mutation_lock(lake_dir(config.meta_root)):
        with ledger(config) as catalog:
            attempts = coverage.attempted(catalog, "daily_bars")
        latest = {
            r["entity"]: r
            for r in attempts.filter(pl.col("period") == str(day)).iter_rows(named=True)
        }
        if all(
            latest.get(symbol, {}).get("note") == note
            and latest[symbol]["run"] == DUAL_ZERO_RUN
            and latest[symbol]["outcome"] == "empty"
            for _, symbol in keys
        ):
            return {"applied": False, "rows": 0}
        master = load_curated_instruments(config)
        if master is None:
            raise ValueError("Missing security master")
        listed = set(
            master.filter(
                pl.col("asset_type").is_in(["etf", "lof"])
                & (pl.col("list_date") <= day)
                & (pl.col("delist_date").is_null() | (pl.col("delist_date") > day))
            )["symbol"]
        )
        gaps = set(owed_cells(config, "daily_bars", day, day))
        for item in rows:
            symbol = item["symbol"]
            old = latest.get(symbol)
            prior = [old["run"], old["outcome"], old["at"].isoformat()] if old else None
            if (
                symbol not in listed
                or (symbol, day) not in gaps
                or prior != item["prior"]
                or (old and old["outcome"] != "empty")
            ):
                raise ValueError(f"Fund session changed for {symbol} on {day}")
        if apply:
            record_cell_answers(config, "daily_bars", keys, run=DUAL_ZERO_RUN, note=note)
        return {"applied": apply, "rows": len(keys)}
