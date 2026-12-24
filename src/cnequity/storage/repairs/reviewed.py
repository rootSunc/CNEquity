"""One-shot, operator-reviewed corrections for scheduled maintenance.

A batch lives outside the lake, under the user's configuration directory.
Its filename binds the exact review (including the old values and evidence).
Never expand the selection by looking for other gaps on the same dates.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.config.locate import user_config_path
from cnequity.datasets.daily_bars.fund_quotes import report_no_print_symbols
from cnequity.domain.trading_status import DERIVED_BAR_GAP_SOURCE
from cnequity.meta_layout import lake_dir
from cnequity.quality.historical_prints import HISTORY_KINDS
from cnequity.quality.planned_coverage import ledger, record_cell_answers
from cnequity.quality.session_evidence import BAR_KINDS, HALT_KINDS
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.fund_no_print import approved_no_print_keys
from cnequity.storage.raw_archive import RawPayloadArchive
from cnequity.storage.repairs.reviewed_lots import LOT_KINDS
from equitylake_core import coverage
from equitylake_core.files import write_json_atomic
from equitylake_core.lock import lake_mutation_lock

_BARS = "daily_bars"
REVIEW_KINDS = (
    "coverage",
    "suspensions",
    "terminal_missing",
    "stock_zero",
    "stock_zero_notice",
    "bse",
    "stock_volume",
    "renamed_volume",
    "fund_zero",
    "fund_closing",
    "fund_factors",
    *LOT_KINDS,
    "stock_zero_sse",
    "restated_volume",
    "legacy_zero",
    *BAR_KINDS,
    *HALT_KINDS,
    *HISTORY_KINDS,
)


def approval_directory(config: Config) -> Path:
    lake = hashlib.sha256(str(config.data_root.resolve()).encode()).hexdigest()
    return user_config_path().parent / "approvals" / "maintenance" / lake


def held_bar_keys(config: Config) -> set[tuple[str, str]]:
    """Keep deferred reviews out of ordinary gap retries without answering the ledger."""
    path = approval_directory(config) / "daily-bars-hold.json"
    if not path.exists():
        return set()
    raw = path.read_bytes()
    hold = json.loads(raw)
    if hold["data_root"] != str(config.data_root.resolve()):
        raise ValueError("Daily-bar hold belongs to another lake")
    held = {(r["symbol"], date.fromisoformat(r["trade_date"]).isoformat()) for r in hold["rows"]}
    # Keep the original hold for audit. Only a completed review of this exact
    # file with a still-valid proof releases its key.
    repairs = config.meta_root / "repairs"
    for receipt in (repairs / "reviewed").glob("fund_zero-*.json"):
        record = json.loads(receipt.read_bytes())
        batch, digest = record["batch"], record["approval_sha256"]
        if (
            receipt.name != f"fund_zero-{digest}.json"
            or batch.get("hold_sha256") != hashlib.sha256(raw).hexdigest()
        ):
            continue
        [item] = batch["rows"]
        symbol, day = item["symbol"], date.fromisoformat(item["trade_date"])
        if (symbol, str(day)) not in held:
            continue
        proof = repairs / "fund_no_print" / f"{day}-{symbol}.json"
        if not proof.is_file() or (symbol, day) not in approved_no_print_keys(
            config, start=day, end=day
        ):
            continue
        if json.loads(proof.read_bytes()).get("approval_sha256") == digest:
            held.discard((symbol, str(day)))
    if held and any((repairs / "reviewed").glob("stock_zero_sse-*.json")):
        from cnequity.storage.repairs.reviewed_stock_zero import reviewed_zero_keys

        dates = [date.fromisoformat(d) for _, d in held]
        released = reviewed_zero_keys(
            config, min(dates), max(dates), hold_sha256=hashlib.sha256(raw).hexdigest()
        )
        held.difference_update((s, str(d)) for s, d in released)
    return held


def _check_proof(config, archive, symbol, day, digest):
    if not symbol.endswith(".SH") or len(symbol) != 9 or not symbol[:6].isdigit():
        raise ValueError("Expected a Shanghai fund")
    path = config.meta_root / "repairs" / "fund_no_print" / f"{day}-{symbol}.json"
    proof = json.loads(path.read_bytes())
    record = proof["archive"]
    if (
        proof["trade_date"] != str(day)
        or symbol not in proof["symbols"]
        or record["payload_sha256"] != digest
        or symbol not in report_no_print_symbols(archive.read(record), record, day)
    ):
        raise ValueError(f"Unverified auction absence for {symbol} on {day}")


def _check_coverage(config, rows):
    """Match real prints exactly, and replay previously accepted no-print reports."""
    dates = [date.fromisoformat(r["trade_date"]) for r in rows]
    symbols = sorted({r["symbol"] for r in rows})
    bars = (
        scan_dataset(
            config,
            _BARS,
            partition_col="trade_date",
            start=min(dates),
            end=max(dates),
            symbols=symbols,
        )
        .filter(pl.col("trade_date").is_in(dates))
        .collect()
    )
    reports = [d for d, r in zip(dates, rows, strict=True) if "proof_sha256" in r]
    approved = (
        approved_no_print_keys(config, start=min(reports), end=max(reports)) if reports else set()
    )
    archive = RawPayloadArchive(config.meta_root, enabled=True)
    for day, item in zip(dates, rows, strict=True):
        symbol = item["symbol"]
        actual = bars.filter((pl.col("symbol") == symbol) & (pl.col("trade_date") == day))
        if "proof_sha256" in item:
            if not actual.is_empty() or (symbol, day) not in approved:
                raise ValueError(f"No longer an excused fund session: {symbol} on {day}")
            _check_proof(config, archive, symbol, day, item["proof_sha256"])
        elif (
            actual.height != 1
            or not (actual["volume"].item() or 0) > 0
            or actual["source"].item() not in ("baostock", "exchange")
            or json.loads(actual.write_json()) != [item["prior_bar"]]
        ):
            raise ValueError(f"Published bar differs for {symbol} on {day}")


def _coverage(config, batch, digest, apply):
    rows = batch["rows"]
    run = f"repair:reviewed-coverage:{digest}"
    with lake_mutation_lock(lake_dir(config.meta_root)):
        with ledger(config) as catalog:
            attempts = coverage.attempted(catalog, _BARS)
        recent = {
            (r["period"], r["entity"]): r
            for r in attempts.filter(
                pl.col("period").is_in([v["trade_date"] for v in rows])
            ).iter_rows(named=True)
        }
        keys = [(r["trade_date"], r["symbol"]) for r in rows]
        complete = all(
            recent.get(k, {}).get("run") == run and recent[k]["outcome"] == "complete" for k in keys
        )
        if not complete:
            for key, item in zip(keys, rows, strict=True):
                old = recent.get(key)
                if (
                    old is None
                    or old["outcome"] != "partial"
                    or old["run"] != item["prior_run"]
                    or old["at"].isoformat() != item["prior_at"]
                ):
                    raise ValueError(f"Partial answer changed for {key}")
        if batch["kind"] == "fund_zero":
            from cnequity.storage.repairs.reviewed_fund import check_fund_report

            check_fund_report(
                config,
                batch,
                digest,
                approval_directory(config) / "daily-bars-hold.json",
                apply=apply,
            )
        elif not complete:
            _check_coverage(config, rows)
        if complete:
            return {"applied": False, "rows": 0}
        if apply:
            # Complete only retires the partial answer. Removing the report or
            # bar must make that cell a gap again, so never record it as empty.
            record_cell_answers(
                config,
                _BARS,
                keys,
                run=run,
                outcome="complete",
                note="Reviewed published bars and exchange reports",
            )
        return {"applied": apply, "rows": len(keys)}


def _suspensions(config, batch, digest, apply):
    from cnequity.storage.repairs.terminal_suspensions import publish_terminal_suspensions

    windows = []
    insert = batch["kind"] == "terminal_missing"
    for row in batch["rows"]:
        if insert:
            if (
                row["prior_source"] is not None
                or row["prior_bar"] is not None
                or row["prior_status"] is not None
                or not row["last_traded_date"]
            ):
                raise ValueError("Expected an absent terminal bar and status")
        elif row["prior_source"] != DERIVED_BAR_GAP_SOURCE:
            raise ValueError("Maintenance only upgrades an existing inferred suspension")
        day = date.fromisoformat(row["trade_date"])
        windows.append((day, day))
    report = publish_terminal_suspensions(config, batch, windows, digest, apply=apply)
    return {**report, "rows": report["added"] + report["replaced"]}


def run_reviewed(config: Config, today: date, *, kind: str, apply: bool = False) -> dict:
    """Run at most one outstanding approval of this kind. No approval is a no-op."""
    directory = approval_directory(config)
    for path in sorted(directory.glob(f"{kind}-*.json")):
        receipt = config.meta_root / "repairs" / "reviewed" / path.name
        if receipt.is_file():
            continue
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        batch = json.loads(raw)
        if (
            path.name != f"{kind}-{digest}.json"
            or batch["kind"] != kind
            or batch["schema_version"] != 1
            or batch["data_root"] != str(config.data_root.resolve())
        ):
            raise ValueError("Review differs from the approved batch, operation or lake")
        rows = batch["rows"]
        keys = {(r["symbol"], date.fromisoformat(r["trade_date"])) for r in rows}
        if not keys or len(keys) != len(rows) or any(day >= today for _, day in keys):
            raise ValueError("Expected unique historical sessions")
        from cnequity.storage.repairs.reviewed_bse import reviewed_bse
        from cnequity.storage.repairs.reviewed_empty import reviewed_empty
        from cnequity.storage.repairs.reviewed_factors import reviewed_factors
        from cnequity.storage.repairs.reviewed_fund import reviewed_closing_prints
        from cnequity.storage.repairs.reviewed_sessions import reviewed_sessions
        from cnequity.storage.repairs.reviewed_stock_zero import reviewed_stock_zero
        from cnequity.storage.repairs.reviewed_volume import reviewed_volume

        operation = {
            "coverage": _coverage,
            "suspensions": _suspensions,
            "terminal_missing": _suspensions,
            "stock_zero": reviewed_stock_zero,
            "stock_zero_notice": reviewed_stock_zero,
            "stock_zero_sse": reviewed_stock_zero,
            "restated_volume": reviewed_empty,
            "legacy_zero": reviewed_empty,
            "bse": reviewed_bse,
            "stock_volume": reviewed_volume,
            "renamed_volume": reviewed_volume,
            "fund_zero": _coverage,
            "fund_closing": reviewed_closing_prints,
            "fund_factors": reviewed_factors,
            **dict.fromkeys(LOT_KINDS, reviewed_volume),
            **dict.fromkeys(BAR_KINDS + HALT_KINDS + HISTORY_KINDS, reviewed_sessions),
        }[kind]
        report = operation(config, batch, digest, apply)
        if apply:
            write_json_atomic(
                receipt, {"approval_sha256": digest, "batch": batch, "result": report}
            )
        return report
    return {}
