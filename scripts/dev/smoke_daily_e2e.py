#!/usr/bin/env python3
"""Real-source single-day smoke test + failure/retry validation.

It fetches from live sources and rewinds the ``daily_bars`` / ``index_bars``
watermarks of the lake it runs against, so point it at a throwaway lake only.
There is deliberately no default config: run without ``--config`` and it stops.

    python scripts/dev/smoke_daily_e2e.py --config /tmp/smoke-lake/cnequity.toml [--trade-date YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from cnequity.config import load_config
from cnequity.orchestrator.engine import JobEngine
from cnequity.orchestrator.manifest import Manifest
from cnequity.query.reader import load
from cnequity.query.state import dataset_state
from cnequity.run_scope import set_backfill
from cnequity.steps.finalize import step_compact

#: The session under test; ``main`` sets it. It defaults to the latest closed
#: session because snapshot sources (the exchange suspension boards) serve
#: only the current day — a fixed past date can never pass the reference wave.
TRADE_DATE: date = date.min


def _print(title: str, payload: object) -> None:
    print(f"\n=== {title} ===", flush=True)
    if isinstance(payload, (dict, list)):
        print(json.dumps(payload, indent=2, default=str), flush=True)
    else:
        print(payload, flush=True)


#: §17.9: listed funds the exchange suspension boards do not cover (6-7 a day).
UNBOARDED_FUND_LIMIT = 20
PROBE_FAILURE_LIMIT = 5


def _unexpected(finding: dict) -> str | None:
    """Why *finding* is not an expected warning on a fresh lake, or ``None`` if it is.

    A fresh lake still has its delisted-code backlog, cannot read snapshot days
    before the run, and lacks status rows for the §17.9 funds. Each is accepted
    only in that narrow form; anything else is a real failure.
    """
    check = finding.get("check")
    if finding.get("severity") == "info":
        return None
    if finding.get("severity") != "warning":
        return f"severity={finding.get('severity')!r}"
    if check == "delisted_discovery_incomplete":
        # A failed probe leaves its code for the next run; a handful is a
        # network blip, more is a broken source.
        failed = str(finding.get("message", "")).split(" ", 1)[0]
        if failed.isdigit() and int(failed) <= PROBE_FAILURE_LIMIT:
            return None
        return "delisted probes failed"
    if check == "coverage_gap" and finding.get("dataset") == "trading_status":
        dates = [date.fromisoformat(day) for day in finding.get("gap_dates") or []]
        if dates and all(day < TRADE_DATE for day in dates):
            return None
        return "snapshot gap on or after the test date"
    if check == "trading_status_cached_fallback":
        board_errors = [
            error
            for error in finding.get("errors") or []
            if "EastMoney trading_status failed" not in error
        ]
        if board_errors:
            return f"exchange board errors: {board_errors}"
        for day in finding.get("coverage") or []:
            if not day.get("exchange_boards"):
                return f"no exchange board rows on {day.get('trade_date')}"
            if int(day.get("without_row") or 0) > UNBOARDED_FUND_LIMIT:
                return f"{day['without_row']} symbols without a status row on {day['trade_date']}"
        return None
    return "not an expected fresh-lake warning"


def _unexpected_findings(findings: list[dict]) -> list[str]:
    out = []
    for finding in findings:
        reason = _unexpected(finding)
        if reason is not None:
            out.append(f"{finding.get('dataset')}/{finding.get('check')}: {reason}")
    return out


def _planned_datasets(cfg, run_id: str) -> set[str]:
    """Datasets the run's steps write: the only ones a core-only job can be judged on."""
    import cnequity.steps  # noqa: F401 — register steps
    from cnequity.orchestrator.registry import STEP_REGISTRY

    with Manifest(cfg.manifest_path)._connect() as conn:
        steps = {
            row[0]
            for row in conn.execute(
                "SELECT DISTINCT dataset FROM ingestion_batches WHERE run_id = ?", (run_id,)
            )
        }
    planned: set[str] = set()
    for step in steps:
        entry = STEP_REGISTRY.get(step)
        planned.update(entry.outputs if entry is not None else (step,))
    return planned


_MISSING_INPUT = "missing committed input: "


def _failed_batches(cfg, run_id: str, planned: set[str]) -> list[str]:
    """Failed batches, except a derive whose input another schedule group owns.

    A fresh lake has never run those groups (``derive_industry_index`` reads
    ``industry_members``), so that failure says nothing about the daily job.
    """
    with Manifest(cfg.manifest_path)._connect() as conn:
        rows = conn.execute(
            "SELECT dataset, error_message FROM ingestion_batches"
            " WHERE run_id = ? AND status = 'failed'",
            (run_id,),
        ).fetchall()
    out = []
    for step, message in rows:
        message = str(message or "")
        if message.startswith(_MISSING_INPUT):
            missing = {name.strip() for name in message[len(_MISSING_INPUT) :].split(",")}
            if not missing & planned:
                continue
        out.append(f"{step}: {message[:160]}")
    return out


def _check_success_run(cfg, run_id: str) -> list[str]:
    """Judge the daily job by the datasets it planned.

    The ``daily`` job runs the core waves only; every other group has its own
    schedule. A fresh lake therefore holds nothing for those datasets, and
    their ``exists`` errors are not this run's failures. Warnings on the
    planned datasets are listed, not failed: a degraded run is a valid result.
    """
    errors: list[str] = []
    manifest = Manifest(cfg.manifest_path)
    summary = manifest.run_summary(run_id)
    status = summary.get("run", {}).get("status")
    if status not in ("success", "degraded"):
        errors.append(f"run status={status!r}, expected success or degraded")
    planned = _planned_datasets(cfg, run_id)
    errors.extend(f"failed batch {item}" for item in _failed_batches(cfg, run_id, planned))

    for ds in ("daily_bars", "trading_status"):
        frame = load(ds, start=TRADE_DATE, end=TRADE_DATE, config=cfg)
        if frame.is_empty():
            errors.append(f"missing published rows for {ds} on {TRADE_DATE.isoformat()}")

    findings_path = cfg.meta_root / "quality" / "findings" / f"{run_id}.json"
    if not findings_path.exists():
        errors.append(f"missing audit findings: {findings_path}")
    else:
        payload = json.loads(findings_path.read_text(encoding="utf-8"))
        judged = [f for f in payload.get("findings", []) if f.get("dataset") in planned]
        for f in judged:
            if f.get("severity") == "error" or f.get("check") in ("mock_source", "pk_duplicate"):
                errors.append(f"audit finding: {f}")
        warnings = [
            f"{f.get('dataset')}/{f.get('check')}: {str(f.get('message', ''))[:160]}"
            for f in judged
            if f.get("severity") == "warning"
        ]
        if warnings:
            _print("planned-dataset warnings", warnings)

    diffs_path = cfg.meta_root / "quality" / "source_diffs" / f"{run_id}.json"
    if not diffs_path.exists():
        errors.append(f"missing source_diffs: {diffs_path}")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--config",
        type=Path,
        required=True,
        help="config of a throwaway lake; this rewinds its watermarks and fetches live data",
    )
    parser.add_argument(
        "--trade-date",
        type=date.fromisoformat,
        default=None,
        help="session to test (default: the latest closed session)",
    )
    args = parser.parse_args()
    cfg = load_config(args.config)
    global TRADE_DATE
    if args.trade_date is None:
        from cnequity.orchestrator.run_window import current_anchor

        TRADE_DATE = current_anchor(cfg)
    else:
        TRADE_DATE = args.trade_date
    engine = JobEngine(cfg)

    _print("Phase 1", "reference wave")
    if dataset_state("instruments", config=cfg).revision_id is not None:
        _print("Phase 1", "skipped (instruments already published)")
        ref = {"run_id": "skipped", "status": "success"}
    else:
        ref = engine.run_job(
            "smoke:reference",
            TRADE_DATE,
            steps=["instruments", "trading_calendar", "trading_status"],
        )
        unexpected = _unexpected_findings(ref.get("audit_findings") or [])
        if ref["status"] not in ("success", "degraded") or unexpected:
            _print("FAILED", {"run": ref, "unexpected": unexpected})
            return 1
        step_compact(cfg, TRADE_DATE, ref["run_id"], {})

    _print("Phase 2", f"daily job for {TRADE_DATE} (1-day bar window)")
    set_backfill(cfg, active=True, start=TRADE_DATE, end=TRADE_DATE, redo="all")
    daily = engine.run_job("daily", TRADE_DATE)
    _print("daily status", Manifest(cfg.manifest_path).run_summary(daily["run_id"]))
    ok_errors = _check_success_run(cfg, daily["run_id"])
    if ok_errors:
        _print("SUCCESS CHECK FAILED", ok_errors)
        return 1
    _print("SUCCESS CHECK", "passed")

    rev_before_fail = dataset_state("daily_bars", config=cfg).revision_id
    _print("revision before failure test", rev_before_fail)

    _print("Phase 3", "blocked network during daily_bars (new run)")
    set_backfill(cfg, active=True, start=TRADE_DATE, end=TRADE_DATE, redo="all")
    # Patch the class methods, not the name: the TDX client subclasses
    # ``socket.socket`` at import, so rebinding ``socket.socket`` misses it.
    real_connect = socket.socket.connect
    real_connect_ex = socket.socket.connect_ex

    def _blocked(*args, **kwargs):
        raise OSError("[Errno 51] Network is unreachable")

    socket.socket.connect = _blocked  # type: ignore[method-assign]
    socket.socket.connect_ex = _blocked  # type: ignore[method-assign]
    try:
        fail = engine.run_job(
            "smoke:fail",
            TRADE_DATE,
            steps=["daily_bars", "compact", "audit"],
        )
    finally:
        socket.socket.connect = real_connect  # type: ignore[method-assign]
        socket.socket.connect_ex = real_connect_ex  # type: ignore[method-assign]

    fail_id = fail["run_id"]
    summary_fail = Manifest(cfg.manifest_path).run_summary(fail_id)
    _print("failure run status", summary_fail)

    rev_after_fail = dataset_state("daily_bars", config=cfg).revision_id
    findings = json.loads(
        (cfg.meta_root / "quality" / "findings" / f"{fail_id}.json").read_text(encoding="utf-8")
    )
    checks = {f.get("check") for f in findings.get("findings", [])}

    # An outage publishes the rows it still holds (same-session cache) as a
    # partial revision and records every unanswered key as still owed.
    fail_errors: list[str] = []
    if summary_fail.get("batch_counts", {}).get("failed", 0) == 0:
        fail_errors.append("expected failed daily_bars batches")
    if "daily_bars_unknown_missing_symbols" not in checks:
        fail_errors.append("expected daily_bars_unknown_missing_symbols warning")
    moved = rev_after_fail != rev_before_fail
    if moved and summary_fail.get("publication_status") != "partial":
        fail_errors.append(
            f"revision moved to {rev_after_fail!r} but publication_status="
            f"{summary_fail.get('publication_status')!r}, expected 'partial'"
        )
    if fail_errors:
        _print("FAILURE CONTRACT CHECK FAILED", fail_errors)
        return 1
    _print("FAILURE CONTRACT CHECK", "passed")

    _print("Phase 4", "cne run retry — restore network")
    retry = engine.run_job("retry", retry_failed_only=True, run_id=fail_id, trade_date=TRADE_DATE)
    final = Manifest(cfg.manifest_path).run_summary(fail_id)
    _print("retry result", retry)
    _print("final status", final)

    retry_errors: list[str] = []
    # A fresh lake leaves compact/audit degraded (thin history), as in phase 2;
    # the retry itself must bring daily_bars back.
    bars = [r for r in retry.get("results", []) if r.get("step") == "daily_bars"]
    if retry.get("status") not in ("success", "degraded"):
        retry_errors.append(f"retry status={retry.get('status')!r}")
    if not bars or any(r.get("status") != "success" for r in bars):
        retry_errors.append(f"daily_bars retry not successful: {[r.get('status') for r in bars]}")
    if final.get("batch_counts", {}).get("failed", 0):
        retry_errors.append("batches still failed after retry")
    if load("daily_bars", start=TRADE_DATE, end=TRADE_DATE, config=cfg).is_empty():
        retry_errors.append(f"daily_bars missing for {TRADE_DATE!r} after retry")
    if retry_errors:
        _print("RETRY CHECK FAILED", retry_errors)
        return 1

    _print("ALL CHECKS", "passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
