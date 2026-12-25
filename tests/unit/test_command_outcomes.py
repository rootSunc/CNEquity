"""Execution closure never substitutes for scope or publication evidence."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_folders, publish_rows
from tests.coverage_fakes import covered

from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.domain.schemas import with_provenance
from cnequity.orchestrator.compact_gate import compact_allowed, publication_files
from cnequity.orchestrator.engine import JobEngine
from cnequity.orchestrator.init_phases import init_run_complete
from cnequity.orchestrator.manifest import Manifest
from cnequity.orchestrator.outcomes import (
    InputUnavailableError,
    SourceUnavailableError,
    error_kind,
    execution_exit_code,
    step_outcome,
)
from cnequity.orchestrator.registry import StepEntry
from cnequity.quality.planned_coverage import (
    ANSWER_CHECK,
    answer_finding,
    answered_cells,
    partial_days,
    record_answers,
    record_cell_answers,
    settled_days,
)
from cnequity.run_scope import set_backfill
from cnequity.storage.derived_output import DerivedOutput
from cnequity.storage.parquet import StagingWriter
from cnequity.storage.revisions import RevisionStore

DAY = date(2024, 6, 28)


def _bars(symbol="600519.SH", day=DAY):
    return with_provenance(
        pl.DataFrame(
            {
                "symbol": [symbol],
                "trade_date": [day],
                "open": [10.0],
                "high": [10.0],
                "low": [10.0],
                "close": [10.0],
                "volume": [100],
                "amount": [1000.0],
            }
        ),
        source="tdx_protocol",
        data_version="v2",
    )


def _config(tmp_path):
    return Config(data_root=tmp_path / "data", publication_gate="off", audit_gate="off")


def _lake(cfg):
    """A lake with a catalog, for a test that records answers before its first publish."""
    breadth = pl.DataFrame(
        {"trade_date": [date(2020, 1, 2)], "metric_id": ["advance_ratio"], "value": [0.5]}
    )
    publish_rows(
        cfg, "market_breadth", with_provenance(breadth, source="derived", data_version="v1")
    )


@pytest.mark.parametrize(
    ("status", "out", "execution", "coverage"),
    [
        ("warning", {"rows_written": 1}, "completed", "partial"),
        ("success", {}, "completed", "unknown"),
        ("success", {"coverage_complete": True}, "completed", "complete"),
        ("skipped", {"reason_code": "input_unavailable"}, "skipped", "partial"),
        ("failed", {"reason_code": "source_unavailable"}, "completed", "partial"),
        ("failed", {}, "failed", "unknown"),
        ("blocked", {}, "failed", "unknown"),
    ],
)
def test_result_axes_do_not_infer_coverage_from_success(status, out, execution, coverage):
    result = step_outcome(status, out)
    assert result.execution_status == execution
    assert result.coverage_status == coverage
    assert result.result_schema_version == 2


def test_run_aggregates_coverage_and_publication_independently(tmp_path):
    manifest = Manifest(_config(tmp_path).manifest_path)
    run = manifest.start_run("backfill")
    manifest.record_dataset_result(
        run, "daily_bars", "fetch", "success", coverage_status="complete"
    )
    manifest.record_dataset_result(run, "index_bars", "fetch", "success", coverage_status="unknown")
    manifest.record_dataset_result(
        run, "daily_bars", "publish_revision", "success", revision_id="r1"
    )
    manifest.record_dataset_result(
        run, "index_bars", "publish_revision", "blocked", publication_status="rejected"
    )
    result = manifest.aggregate_run_status(run)
    assert result["execution_status"] == "failed"
    assert result["coverage_status"] == "unknown"
    assert result["publication_status"] == "partial"


def test_unknown_errors_are_not_source_outages():
    assert error_kind(RuntimeError("network timeout in my buggy computation")) == "execution_error"
    assert error_kind(OSError("disk full")) == "storage_failure"


def test_an_engine_fetch_error_is_the_source_not_the_program():
    from equitylake_core.source import BudgetExhausted, FetchError, Request

    request = Request("sina_bars", "sina_kline:000961.SZ:1112", "https://example.test")
    no_answer = FetchError(request, "OSError: RemoteProtocolError: Server disconnected")
    assert error_kind(no_answer) == "source_transient"
    assert error_kind(FetchError(request, "HTTP 503", 503)) == "source_transient"
    # The source answered 200 with something unusable.
    assert error_kind(FetchError(request, "retry: empty", 200)) == "source_payload_invalid"
    # Asking again in the same run cannot help.
    assert error_kind(BudgetExhausted(request, "spent")) == "source_unavailable"


def test_network_errors_that_subclass_oserror_are_source_transient():
    import socket
    import ssl

    from curl_cffi.requests.exceptions import DNSError, Timeout

    for exc in (
        socket.gaierror(8, "nodename nor servname provided"),
        ssl.SSLError("record layer failure"),
        ssl.SSLCertVerificationError("unable to get local issuer certificate"),
        DNSError("could not resolve host"),
        Timeout("operation timed out"),
    ):
        assert error_kind(exc) == "source_transient", exc
    assert error_kind(PermissionError("read-only lake")) == "storage_failure"
    assert step_outcome("failed", error=InputUnavailableError()).execution_status == "skipped"
    assert execution_exit_code("degraded") == 0
    assert execution_exit_code("failed") == 1


def test_automatic_retry_uses_typed_reason_before_legacy_text():
    from cnequity.orchestrator.engine import _is_transient_retry_error

    assert _is_transient_retry_error("opaque source refusal", "source_transient")
    assert not _is_transient_retry_error("timeout in buggy computation", "execution_error")
    assert not _is_transient_retry_error("timeout", "storage_failure")
    assert _is_transient_retry_error("legacy connection timeout")


def test_capability_warning_without_usable_results_finishes_degraded(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run = manifest.start_run("backfill")
    manifest.record_dataset_result(
        run, "trading_status", "fetch", "warning", reason_code="capability_limit"
    )
    manifest.finish_run(run, "warning")
    result = manifest.get_run(run)
    assert result["status"] == "degraded"
    assert result["execution_status"] == "completed"
    assert result["coverage_status"] == "partial"
    assert manifest.aggregate_run_status(run)["usable_result"] is False


def test_source_cooling_defers_unswept_days_without_failed_request_counts(tmp_path):
    from cnequity.steps.common import walk_day_backfill
    from equitylake_core.http_policy import SourceCoolingDown

    cfg = _config(tmp_path)
    set_backfill(cfg, start=date(2024, 6, 24), end=DAY)
    calls = []

    def fetch(day):
        calls.append(day)
        if len(calls) > 1:
            raise SourceCoolingDown("source cooling down")
        return pl.DataFrame({"trade_date": [day], "metric_id": ["advance_ratio"], "value": [0.5]})

    result = walk_day_backfill(cfg, DAY, "cooling", "market_breadth", fetch, source="derived")
    assert calls == [date(2024, 6, 24), date(2024, 6, 25)]
    assert result["status"] == "warning"
    assert result["failed_days"] == 0
    assert result["days_deferred"] == 4
    assert result["days_fetched"] == 1
    # A deferred day is not an answer: nothing is recorded, so the planner still owes it.
    findings = result.get("context_updates", {}).get("audit_findings", [])
    assert not [item for item in findings if item["check"] == ANSWER_CHECK]
    assert settled_days(cfg, "market_breadth", date(2024, 6, 24), DAY) == set()


@pytest.mark.parametrize(
    ("status", "rows", "reason", "expected"),
    [
        ("warning", 1, "source_unavailable", "degraded"),
        ("failed", 0, "source_unavailable", "degraded"),
        ("failed", 1, "execution_error", "failed"),
        ("skipped", 0, "input_unavailable", "degraded"),
    ],
)
def test_source_limits_and_execution_errors_apply_to_research_too(
    tmp_path, status, rows, reason, expected
):
    manifest = Manifest(tmp_path / "manifest.db")
    run = manifest.start_run("backfill")
    manifest.record_dataset_result(
        run,
        "adj_factors",
        "derive",
        status,
        criticality="research",
        rows_written=rows,
        reason_code=reason,
    )
    manifest.finish_run(run, "success")
    row = manifest.get_run(run)
    assert row["status"] == expected
    assert row["execution_status"] == ("failed" if expected == "failed" else "completed")


def test_verified_no_data_is_a_usable_result(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run = manifest.start_run("backfill")
    manifest.record_dataset_result(
        run,
        "corporate_actions",
        "fetch",
        "success",
        rows_written=0,
        usable_result=True,
        coverage_status="complete",
    )
    manifest.record_dataset_result(
        run,
        "adj_factors",
        "derive",
        "skipped",
        reason_code="input_unavailable",
    )
    assert manifest.aggregate_run_status(run)["status"] == "degraded"


def test_old_receipts_migrate_without_inventing_completion(tmp_path):
    path = tmp_path / "manifest.db"
    metadata = '{"checkpoint":"keep","phases":["phase3_index_and_status"]}'
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.executescript("""
            CREATE TABLE ingestion_runs (
                run_id TEXT PRIMARY KEY, job_name TEXT, status TEXT, started_at TEXT,
                finished_at TEXT, rows_read INTEGER, rows_written INTEGER,
                error_message TEXT, metadata_json TEXT
            );
            CREATE TABLE dataset_results (
                run_id TEXT, dataset TEXT, stage TEXT, status TEXT
            );
        """)
        conn.execute(
            "INSERT INTO ingestion_runs VALUES ('old', 'init', 'warning', ?, NULL, 0, 0, NULL, ?)",
            ("2024-06-28T00:00:00+00:00", metadata),
        )
        conn.execute(
            "INSERT INTO dataset_results VALUES ('old','trading_status','fetch','warning')"
        )
    for _ in range(2):
        manifest = Manifest(path)
        receipt = manifest.get_dataset_results("old")[0]
        assert receipt["result_schema_version"] == 1
        assert receipt["execution_status"] is None
        assert receipt["coverage_status"] == "unknown"
        assert manifest.get_run("old")["metadata_json"] == metadata
        assert len(manifest.get_dataset_results("old")) == 1


def test_partial_publication_keeps_the_failed_batch_and_settles_nothing(tmp_path):
    cfg = _config(tmp_path)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("backfill")
    engine.manifest.start_batch(run, "source", "daily_bars", "daily_bars")
    engine.manifest.finish_batch(
        run,
        "source",
        "failed",
        execution_status="completed",
        reason_code="source_unavailable",
    )
    engine.manifest.record_dataset_result(
        run,
        "daily_bars",
        "fetch",
        "warning",
        rows_written=1,
        reason_code="source_unavailable",
    )
    writer = StagingWriter(cfg.staging_root)
    sealed = writer.write_batch("daily_bars", run, "valid", _bars())
    unsealed = sealed.with_name("part-unknown.parquet")
    unsealed.write_bytes(sealed.read_bytes())
    assert publication_files(engine.manifest, run, "daily_bars") == [sealed]
    result = engine.run_step("compact", DAY, run)
    receipt = engine.manifest.get_dataset_result(run, "daily_bars", "publish_revision")
    assert result["status"] == "degraded"
    assert receipt["publication_status"] == "partial"
    assert receipt["revision_id"]
    assert engine.manifest.get_batch(run, "source")["status"] == "failed"
    from cnequity.query import catalog_read, load

    catalog_read.close_all()
    assert load("daily_bars", config=cfg)["symbol"].to_list() == ["600519.SH"]
    # The failed fetch answered nothing, so the ledger holds no answer for it.
    assert answered_cells(cfg, "daily_bars", outcome="complete") == set()


def test_active_and_unsealed_legacy_units_stay_blocked(tmp_path):
    cfg = _config(tmp_path)
    manifest = Manifest(cfg.manifest_path)
    run = manifest.start_run("backfill")
    manifest.start_batch(run, "active", "daily_bars", "daily_bars")
    path = StagingWriter(cfg.staging_root).write_batch("daily_bars", run, "valid", _bars())
    assert compact_allowed(manifest, run, "daily_bars")[0] is False
    manifest.finish_batch(run, "active", "failed")
    path.with_suffix(".sealed.json").unlink()
    assert compact_allowed(manifest, run, "daily_bars")[0] is False


def test_corrupt_sealed_bytes_never_replace_current(tmp_path):
    cfg = _config(tmp_path)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("backfill")
    writer = StagingWriter(cfg.staging_root)
    path = writer.write_batch("daily_bars", run, "valid", _bars())
    path.write_bytes(b"corrupt")
    result = engine.run_step("compact", DAY, run)
    assert result["status"] == "failed"
    assert result["execution_status"] == "failed"
    assert RevisionStore(cfg.meta_root, cfg.curated_root).current_pointer("daily_bars") is None


def test_published_repair_settles_only_the_days_answered_cleanly(tmp_path):
    cfg = _config(tmp_path)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("backfill")
    earlier = date(2024, 6, 27)
    short = answer_finding("daily_bars", [earlier, DAY], datetime.now(UTC), "partial")
    _lake(cfg)
    record_answers(cfg, "earlier", [short])
    StagingWriter(cfg.staging_root).write_batch("daily_bars", run, "valid", _bars())
    clean = answer_finding("daily_bars", [DAY], datetime.now(UTC), "complete")
    engine.run_step("compact", DAY, run, {"audit_findings": [clean]})
    assert partial_days(cfg, "daily_bars") == {earlier}
    latest = RevisionStore(cfg.meta_root, cfg.curated_root).latest("daily_bars")
    coverage = latest.metadata["coverage"]
    assert coverage["status"] == "partial"
    assert coverage["gaps_source"] == "coverage_ledger"
    assert coverage["gaps"]["counts"]["missing_ranges"] == 1
    assert [r["start"] for r in coverage["gaps"]["sample"]["missing_ranges"]] == [
        earlier.isoformat()
    ]


def test_receipt_bounds_the_gap_index_it_records(tmp_path):
    cfg = _config(tmp_path)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("backfill")
    days = [DAY - timedelta(days=offset) for offset in range(1, 501)]
    _lake(cfg)
    record_answers(
        cfg, "earlier", [answer_finding("daily_bars", days, datetime.now(UTC), "partial")]
    )
    StagingWriter(cfg.staging_root).write_batch("daily_bars", run, "valid", _bars())
    engine.run_step("compact", DAY, run)
    latest = RevisionStore(cfg.meta_root, cfg.curated_root).latest("daily_bars")
    gaps = latest.metadata["coverage"]["gaps"]
    assert gaps["counts"]["missing_ranges"] == 500
    assert len(gaps["sample"]["missing_ranges"]) == 20
    assert gaps["truncated"] is True


def test_source_limited_init_closes_and_reaches_later_phases(tmp_path, monkeypatch):
    cfg = _config(tmp_path)
    cfg.init_phases = ["phase3_index_and_status", "phase5_derive_and_publish"]
    engine = JobEngine(cfg)
    seen = []

    def entry(name):
        def run(*args):
            seen.append(name)
            if name in {"index_bars", "trading_status"}:
                raise SourceUnavailableError("source unavailable")
            if name == "trading_status_derive":
                raise InputUnavailableError("daily_bars absent")
            return {"rows_written": 0}

        return StepEntry(fn=run, group="core")

    monkeypatch.setattr("cnequity.orchestrator.engine.get_step", entry)
    result = engine.run_init_phases(DAY)
    assert "trading_status_derive" in seen
    assert result["status"] == "degraded"
    assert result["execution_status"] == "completed"
    assert result["usable_result"] is False
    assert {item["dataset"] for item in result["fallback"]} == {"index_bars", "trading_status"}
    assert init_run_complete(cfg.init_phases, engine._init_execution_batches(result["run_id"]))
    assert engine.manifest.latest_incomplete_init_run() is None


def test_useful_partial_init_is_terminal_and_reports_degradation(tmp_path, monkeypatch):
    cfg = _config(tmp_path)
    cfg.init_phases = ["phase3_index_and_status", "phase5_derive_and_publish"]
    engine = JobEngine(cfg)

    def entry(name):
        def run(*args):
            if name == "trading_status":
                return {"status": "warning", "rows_written": 1, "coverage_complete": False}
            return {"rows_written": 1}

        return StepEntry(fn=run, group="core")

    monkeypatch.setattr("cnequity.orchestrator.engine.get_step", entry)
    result = engine.run_init_phases(DAY)
    assert result["status"] == "degraded"
    assert result["execution_status"] == "completed"
    assert result["coverage_status"] == "partial"
    assert engine.manifest.latest_incomplete_init_run() is None


def test_status_reports_failed_run_without_failing_the_read(tmp_path):
    cfg = _config(tmp_path)
    run = Manifest(cfg.manifest_path).start_run("backfill")
    Manifest(cfg.manifest_path).finish_run(run, "failed")
    config = tmp_path / "cnequity.toml"
    config.write_text(f'[data]\nroot = "{cfg.data_root.as_posix()}"\n')
    runner = CliRunner()
    result = runner.invoke(cli, ["status", "--json", "--run", "latest", "--config", str(config)])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["status"] == "failed"
    gated = runner.invoke(cli, ["status", "--gate", "--run", "latest", "--config", str(config)])
    assert gated.exit_code == 1, gated.output


def test_single_derive_with_no_input_finishes_with_a_skip_receipt(tmp_path):
    cfg = _config(tmp_path)
    config = tmp_path / "cnequity.toml"
    config.write_text(f'[data]\nroot = "{cfg.data_root.as_posix()}"\n')
    result = CliRunner().invoke(cli, ["derive", "trading_status", "--config", str(config)])
    assert result.exit_code != 0, result.output
    summary = json.loads(result.stdout)
    assert summary["status"] == "degraded"
    assert summary["execution_status"] == "completed"
    assert summary["coverage_status"] == "partial"
    assert summary.get("error_message")
    assert summary["fallback"][0]["retry_command"].startswith("cne derive trading_status")
    receipt = Manifest(cfg.manifest_path).get_dataset_result(
        summary["run_id"], "trading_status_derive", "fetch"
    )
    assert receipt["execution_status"] == "skipped"
    assert receipt["reason_code"] == "input_unavailable"


def _factor_frame():
    return with_provenance(
        pl.DataFrame(
            {
                "symbol": ["600519.SH"],
                "trade_date": [DAY],
                "adjust_type": ["hfq"],
                "factor": [1.0],
            }
        ),
        source="sina",
        data_version="v1",
    )


def _derive_factors(cfg, inputs):
    from cnequity.domain.datasets import DATASETS
    from cnequity.steps.finalize import publish_derived_revision

    label = f"trade_date={DATASETS['adj_factors'].partition_for(DAY)}"
    with DerivedOutput(cfg, "adj_factors", "derive") as output:
        output.write(label, _factor_frame(), "part.parquet")
        return publish_derived_revision(
            cfg, "adj_factors", "derive", DAY, output, input_revisions=inputs
        )


def test_derived_publication_records_partial_input_identity(tmp_path, monkeypatch):
    from cnequity.steps.finalize import capture_derive_inputs

    cfg = _config(tmp_path)
    publish_rows(cfg, "daily_bars", _bars())
    # The planner still owes daily_bars a day, so the input is only partial.
    covered(monkeypatch, "daily_bars", DAY, gaps=[DAY])
    inputs = capture_derive_inputs(cfg, "adj_factors")
    result = _derive_factors(cfg, inputs)
    assert result["coverage_status"] == "partial"
    assert result["publication_status"] == "partial"
    store = RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root)
    assert store.latest("adj_factors").metadata["input_revisions"] == inputs


def test_changed_input_revision_cannot_publish_derived_candidate(tmp_path):
    from cnequity.steps.finalize import capture_derive_inputs

    cfg = _config(tmp_path)
    publish_rows(cfg, "daily_bars", _bars())
    inputs = capture_derive_inputs(cfg, "adj_factors")
    store = RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root)
    publish_rows(cfg, "daily_bars", _bars("000001.SZ"), run_id="new-input")
    with pytest.raises(InputUnavailableError, match="changed during calculation") as raised:
        _derive_factors(cfg, inputs)
    assert store.current_pointer("adj_factors") is None
    # A lost race is retried, unlike an input that is missing outright.
    assert error_kind(raised.value) == "execution_error"
    assert error_kind(InputUnavailableError("no bars")) == "input_unavailable"


def test_storage_failure_stops_later_writes(tmp_path, monkeypatch):
    from cnequity.config.loader import WaveConfig

    cfg = _config(tmp_path)
    engine = JobEngine(cfg)
    seen = []

    def entry(name):
        def run(*args):
            seen.append(name)
            if name == "instruments":
                raise OSError("disk full")
            return {"rows_written": 1}

        return StepEntry(fn=run, group="core")

    monkeypatch.setattr("cnequity.orchestrator.engine.get_step", entry)
    result = engine.run_job(
        "backfill",
        DAY,
        waves=[
            WaveConfig(name="write", parallel=False, steps=["instruments", "trading_calendar"]),
            WaveConfig(name="publish", parallel=False, steps=["compact"]),
        ],
    )
    assert seen == ["instruments"]
    assert result["status"] == "failed"
    assert result["results"][0]["reason_code"] == "storage_failure"


def test_publication_excludes_coverage_only_errors_but_keeps_integrity(tmp_path, monkeypatch):
    from cnequity.quality.publication import _errors

    findings = [
        {"severity": "error", "check": "daily_bars_calendar_missing_day"},
        {"severity": "error", "check": "duplicate_primary_key"},
    ]
    monkeypatch.setattr("cnequity.quality.audit._collect_lake_findings", lambda *a, **kw: findings)
    monkeypatch.setattr("cnequity.quality.audit._profile_adjusted_findings", lambda cfg, rows: rows)
    monkeypatch.setattr("cnequity.quality.source_diff.run_source_diffs", lambda *a, **kw: [])
    assert _errors(_config(tmp_path), DAY) == [findings[1]]


def test_unknown_missing_bar_key_is_not_a_suspension_fact(tmp_path):
    from cnequity.derive.trading_status_history import _suspended_pairs, derive_suspension_history

    cfg = _config(tmp_path)
    days = [date(2024, 6, d) for d in (26, 27, 28)]
    _lake(cfg)
    for dataset in ("daily_bars", "instruments", "trading_calendar"):
        (cfg.curated_root / dataset).mkdir(parents=True)
    bars = pl.concat(
        [_bars(symbol, day) for symbol in ("600519.SH", "000001.SZ") for day in (days[0], days[-1])]
    )
    bars.write_parquet(cfg.curated_root / "daily_bars" / "part.parquet")
    pl.DataFrame({"trade_date": days, "is_trading": [True] * 3}).write_parquet(
        cfg.curated_root / "trading_calendar" / "part.parquet"
    )
    pl.DataFrame(
        {
            "symbol": ["600519.SH", "000001.SZ"],
            "name": ["贵州茅台", "平安银行"],
            "list_date": [date(2010, 1, 1)] * 2,
            "delist_date": [None] * 2,
        },
        schema_overrides={"delist_date": pl.Date},
    ).write_parquet(cfg.curated_root / "instruments" / "part.parquet")
    publish_folders(cfg, "daily_bars", "instruments", "trading_calendar")
    # The source answered 000001.SZ empty that day; no fetch answered 600519.SH.
    record_cell_answers(cfg, "daily_bars", [(days[1].isoformat(), "000001.SZ")], run="fetch")
    assert _suspended_pairs(cfg).rows() == [("000001.SZ", days[1])]
    with pytest.raises(InputUnavailableError, match="no daily bars in the requested window"):
        derive_suspension_history(cfg, "derive", start=days[1], end=days[1])


def test_share_structure_change_blocks_adj_factors_publication(tmp_path):
    """The share-reform step reads share_structure, so publication must pin it."""
    from cnequity.steps.finalize import capture_derive_inputs

    cfg = _config(tmp_path)

    def shares(value: float) -> pl.DataFrame:
        return pl.DataFrame(
            {"symbol": ["600000.SH"], "change_date": [DAY], "float_a_shares": [value]}
        )

    publish_rows(cfg, "share_structure", shares(1.0))
    inputs = capture_derive_inputs(cfg, "adj_factors")
    assert "share_structure" in inputs
    publish_rows(cfg, "share_structure", shares(2.0), run_id="new-input")
    with pytest.raises(InputUnavailableError, match="share_structure changed"):
        _derive_factors(cfg, inputs)
    store = RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root)
    assert store.current_pointer("adj_factors") is None


def test_derive_publication_pins_the_inputs_each_derive_reads():
    """Publication guards must use the derive's own input list, not a copy."""
    from cnequity.derive import adj_factors, minute_resample, option_greeks
    from cnequity.domain.datasets import RESAMPLED_MINUTE_DATASETS
    from cnequity.steps.finalize import DERIVE_INPUTS

    assert DERIVE_INPUTS["adj_factors"] is adj_factors.INPUTS
    assert DERIVE_INPUTS["option_greeks"] is option_greeks.INPUTS
    for name in RESAMPLED_MINUTE_DATASETS:
        assert DERIVE_INPUTS[name] is minute_resample.INPUTS


def test_factor_append_separates_historical_bar_debt_from_active_gaps(tmp_path, monkeypatch):
    from cnequity.derive.adj_factors import AdjFactorsResult
    from cnequity.quality import planned_coverage
    from cnequity.steps.finalize import capture_derive_inputs, scope_factor_inputs
    from cnequity.storage.coverage import GAP_SAMPLE_LIMIT

    cfg = _config(tmp_path)
    _lake(cfg)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("daily:core")
    earlier = DAY - timedelta(days=100)
    days = {earlier - timedelta(days=i) for i in range(GAP_SAMPLE_LIMIT + 1)}
    planned_coverage.record_cell_answers(
        cfg,
        "daily_bars",
        [(d.isoformat(), "600000.SH") for d in days],
        run="prior",
        outcome="partial",
    )
    StagingWriter(cfg.staging_root).write_batch("daily_bars", run, "valid", _bars())
    engine.run_step("compact", DAY, run, {})
    store = RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root)
    coverage = store.latest("daily_bars").metadata["coverage"]
    assert coverage["status"] == "partial"
    assert coverage["gaps"]["truncated"]
    assert coverage["ledger_only_through"] == str(earlier)
    covered(monkeypatch, "corporate_actions", DAY)
    for mark, history, expected in [
        (None, (), "partial"),
        (earlier, (), "partial"),
        (DAY, ("600000.SH",), "partial"),
        (DAY, ("600519.SH",), "unknown"),
    ]:
        inputs = capture_derive_inputs(cfg, "adj_factors", trade_date=DAY)
        result = AdjFactorsResult(1, 1, [], [], watermark=mark, history_symbols=frozenset(history))
        scope_factor_inputs(cfg, inputs, result, DAY)
        assert inputs["daily_bars"]["coverage_status"] == expected
    receipt = _derive_factors(cfg, inputs)
    assert receipt["publication_status"] == "published"
    assert (
        store.latest("adj_factors").metadata["input_revisions"]["daily_bars"][
            "revision_coverage_status"
        ]
        == "partial"
    )
    assert planned_coverage.partial_days(cfg, "daily_bars") == days

    monkeypatch.setattr(
        planned_coverage,
        "gap_keys",
        lambda _cfg, name, day: [("920001.BJ", day)] if name == "daily_bars" else [],
    )
    active = capture_derive_inputs(cfg, "adj_factors", trade_date=DAY)
    scope_factor_inputs(cfg, active, result, DAY)
    assert active["daily_bars"]["coverage_status"] == "partial"
    assert active["daily_bars"]["missing_keys"] == 1
    assert active["daily_bars"]["sample_keys"] == [{"symbol": "920001.BJ", "trade_date": str(DAY)}]


def test_current_partial_batch_is_not_excused_by_old_daily_bar_debt(tmp_path):
    from cnequity.quality.planned_coverage import record_cell_answers

    cfg = _config(tmp_path)
    _lake(cfg)
    engine = JobEngine(cfg)
    run = engine.manifest.start_run("daily:core")
    record_cell_answers(
        cfg, "daily_bars", [("2001-01-03", "600000.SH")], run="past", outcome="partial"
    )
    engine.manifest.record_dataset_result(run, "daily_bars", "fetch", "degraded")
    StagingWriter(cfg.staging_root).write_batch("daily_bars", run, "valid", _bars())
    engine.run_step("compact", DAY, run, {})
    coverage = (
        RevisionStore(cfg.meta_root, cfg.curated_root).latest("daily_bars").metadata["coverage"]
    )
    assert coverage["status"] == "partial" and "ledger_only_through" not in coverage
