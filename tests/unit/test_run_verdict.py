"""How a run ended is one thing; what earlier days still owe is another."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from cnequity.config import Config
from cnequity.orchestrator.manifest import Manifest
from cnequity.orchestrator.verdict import RunState, run_verdict
from cnequity.services.today import open_shortfalls

NO_DNS = "vendor page 102: OSError: ConnectError: [Errno 8] nodename nor servname provided"


def _row(dataset, status="success", reason=None, **over):
    return {
        "dataset": dataset,
        "stage": "fetch",
        "status": status,
        "execution_status": "completed",
        "reason_code": reason,
        "error_code": None,
        "error_message": None,
        "usable_result": 1,
        "rows_written": 10,
        **over,
    }


def _verdict(*rows, job="daily:core", **ending):
    return run_verdict(rows, run_id="r1", job_name=job, **ending)


def test_a_research_derive_waiting_for_its_input_does_not_fail_the_day():
    # Init does not fetch industry_members. The first daily still runs
    # derive_industry_index, which skips until the fundamentals group lands.
    verdict = _verdict(
        _row("daily_bars"),
        _row(
            "industry_index",
            "skipped",
            "input_unavailable",
            criticality="research",
            usable_result=0,
            rows_written=0,
            error_message="missing committed input: industry_members",
        ),
        status="degraded",
    )
    assert verdict.state is RunState.OK
    assert verdict.causes == ()
    assert [item.dataset for item in verdict.notes] == ["industry_index"]


def test_a_core_step_waiting_for_its_input_still_fails_the_day():
    verdict = _verdict(
        _row(
            "daily_bars",
            "skipped",
            "input_unavailable",
            criticality="core",
            usable_result=0,
            rows_written=0,
        )
    )
    assert verdict.state is RunState.FAILED
    assert verdict.causes[0].dataset == "daily_bars"


def test_a_day_delivered_over_older_gaps_is_ok():
    # 2026-12-23: every row of the day arrived, and the run read as degraded.
    verdict = _verdict(
        _row("trading_status"),
        _row("daily_bars", "degraded", "source_scope_incomplete"),
        _row("compact", "degraded", "source_scope_incomplete", stage="compact"),
        _row("adj_factors", "degraded", "coverage_limited", stage="derive"),
        status="degraded",
    )
    assert verdict.state is RunState.OK
    assert [item.dataset for item in verdict.notes] == ["daily_bars", "compact", "adj_factors"]
    assert verdict.next_command is None


def test_a_machine_that_lost_its_network_is_offline_not_failed():
    lost = _row(
        "fund_flow_ths",
        "failed",
        "execution_error",
        execution_status="failed",
        error_message=NO_DNS,
        usable_result=0,
        rows_written=0,
    )
    verdict = _verdict(lost, _row("margin_trading"), job="daily:capital", status="failed")
    assert verdict.state is RunState.OFFLINE
    assert verdict.next_command == "cne sync"

    refused = _row("hot_rank", "failed", "source_transient", usable_result=0, rows_written=0)
    assert _verdict(lost, refused).state is RunState.FAILED


@pytest.mark.parametrize(
    "row",
    [
        _row("a", "failed", "source_unavailable", usable_result=0, rows_written=0),
        _row("a", "failed", execution_status="failed"),
        _row("a", "degraded", "gap_over_tolerance"),
        _row("a", "degraded", "publish_incomplete"),
        _row("a", "degraded", usable_result=0, rows_written=0),
        _row("a", "degraded", "coverage_limited", error_code="partial_fetch"),
        _row("a", "blocked"),
        _row("a", "skipped", "input_unavailable"),
    ],
)
def test_whatever_is_not_ok_says_why_and_what_next(row):
    verdict = _verdict(row)
    assert not verdict.ok
    assert all(item.reason for item in verdict.causes)
    assert verdict.next_command
    assert verdict.summary()


def test_a_run_that_died_without_receipts_still_has_a_reason():
    verdict = _verdict(status="failed")
    assert (verdict.state, verdict.causes[0].reason) == (RunState.FAILED, "execution_error")


def _finished(manifest, job, rows, status="degraded", day="2026-12-23"):
    run_id = manifest.start_run(job, {"trade_date": day})
    for dataset, word, reason, rows_written in rows:
        manifest.record_dataset_result(
            run_id, dataset, "fetch", word, reason_code=reason, rows_written=rows_written
        )
    manifest.finish_run(run_id, status)
    return run_id


def test_only_a_scheduled_run_stores_success_over_older_gaps(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    gap = [("daily_bars", "degraded", "source_scope_incomplete", 5)]
    daily = _finished(manifest, "daily:core", gap)
    backfill = _finished(manifest, "backfill", gap)
    assert manifest.get_run(daily)["status"] == "success"
    assert manifest.get_run(daily)["coverage_status"] == "partial"
    # The backfill's resume logic reads the word; the verdict is the same.
    assert manifest.get_run(backfill)["status"] == "degraded"
    assert manifest.run_summary(backfill)["run_state"] == "ok"


def test_a_daily_that_skipped_a_research_derive_stores_success(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run_id = manifest.start_run("daily", {"trade_date": "2026-12-25"})
    manifest.record_dataset_result(
        run_id, "daily_bars", "fetch", "success", criticality="core", rows_written=10
    )
    manifest.record_dataset_result(
        run_id,
        "industry_index",
        "derive",
        "skipped",
        criticality="research",
        reason_code="input_unavailable",
        error_message="missing committed input: industry_members",
        rows_written=0,
    )
    manifest.finish_run(run_id, "degraded")
    run = manifest.get_run(run_id)
    assert run["status"] == "success"
    assert manifest.run_summary(run_id)["run_state"] == "ok"


def test_a_run_that_missed_something_stores_its_reason(tmp_path):
    manifest = Manifest(tmp_path / "manifest.db")
    run_id = _finished(manifest, "daily:research", [("hot_rank", "failed", "source_transient", 0)])
    run = manifest.get_run(run_id)
    assert (run["status"], run["reason_code"]) == ("degraded", "source_transient")
    assert run["error_message"] == "hot_rank: source_transient"


def test_a_later_catch_up_settles_what_the_evening_missed(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    manifest = Manifest(cfg.manifest_path)
    refused = ("failed", "source_unavailable", 0)
    _finished(manifest, "daily:research", [("hot_rank", *refused), ("etf_profiles", *refused)])
    _finished(manifest, "daily:stale", [("hot_rank", "success", None, 100)], "success")
    missing = open_shortfalls(cfg, date(2026, 12, 23), now=datetime.now(UTC))
    assert [(item["dataset"], item["reason"]) for item in missing] == [
        ("etf_profiles", "source_unavailable")
    ]


def test_debts_are_sorted_by_what_can_be_done_about_them(tmp_path, monkeypatch):
    import contextlib
    from types import SimpleNamespace

    import polars as pl

    from cnequity.services import debts as module

    day = date(2026, 12, 22)
    cells = pl.DataFrame({"period": [day, day], "state": ["gap", "answered"]})
    partial = {"dataset": ["margin_trading"] * 2, "outcome": ["partial"] * 2}
    lost = {
        "dataset": ["news_headlines"],
        "cells": [5],
        "first": ["2026-11-05"],
        "reason": ["403 since then"],
    }
    monkeypatch.setattr("cnequity.orchestrator.run_window.current_anchor", lambda cfg: day)
    monkeypatch.setattr("cnequity.orchestrator.upkeep.scheduled_outputs", lambda cfg: set())
    monkeypatch.setattr(
        "cnequity.orchestrator.upkeep.kept_current", lambda cfg, name, **_: name == "margin_trading"
    )
    monkeypatch.setattr(
        "cnequity.query.parquet_scan.has_dataset",
        lambda cfg, name: name in {"margin_trading", "northbound_flows"},
    )
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.ledger", lambda cfg: contextlib.nullcontext()
    )
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.planned",
        lambda *a: {"margin_trading": SimpleNamespace(cells=cells)},
    )
    # The 22nd is already owed; only the 21st is short without being asked again.
    monkeypatch.setattr(
        "equitylake_core.coverage.attempted",
        lambda catalog: pl.DataFrame({**partial, "period": [day, date(2026, 12, 21)]}),
    )
    monkeypatch.setattr("equitylake_core.coverage.lost_summary", lambda catalog: pl.DataFrame(lost))

    found = module.debts(Config(data_root=tmp_path / "data"))

    assert [(d.dataset, d.kind, d.cells, d.earliest) for d in found] == [
        ("margin_trading", "fillable", 1, "2026-12-22"),
        ("margin_trading", "unverified", 1, "2026-12-21"),
        ("news_headlines", "lost", 5, "2026-11-05"),
        ("northbound_flows", "retired", 0, "2024-08-16"),
    ]
    assert found[0].command == "cne sync --datasets margin_trading --start 2026-12-22"
    # `undated` needs a lake: test_read_cache.py has it.
    assert {d.kind for d in found} == set(module.KINDS) - {"undated"}


def test_the_first_screen_says_how_far_what_missed_and_what_to_do():
    from cnequity.cli.quality_cmds import _today_lines

    quiet = {
        "last_trading_day": "2026-12-23",
        "core_through": "2026-12-23",
        "core_stale": [],
        "missing": [],
        "debts": [],
        "next_commands": [],
    }
    assert _today_lines(quiet) == [
        "Core data: up to date through 2026-12-23",
        "Latest update: everything due was fetched",
        "To do: nothing",
        "",
    ]
    offline = {"dataset": "fund_flow_ths", "state": "offline", "reason": "offline"}
    busy = "\n".join(
        _today_lines(
            quiet
            | {
                "core_through": "2026-12-22",
                "core_stale": ["daily_bars"],
                "missing": [offline],
                "next_commands": ["cne sync"],
            }
        )
    )
    assert "through 2026-12-22, behind 2026-12-23: daily_bars" in busy
    assert "1 not fetched: fund_flow_ths (this machine was offline)" in busy
    assert "To do: `cne sync`" in busy


@pytest.mark.parametrize(
    ("args", "core_only"),
    [([], True), (["--groups", "capital"], False), (["--all-datasets"], False)],
)
def test_the_gate_judges_core_unless_told_whom_to_judge(tmp_path, monkeypatch, args, core_only):
    from click.testing import CliRunner

    from cnequity.cli.main import cli

    asked = {}

    def readiness(cfg, **kwargs):
        asked.update(kwargs)
        raise SystemExit(0)

    monkeypatch.setattr("cnequity.services.readiness.readiness", readiness)
    path = tmp_path / "c.toml"
    path.write_text(f'extends = "builtin"\n[data]\nroot = "{(tmp_path / "data").as_posix()}"\n')
    CliRunner().invoke(cli, ["status", "--datasets", "--gate", *args, "--config", str(path)])
    assert asked["core_only"] is core_only


def test_maintenance_that_stopped_early_is_reported_until_one_finishes(tmp_path):
    from cnequity.cli.quality_cmds import _today_lines
    from cnequity.config import Config
    from cnequity.services.today import unfinished_maintenance
    from equitylake_core.app.jobs import Jobs, JobState

    cfg = Config(data_root=tmp_path / "lake")
    assert unfinished_maintenance(cfg) is None
    cfg.manifest_path.parent.mkdir(parents=True)
    jobs = Jobs(cfg.manifest_path)

    def run(state, *extra, message=None):
        job = jobs.submit("command", {"argv": ["run", "maintain", *extra]})
        assert jobs.claim(job.job_id)
        jobs.report(job.job_id, {"state": state, "message": message})
        jobs.close(job.job_id, JobState.DONE, exit_code=0)

    run("findings")  # it ran to the end and found problems
    assert unfinished_maintenance(cfg) is None
    run("interrupted")
    run("interrupted", message="out of memory")
    run("complete", "--full-audit-only")
    found = unfinished_maintenance(cfg)
    assert (found["count"], found["message"]) == (2, "out of memory")
    screen = {
        "core_through": "2026-12-31",
        "last_trading_day": "2026-12-31",
        "core_stale": [],
        "missing": [],
        "maintenance": found,
        "debts": [],
        "next_commands": ["cne run maintain"],
    }
    text = "\n".join(_today_lines(screen))
    assert "2" in text and "out of memory" in text and "`cne run maintain`" in text
    run("complete")
    assert unfinished_maintenance(cfg) is None
