"""Snapshots of a session: fetched first, asked again until the next open, then recorded lost."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from cnequity.cli import run_cmds
from cnequity.config.loader import ScheduleGroup
from cnequity.ops import scheduled
from cnequity.orchestrator.manifest import Manifest
from cnequity.orchestrator.run_window import (
    STALE_RETRY_AFTER,
    is_done,
    job_attempts,
    mark_done,
    record_attempt,
)
from cnequity.quality.planned_coverage import lost_ranges
from cnequity.services import same_day

# Wednesday to Friday; Friday's page is live until Monday 09:15 Beijing.
FIRST, SECOND, THIRD = date(2026, 7, 29), date(2026, 7, 30), date(2026, 7, 31)
EVENING = datetime(2026, 7, 31, 13, 30, tzinfo=timezone.utc)


def _publish(config, dataset: str, *days: date) -> None:
    from tests.catalog_seed import publish_rows

    frame = pl.DataFrame({"trade_date": list(days)}).with_columns(
        symbol=pl.lit("600519.SH"),
        source=pl.lit("eastmoney"),
        data_version=pl.lit("v1"),
        fetched_at=pl.lit(datetime(2026, 7, 31, 12, tzinfo=timezone.utc)),
    )
    publish_rows(config, dataset, frame, run_id=f"seed-{dataset}-{days[-1]}")


def _receipt(config, dataset: str, day: date, status: str, reason: str | None = None) -> None:
    manifest = Manifest(config.manifest_path)
    run_id = manifest.start_run("daily:research", metadata={"trade_date": day.isoformat()})
    manifest.record_dataset_result(run_id, dataset, "fetch", status, reason_code=reason)
    manifest.finish_run(run_id, "success" if status == "success" else "failed")


@pytest.fixture
def lake(config):
    config.best_effort_enabled = frozenset({"hot_rank"})
    config.schedule_groups = {
        "core": ScheduleGroup(steps=["instruments", "daily_bars", "compact"]),
        "capital": ScheduleGroup(steps=["valuation_metrics", "margin_trading", "compact"]),
        "research": ScheduleGroup(steps=["hot_rank", "compact"]),
    }
    return config


def test_a_snapshot_one_session_behind_is_caught_up(lake):
    """The one day of tolerance used to hide the only day a retry could still get."""
    _publish(lake, "hot_rank", FIRST, SECOND)
    _publish(lake, "daily_bars", SECOND)
    plan = [item["dataset"] for item in run_cmds.stale_fetch_plan(lake, THIRD)]
    assert "hot_rank" in plan
    assert "daily_bars" not in plan
    assert same_day.missing(lake, THIRD) == ["hot_rank"]
    assert same_day.missing(lake, THIRD, ["capital"]) == []
    _publish(lake, "hot_rank", THIRD)
    assert same_day.missing(lake, THIRD) == []


def test_an_ended_or_unscheduled_snapshot_is_not_missing(lake):
    _publish(lake, "hot_rank", FIRST)
    lake.history_until = {"hot_rank": FIRST}
    assert same_day.missing(lake, THIRD) == []
    lake.history_until = {}
    lake.schedule_groups.pop("research")
    assert same_day.missing(lake, THIRD) == []


def test_the_timer_asks_again_every_half_hour_until_nothing_is_missing(lake, monkeypatch):
    left = [["hot_rank"], []]
    monkeypatch.setattr(same_day, "missing", lambda *_args: left.pop(0))
    monkeypatch.setattr("cnequity.sources.network.offline", lambda: False)

    def params(now):
        return scheduled._catch_up_params(lake, {}, THIRD, now, {"status": "idle"})

    # The first start takes the whole plan, weekly groups that missed their run included.
    assert params(EVENING) == {"snapshots_only": True}
    record_attempt(lake.meta_root, "stale", THIRD, EVENING)
    assert params(EVENING + timedelta(minutes=10)) is None
    later = EVENING + STALE_RETRY_AFTER
    assert params(later) == {"snapshots_only": True, "datasets": ["hot_rank"]}
    assert not is_done(lake.meta_root, "stale", THIRD)
    record_attempt(lake.meta_root, "stale", THIRD, later)
    assert params(later + STALE_RETRY_AFTER) is None
    assert is_done(lake.meta_root, "stale", THIRD)


def test_a_claimed_catch_up_is_counted_not_finished(lake, monkeypatch):
    monkeypatch.setattr(scheduled, "settings", lambda _config: {"stale": True})
    monkeypatch.setattr(scheduled, "pending_session", lambda *_args: THIRD)
    job = {"job": "stale", "session": THIRD.isoformat()}
    scheduled.claim_session(lake, job)
    assert len(job_attempts(lake.meta_root, "stale", THIRD)) == 1
    assert not is_done(lake.meta_root, "stale", THIRD, lake)
    # A second child queued by a racing check does not fetch the same thing again.
    with pytest.raises(scheduled.OpsError):
        scheduled.claim_session(lake, job)
    mark_done(lake.meta_root, "stale", THIRD)
    assert is_done(lake.meta_root, "stale", THIRD, lake)


def test_a_session_past_its_window_is_recorded_lost_once_with_the_reason(lake):
    _publish(lake, "hot_rank", FIRST, THIRD)
    _publish(lake, "valuation_metrics", FIRST, THIRD)
    _receipt(lake, "hot_rank", SECOND, "failed", "source_transient")
    monday = date(2026, 8, 3)
    after_open = datetime(2026, 8, 3, 9, 30, tzinfo=timezone.utc)
    assert same_day.record_lost(lake, monday, now=after_open) == {"hot_rank": [SECOND]}
    (entry,) = lost_ranges(lake)["hot_rank"]
    assert entry["first"] == entry["last"] == SECOND.isoformat()
    assert "last fetch: source_transient" in entry["reason"]
    # Valuations have a dated source: the planner still owes that day.
    assert "valuation_metrics" not in lost_ranges(lake)
    assert same_day.record_lost(lake, monday, now=after_open) == {}


def test_a_session_still_within_reach_is_not_lost(lake):
    _publish(lake, "hot_rank", FIRST, SECOND)
    monday = date(2026, 8, 3)
    before_open = datetime(2026, 8, 3, 1, 0, tzinfo=timezone.utc)  # 09:00 Beijing
    assert same_day.record_lost(lake, monday, now=before_open) == {}
    after_open = before_open + timedelta(minutes=20)
    assert same_day.record_lost(lake, monday, now=after_open) == {"hot_rank": [THIRD]}


def test_a_fetched_but_unpublished_session_is_not_called_lost(lake):
    """A run that died before publishing left the answer in the raw archive."""
    _publish(lake, "hot_rank", FIRST, THIRD)
    _receipt(lake, "hot_rank", SECOND, "success")
    _receipt(lake, "hot_rank", SECOND, "failed", "source_transient")
    now = datetime(2026, 8, 3, 9, 30, tzinfo=timezone.utc)
    assert same_day.record_lost(lake, date(2026, 8, 3), now=now) == {}


class _Engine:
    def __init__(self, failed=(), crash=()):
        self.failed, self.crash, self.jobs = set(failed), set(crash), []

    def run_job(self, name, *, trade_date, waves, **_kwargs):
        steps = [step for wave in waves for step in wave.steps]
        self.jobs.append((name, steps))
        if name in self.crash:
            raise RuntimeError("boom")
        rows = [
            {"step": step, "status": "failed" if step in self.failed else "success"}
            for step in steps
        ]
        bad = any(row["status"] == "failed" for row in rows)
        # What fails once answers when asked again.
        self.failed.clear()
        return {"run_id": name, "status": "failed" if bad else "success", "results": rows}


def _run(lake, engine, monkeypatch):
    monkeypatch.setattr(run_cmds, "_retry_owed_bars", lambda *_args: None)
    monkeypatch.setattr(run_cmds, "attach_revision_retention", lambda *_args: None)
    run_cmds._run_all_groups(lake, engine, THIRD, backfill=False, repairs=[])
    return engine.jobs


def test_snapshots_no_source_replays_run_before_core_and_once(lake, monkeypatch, capsys):
    jobs = _run(lake, _Engine(), monkeypatch)
    assert jobs == [
        ("daily:snapshots", ["hot_rank", "compact"]),
        ("daily:core", ["instruments", "daily_bars", "compact"]),
        # Its dated history makes a late valuation repairable, and it needs today's instruments.
        ("daily:capital", ["valuation_metrics", "margin_trading", "compact"]),
        ("daily:research", ["compact"]),
    ]


@pytest.mark.parametrize(
    "engine",
    [_Engine(failed={"hot_rank"}), _Engine(failed={"compact"}), _Engine(crash={"daily:snapshots"})],
    ids=["step-failed", "not-published", "job-crashed"],
)
def test_what_the_first_job_missed_is_tried_again_in_its_group(lake, monkeypatch, engine, capsys):
    jobs = dict(_run(lake, engine, monkeypatch))
    assert jobs["daily:research"] == ["hot_rank", "compact"]
    assert "daily:core" in jobs


def test_an_unreadable_ledger_does_not_stop_the_day(lake, monkeypatch, capsys):
    def broken(*_args):
        raise OSError("catalog busy")

    monkeypatch.setattr(same_day, "record_lost", broken)
    assert ("daily:core", ["instruments", "daily_bars", "compact"]) in _run(
        lake, _Engine(), monkeypatch
    )
