"""`cne schedule`, `cne run maintain` and the metadata backup they rely on."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import tarfile
import time
from contextlib import closing
from datetime import date, datetime, timezone

import pytest
from click.testing import CliRunner
from test_serve_schedule import FakeBackend

from cnequity.cli.main import cli
from cnequity.config import load_config
from cnequity.orchestrator.run_window import mark_done, pending_session
from cnequity.serve.ops.records import atomic_write
from cnequity.serve.ops.scheduler import settings, state_dir
from cnequity.storage.meta_backup import backup_meta, backup_raw, rotate


def _meta(tmp_path):
    meta = tmp_path / "meta"
    (meta / "state").mkdir(parents=True)
    (meta / "state" / "x.json").write_text("{}", encoding="utf-8")
    (meta / "revisions" / "daily_bars").mkdir(parents=True)
    (meta / "revisions" / "daily_bars" / "receipt.json").write_text("{}", encoding="utf-8")
    (meta / "revisions" / "data" / "gen1").mkdir(parents=True)
    (meta / "revisions" / "data" / "gen1" / "big.parquet").write_bytes(b"x" * 10)
    with closing(sqlite3.connect(meta / "manifest.db")) as conn:
        conn.execute("CREATE TABLE t (v)")
        conn.execute("INSERT INTO t VALUES (1)")
        conn.commit()
    return meta


def test_backup_keeps_receipts_and_a_readable_manifest_but_not_generations(tmp_path):
    result = backup_meta(_meta(tmp_path), tmp_path / "backups")

    with tarfile.open(result.archive) as tar:
        names = set(tar.getnames())
        tar.extract("manifest.db", tmp_path / "out", filter="data")
    assert "revisions/daily_bars/receipt.json" in names
    assert "state/x.json" in names
    assert not any(name.startswith("revisions/data") for name in names)
    with closing(sqlite3.connect(tmp_path / "out" / "manifest.db")) as conn:
        assert conn.execute("SELECT v FROM t").fetchall() == [(1,)]
    assert not list((tmp_path / "backups").glob(".*partial"))


def test_backup_carries_the_lake_catalog_including_what_is_still_in_its_wal(tmp_path):
    catalog = tmp_path / "lake" / "catalog.sqlite"
    catalog.parent.mkdir()
    with closing(sqlite3.connect(catalog)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE _revisions (revision_id TEXT)")
        writer.execute("INSERT INTO _revisions VALUES ('r1')")
        writer.commit()
        # The writer stays open: the row is in the WAL, not yet in the file.
        assert (tmp_path / "lake" / "catalog.sqlite-wal").stat().st_size > 0
        result = backup_meta(_meta(tmp_path), tmp_path / "backups", catalog=catalog)

    with tarfile.open(result.archive) as tar:
        tar.extract("lake/catalog.sqlite", tmp_path / "out", filter="data")
    with closing(sqlite3.connect(tmp_path / "out" / "lake" / "catalog.sqlite")) as copy:
        assert copy.execute("SELECT revision_id FROM _revisions").fetchall() == [("r1",)]


def test_backup_of_a_lake_without_a_catalog_has_none(tmp_path):
    result = backup_meta(
        _meta(tmp_path), tmp_path / "backups", catalog=tmp_path / "lake" / "catalog.sqlite"
    )
    with tarfile.open(result.archive) as tar:
        assert not any(name.startswith("lake/") for name in tar.getnames())


def test_backup_includes_migrated_records_without_scheduler_runtime_files(tmp_path):
    meta = tmp_path / "meta"
    records = {
        "lake.json",
        "storage.json",
        "checkpoints/sector_bars_backfill.json",
        "decisions/adj_factors.json",
        "scheduler/markers/daily-2026-09-24.done",
        "scheduler/web/settings.json",
        "scheduler/web/events_schedules_last.json",
    }
    runtime = {
        "scheduler/web/tick.lock",
        "scheduler/web/timer.out.log",
    }
    for name in records | runtime:
        path = meta / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")

    result = backup_meta(meta, tmp_path / "backups")
    with tarfile.open(result.archive) as tar:
        names = set(tar.getnames())
    assert records <= names
    assert runtime.isdisjoint(names)


def _raw_day(meta, dataset, day, *files):
    folder = meta / "raw" / dataset / "source=s" / f"captured_date={day}"
    folder.mkdir(parents=True)
    for name in files:
        (folder / name).write_bytes(name.encode())
    return folder


def test_raw_backup_copies_each_finished_capture_day_once(tmp_path):
    meta = tmp_path / "meta"
    _raw_day(meta, "news", "2026-12-01", "a.json", "a.gz")
    _raw_day(meta, "news", "2026-12-10", "b.json", "b.gz")
    _raw_day(meta, "news", "2026-12-11", "c.json")  # may still be written at midnight
    backups = tmp_path / "backups"

    first = backup_raw(meta, backups, today=date(2026, 12, 12))
    archive = backups / "raw" / "news" / "source=s" / "captured_date=2026-12-01.tar"
    assert [p.name for p in first.written] == [
        "captured_date=2026-12-01.tar",
        "captured_date=2026-12-10.tar",
    ]
    assert first.kept == 2
    with tarfile.open(archive) as tar:
        assert sorted(tar.getnames()) == [
            "raw/news/source=s/captured_date=2026-12-01",
            "raw/news/source=s/captured_date=2026-12-01/a.gz",
            "raw/news/source=s/captured_date=2026-12-01/a.json",
        ]

    # Packing rewrites a day's loose files; the copy already taken stays as it was.
    for loose in (meta / "raw" / "news" / "source=s" / "captured_date=2026-12-01").iterdir():
        loose.unlink()
    (meta / "raw" / "news" / "source=s" / "captured_date=2026-12-01" / "pack.parquet").write_bytes(
        b"p"
    )
    mtime = archive.stat().st_mtime_ns
    second = backup_raw(meta, backups, today=date(2026, 12, 13))
    assert [p.name for p in second.written] == ["captured_date=2026-12-11.tar"]
    assert second.kept == 3
    assert archive.stat().st_mtime_ns == mtime

    # A day lost from the lake is still in the backup, and restores in place.
    import shutil

    shutil.rmtree(meta / "raw" / "news" / "source=s" / "captured_date=2026-12-10")
    assert backup_raw(meta, backups, today=date(2026, 12, 14)).kept == 3
    with tarfile.open(
        backups / "raw" / "news" / "source=s" / "captured_date=2026-12-10.tar"
    ) as tar:
        tar.extractall(meta, filter="data")
    assert (
        meta / "raw" / "news" / "source=s" / "captured_date=2026-12-10" / "b.gz"
    ).read_bytes() == b"b.gz"


def test_raw_backup_waits_while_packing_holds_the_lock(tmp_path):
    from equitylake_core.lock import LockLevel, exclusive_lock

    meta = tmp_path / "meta"
    _raw_day(meta, "news", "2026-12-01", "a.json")
    with exclusive_lock(meta / "locks" / "raw-pack.lock", level=LockLevel.JOB):
        result = backup_raw(meta, tmp_path / "backups", today=date(2026, 12, 12))
    assert result.busy and not result.written
    assert backup_raw(meta, tmp_path / "backups", today=date(2026, 12, 12)).kept == 1


def test_backup_refuses_a_missing_or_empty_meta(tmp_path):
    with pytest.raises(FileNotFoundError):
        backup_meta(tmp_path / "nope", tmp_path / "b")
    (tmp_path / "empty").mkdir()
    with pytest.raises(ValueError, match="nothing to back up"):
        backup_meta(tmp_path / "empty", tmp_path / "b")


def test_rotation_applies_age_and_count(tmp_path):
    folder = tmp_path / "b"
    folder.mkdir()
    now = time.time()
    for index in range(5):
        path = folder / f"meta-2026010{index}-000000.tar.gz"
        path.write_bytes(b"")
        os.utime(path, (now - index * 86400, now - index * 86400))
    removed = rotate(folder, retention_days=3, retention_count=2)
    assert sorted(p.name for p in folder.iterdir()) == [
        "meta-20260100-000000.tar.gz",
        "meta-20260101-000000.tar.gz",
    ]
    assert len(removed) == 3


def test_maintain_is_due_only_after_the_days_run(config):
    now = datetime(2026, 9, 30, 14, tzinfo=timezone.utc)  # 22:00 Beijing, a session
    session = date(2026, 9, 30)
    assert pending_session(config, "maintain", now) is None
    mark_done(config.meta_root, "daily", session)
    assert pending_session(config, "maintain", now) == session
    mark_done(config.meta_root, "maintain", session)
    assert pending_session(config, "maintain", now) is None


@pytest.fixture
def maintain_env(config, monkeypatch):
    calls: list[list[str]] = []
    failing: set[str] = set()

    class Done:
        def __init__(self, code):
            self.returncode = code

    real_run = subprocess.run

    def run(argv, **kwargs):
        # Only maintain's own `cne` children are faked; the patch is global, so
        # the catalog's SQLite child must still run when the ledger opens it.
        if "cnequity" not in argv:
            return real_run(argv, **kwargs)
        args = argv[argv.index("cnequity") + 1 :]
        calls.append(args)
        return Done(1 if args[0] in failing or " ".join(args[:2]) in failing else 0)

    monkeypatch.setattr("cnequity.cli.schedule_cmds.subprocess.run", run)
    (config.meta_root / "state").mkdir(parents=True, exist_ok=True)
    (config.meta_root / "state" / "a.json").write_text("{}", encoding="utf-8")
    return config, calls, failing


def _maintain(config, *extra):
    return CliRunner().invoke(cli, ["run", "maintain", "--config", str(config.config_path), *extra])


def test_reviewed_batches_are_independent_and_precede_gap_retries(maintain_env, monkeypatch):
    seen = []

    def review(cfg, today, *, kind, apply):
        assert apply
        seen.append(kind)
        if kind == "coverage":
            raise ValueError("review changed")
        if kind == "fund_closing":
            raise ValueError("closing evidence changed")
        return {"applied": True, "rows": 1}

    def outstanding(cfg):
        seen.append("plan")
        return []

    monkeypatch.setattr("cnequity.storage.repairs.reviewed.run_reviewed", review)
    monkeypatch.setattr("cnequity.cli.schedule_cmds._owed_datasets", outstanding)
    result = _maintain(maintain_env[0])
    assert result.exit_code == 0, result.output
    assert seen == [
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
        "lot_history",
        "lot_inclusive",
        "lot_block",
        "stock_zero_sse",
        "restated_volume",
        "legacy_zero",
        "listing_bars",
        "interrupted_bars",
        "snapshot_halts",
        "warning_halts",
        "issuer_halts",
        "inferred_halts",
        "historical_prints",
        "duplicated_print",
        "previous_closes",
        "plan",
    ]
    assert "review changed" in result.output and "reviewed_bse" in result.output
    assert "closing evidence changed" in result.output
    assert "reviewed_fund_factors: 1 rows published" in result.output


def test_maintain_runs_every_check_and_backs_up(maintain_env, monkeypatch):
    config, calls, _ = maintain_env
    monkeypatch.setattr(
        "cnequity.cli.schedule_cmds.shanghai_today", lambda: date(2026, 10, 21)
    )  # a Wednesday: the run audit, not the whole lake

    result = _maintain(config, "--groups", "core")

    assert result.exit_code == 0, result.output
    assert [c[0] for c in calls[:5]] == ["audit", "status", "sources", "sources", "verify"]
    assert calls[0][:2] == ["audit", "--config"]
    assert [calls[2][1], calls[3][1]] == ["probe", "slo"]
    assert ["--groups", "core"] == calls[1][3:5]
    assert calls[-1][:2] == ["run", "clean"]
    assert "--dry-run" in calls[-1]
    assert list(config.backup_root.glob("meta-*.tar.gz"))


def test_maintain_deletes_old_run_lock_files_nobody_holds(maintain_env):
    from equitylake_core.lock import LockLevel, exclusive_lock

    config, _calls, _ = maintain_env
    locks = config.meta_root / "locks"
    locks.mkdir(parents=True, exist_ok=True)
    for name, days in (("old", 8), ("held", 8), ("recent", 6)):
        (locks / f"{name}.lock").touch()
        stamp = time.time() - days * 86400
        os.utime(locks / f"{name}.lock", (stamp, stamp))

    with exclusive_lock(locks / "held.lock", level=LockLevel.JOB):
        result = _maintain(config)

    assert result.exit_code == 0, result.output
    assert "Deleted 1 lock files older than 7 days" in result.output
    assert {"held.lock", "recent.lock"} <= {p.name for p in locks.glob("*.lock")}
    assert not (locks / "old.lock").exists()


def test_maintain_reports_a_failed_lock_cleanup_without_failing(maintain_env, monkeypatch):
    def denied(*args, **kwargs):
        raise OSError("read-only")

    monkeypatch.setattr("cnequity.storage.staging_cleanup.clean_stale_lock_files", denied)
    result = _maintain(maintain_env[0])
    assert result.exit_code == 0, result.output
    assert "Deleting lock files failed: read-only" in result.output


def test_a_stale_dataset_fails_maintenance_but_a_source_probe_does_not(maintain_env):
    config, _calls, failing = maintain_env
    failing.add("sources probe")
    assert _maintain(config).exit_code == 0
    failing.add("status")
    result = _maintain(config)
    assert result.exit_code == 1
    assert "Freshness gate" in result.output


def test_full_audit_runs_on_its_weekday(maintain_env, monkeypatch):
    config, calls, _ = maintain_env

    def full(cfg, **options):
        assert options["quality_only"]
        calls.append(["audit", "--full", "--quality-only"])
        return 0

    monkeypatch.setattr("cnequity.cli.quality_cmds.full_audit", full)
    monkeypatch.setattr(
        "cnequity.cli.schedule_cmds.shanghai_today", lambda: date(2026, 10, 24)
    )  # a Saturday: the default full_audit_weekday is 6
    _maintain(config, "--full-audit-only")
    assert calls[0][:3] == ["audit", "--full", "--quality-only"]


def test_full_audit_runs_independently_and_records_findings_once(maintain_env, monkeypatch):
    from cnequity.orchestrator.run_window import pending_full_audit

    config, calls, _ = maintain_env
    friday, saturday = date(2026, 10, 23), date(2026, 10, 24)
    mark_done(config.meta_root, "maintain", friday)
    monkeypatch.setattr("cnequity.cli.schedule_cmds.shanghai_today", lambda: saturday)
    notifications = []
    monkeypatch.setattr(
        "cnequity.cli.schedule_cmds._notify", lambda *args: notifications.append(args)
    )

    def findings(cfg, **options):
        calls.append(options["quality_only"])
        return 1

    monkeypatch.setattr("cnequity.cli.quality_cmds.full_audit", findings)
    assert pending_full_audit(config, saturday) == saturday
    assert _maintain(config, "--full-audit-only", "--notify").exit_code == 1
    assert pending_full_audit(config, saturday) is None
    assert _maintain(config, "--full-audit-only", "--notify").exit_code == 0
    assert calls == [True]
    assert len(notifications) == 1


def test_interrupted_full_audit_remains_due_and_retries_through_real_command(config, monkeypatch):
    from cnequity.orchestrator.run_window import pending_full_audit
    from cnequity.quality import audit

    saturday = date(2026, 10, 24)
    monkeypatch.setattr("cnequity.cli.schedule_cmds.shanghai_today", lambda: saturday)

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(audit, "lake_health", interrupted)
        assert _maintain(config, "--full-audit-only").exit_code == 1
    assert pending_full_audit(config, saturday) == saturday

    completed = _maintain(config, "--full-audit-only")
    assert completed.exit_code in {0, 1}
    assert "Quality gate:" in completed.output
    assert pending_full_audit(config, saturday) is None


def test_the_timer_retries_a_crashed_full_audit_a_few_times_an_hour_apart(config):
    """A crash records no completion; the timer used to queue it every check."""
    from datetime import datetime, timedelta, timezone

    from cnequity.orchestrator.run_window import (
        FULL_AUDIT_ATTEMPTS,
        FULL_AUDIT_JOB,
        full_audit_retry_due,
        record_attempt,
    )

    due = date(2026, 12, 19)
    start = datetime(2026, 12, 19, 8, 0, tzinfo=timezone.utc)
    assert full_audit_retry_due(config, due, start)
    record_attempt(config.meta_root, FULL_AUDIT_JOB, due, start)
    assert not full_audit_retry_due(config, due, start + timedelta(minutes=3))
    assert full_audit_retry_due(config, due, start + timedelta(hours=1))
    for hour in range(1, FULL_AUDIT_ATTEMPTS):
        record_attempt(config.meta_root, FULL_AUDIT_JOB, due, start + timedelta(hours=hour))
    assert not full_audit_retry_due(config, due, start + timedelta(days=1))
    # Next week's audit starts afresh.
    assert full_audit_retry_due(config, due + timedelta(days=7), start + timedelta(days=7))


@pytest.fixture
def fake_timer(config, monkeypatch):
    monkeypatch.setattr("cnequity.serve.ops.scheduler.SchedulerBackend", FakeBackend)
    return config


def test_schedule_install_status_remove(fake_timer):
    config = fake_timer
    args = ["--config", str(config.config_path)]

    installed = CliRunner().invoke(cli, ["schedule", "install", "--yes", *args])
    assert installed.exit_code == 0, installed.output
    assert settings(config)["daily"] and settings(config)["stale"]

    status = CliRunner().invoke(cli, ["schedule", "status", *args])
    assert status.exit_code == 0, status.output
    assert "isolated timer" in status.output

    removed = CliRunner().invoke(cli, ["schedule", "remove", "--yes", *args])
    assert removed.exit_code == 0, removed.output
    assert not settings(config)["daily"]


def test_install_keeps_a_dashboard_event_schedule(fake_timer):
    path = fake_timer.config_path
    path.write_text(
        path.read_text(encoding="utf-8")
        + '\n[job.events.groups.disclosures]\nsteps = ["announcement_index", "compact"]\n',
        encoding="utf-8",
    )
    config = load_config(path)
    atomic_write(
        state_dir(config) / "settings.json",
        {
            "config_path": str(path),
            "daily": False,
            "stale": False,
            "events": True,
            "events_group": "disclosures",
            "events_interval_minutes": 30,
        },
    )

    result = CliRunner().invoke(cli, ["schedule", "install", "--yes", "--config", str(path)])

    assert result.exit_code == 0, result.output
    saved = settings(config)
    assert saved["daily"] and saved["events"] and saved["events_interval_minutes"] == 30


def test_install_without_yes_asks(fake_timer):
    result = CliRunner().invoke(
        cli, ["schedule", "install", "--config", str(fake_timer.config_path)], input="n\n"
    )
    assert result.exit_code == 1
    assert not settings(fake_timer)["daily"]


def test_vantage_comes_from_flag_then_env_then_config(config, monkeypatch):
    from cnequity.diagnostics.source_health import effective_vantage

    monkeypatch.delenv("CNE_SOURCE_VANTAGE", raising=False)
    assert effective_vantage(config) == "local"
    config.source_vantage = "overseas"
    assert effective_vantage(config) == "overseas"
    monkeypatch.setenv("CNE_SOURCE_VANTAGE", "cn-sh")
    assert effective_vantage(config) == "cn-sh"
    assert effective_vantage(config, "manual") == "manual"


def test_maintain_probes_with_the_configured_vantage(maintain_env, monkeypatch):
    config, calls, _ = maintain_env
    monkeypatch.delenv("CNE_SOURCE_VANTAGE", raising=False)
    path = config.config_path
    path.write_text(
        path.read_text(encoding="utf-8") + '\n[source_health]\nvantage = "overseas"\n',
        encoding="utf-8",
    )

    _maintain(config)

    probe = next(c for c in calls if c[:2] == ["sources", "probe"])
    assert probe[probe.index("--vantage") + 1] == "overseas"


def test_an_invalid_vantage_fails_validation(config):
    from cnequity.config import validate_config

    config.source_vantage = "bad label!"
    assert any("source_health.vantage" in e for e in validate_config(config))


def _runs(config, session, statuses):
    import sqlite3
    import uuid
    from contextlib import closing

    from cnequity.orchestrator.manifest import Manifest
    from equitylake_core.app import journal

    Manifest(config.manifest_path)
    with closing(sqlite3.connect(config.manifest_path)) as conn:
        for group, status in statuses.items():
            journal.insert_run(
                conn,
                uuid.uuid4().hex,
                f"daily:{group}",
                started_at=str(session),
                status=status,
                metadata={"trade_date": str(session)},
            )
        conn.commit()


@pytest.fixture
def grouped(config, monkeypatch):
    from cnequity.config.loader import ScheduleGroup

    config.schedule_groups = {
        name: ScheduleGroup(steps=["compact"]) for name in ("core", "fundamentals")
    }
    config.maintenance_gate_groups = ("core",)
    config.maintenance_soft_fail_max_days = 3
    days = iter([date(2026, 10, 21), date(2026, 10, 22), date(2026, 10, 23)])
    current = {}

    def session():
        return current["day"]

    def advance():
        current["day"] = next(days)
        return current["day"]

    monkeypatch.setattr("cnequity.domain.market_time.last_closed_session", session)
    return config, advance


def test_a_failed_gate_group_is_a_problem_at_once(grouped):
    from cnequity.cli.schedule_cmds import _check_daily_groups

    config, advance = grouped
    _runs(config, advance(), {"core": "failed", "fundamentals": "degraded"})
    problems, notes = _check_daily_groups(config)
    assert problems == ["daily group core failed"]
    # Without a receipt to say what fell short, a degraded run counts as a miss.
    assert notes == ["daily group fundamentals failed 1 session(s) in a row"]


def test_a_soft_group_escalates_after_consecutive_failures_and_resets(grouped):
    from cnequity.cli.schedule_cmds import _check_daily_groups

    config, advance = grouped
    for expected_days in (1, 2):
        _runs(config, advance(), {"core": "success", "fundamentals": "failed"})
        problems, notes = _check_daily_groups(config)
        assert problems == [] and str(expected_days) in notes[0]
    # Checking the same session twice does not count it twice.
    assert "2 session" in _check_daily_groups(config)[1][0]
    day = advance()
    _runs(config, day, {"core": "success", "fundamentals": "failed"})
    problems, _ = _check_daily_groups(config)
    assert problems == ["daily group fundamentals failed 3 session(s) in a row"]
    _runs(config, day, {"fundamentals": "success"})  # a later rerun the same day
    assert _check_daily_groups(config) == ([], [])


def test_the_shell_pipelines_streak_carries_over(grouped):
    from cnequity.cli.schedule_cmds import _check_daily_groups

    config, advance = grouped
    legacy = config.data_root / "state" / "soft_streak" / "fundamentals"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("2026-10-20 2\n", encoding="utf-8")
    _runs(config, advance(), {"core": "success", "fundamentals": "failed"})
    problems, _ = _check_daily_groups(config)
    assert problems == ["daily group fundamentals failed 3 session(s) in a row"]


def test_maintain_retries_the_owed_keys_without_failing_on_them(maintain_env, monkeypatch):
    config, calls, failing = maintain_env
    # The planner owes one daily_bars key (a source could not answer it yet).
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.owed_cells",
        lambda cfg, dataset, start, end: (
            [("600000.SH", date(2026, 10, 19))] if dataset == "daily_bars" else []
        ),
    )
    failing.add("backfill")

    result = _maintain(config)

    assert result.exit_code == 0, result.output
    assert ["sync", "--datasets", "daily_bars", "--outstanding"] == calls[0][:4]
    assert calls[1][0] == "audit"  # the audit and gate see what the retry settled
    assert "Outstanding keys: daily_bars" in result.output


def test_maintain_leaves_owed_keys_of_a_dataset_the_lake_does_not_keep_current(
    maintain_env, monkeypatch
):
    config, calls, _ = maintain_env
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.owed_cells",
        lambda cfg, dataset, start, end: [("600000.SH", date(2026, 10, 19))],
    )
    # Switched off, or its only source has no working key: nothing fills it unasked.
    monkeypatch.setattr(
        "cnequity.orchestrator.upkeep.kept_current", lambda cfg, dataset, scheduled=None: False
    )

    result = _maintain(config)

    assert result.exit_code == 0, result.output
    assert not any("--outstanding" in c for c in calls)


def test_maintain_skips_outstanding_backfill_on_sample_lake(maintain_env, monkeypatch):
    config, calls, _ = maintain_env
    path = config.config_path
    path.write_text(
        path.read_text(encoding="utf-8").replace("[data]\n", '[data]\nprofile = "sample"\n', 1),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.owed_cells",
        lambda cfg, dataset, start, end: (
            [("600000.SH", date(2026, 10, 19))] if dataset == "daily_bars" else []
        ),
    )

    result = _maintain(config)

    assert result.exit_code == 0, result.output
    assert not any(c[:1] == ["backfill"] for c in calls)
