"""Web scheduling never registers real tasks in tests."""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cnequity.config import load_config
from cnequity.orchestrator.run_window import marker_path
from cnequity.serve.app import create_app
from cnequity.serve.ops.catalog import OpsError
from cnequity.serve.ops.records import atomic_write, read_record
from cnequity.serve.ops.scheduled import claim_session, tick
from cnequity.serve.ops.scheduler import ScheduleService, edit_times, settings, state_dir
from equitylake_core.app.schedule import Timer


class FakeBackend(Timer):
    kind = "isolated timer"

    def __init__(self, *_args, **kwargs):
        self.working_directory = kwargs.get("working_directory") or os.getcwd()
        self.enabled = False
        self.installed = None
        self.calls = []
        self.failure = False
        self.argv = [os.path.abspath(sys.executable), "-m", "cnequity.serve.ops.scheduled"]

    def definition(self):
        return self.installed

    def observe(self):
        return {
            "available": True,
            "installed": self.enabled,
            "active": self.enabled,
            "matches": self.enabled,
            "fingerprint": str(self.enabled),
            "error": None,
        }

    def render(self):
        return "ISOLATED TIMER " + self.argv[0]

    def apply(self, enabled, artifact):
        self.calls.append((enabled, artifact))
        if self.failure:
            raise OpsError("permission denied")
        self.enabled = enabled
        self.installed = artifact or None


@pytest.fixture
def scheduler(config, monkeypatch):
    monkeypatch.setattr("cnequity.serve.ops.scheduler.SchedulerBackend", FakeBackend)
    return ScheduleService(config)


def preview(service, daily=True, stale=True):
    return service.preview(daily=daily, stale=stale, daily_run_at="18:10", stale_run_at="21:30")


def test_unconfirmed_timer_is_removed(scheduler, monkeypatch):
    plan = preview(scheduler)
    original = scheduler.backend.observe

    def observe():
        seen = original()
        if scheduler.backend.enabled:
            return {**seen, "active": False, "matches": False, "state": "enabled=false"}
        return seen

    monkeypatch.setattr(scheduler.backend, "observe", observe)
    with pytest.raises(OpsError, match="confirmed active|未能确认|paused|暂停"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert scheduler.backend.calls[-1][0] is False
    assert scheduler.backend.enabled is False


def test_enable_pause_and_preserve_config(scheduler):
    original = scheduler.path.read_bytes()
    plan = preview(scheduler)
    assert not scheduler.backend.calls
    assert not (state_dir(scheduler.config) / "settings.json").exists()
    result = scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert result["enabled"] and result["daily"] and result["stale"]
    assert result["daily_run_at"] == "18:10"
    assert scheduler.path.with_name(scheduler.path.name + ".schedule.bak").read_bytes() == original
    assert (
        scheduler.path.stat().st_mode
        == scheduler.path.with_name(scheduler.path.name + ".schedule.bak").stat().st_mode
    )
    assert load_config(scheduler.path).daily_waves == scheduler.config.daily_waves
    plan = preview(scheduler, False, False)
    result = scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert not result["enabled"] and not result["daily"]
    assert scheduler.backend.calls[-1] == (False, "")


@pytest.mark.usefixtures("chinese_output")
def test_enabling_from_a_checkout_replaces_the_timer_with_a_pinned_python(scheduler, monkeypatch):
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    here = scheduler.backend.argv[0]
    assert scheduler.backend.calls == [(True, "ISOLATED TIMER " + here)]
    monkeypatch.setattr(
        "cnequity.ops.scheduler_backend.scheduled_python", lambda: "/pins/abc/bin/python"
    )
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    # The old command is taken away before the pinned one goes in.
    assert scheduler.backend.calls[1:] == [
        (False, ""),
        (True, "ISOLATED TIMER /pins/abc/bin/python"),
    ]
    assert scheduler.backend.argv[0] == "/pins/abc/bin/python"


def _as_it_was(service):
    return (
        service.backend.installed,
        service.path.read_bytes(),
        (state_dir(service.config) / "settings.json").read_bytes(),
    )


def test_an_install_that_cannot_read_the_lake_changes_nothing(scheduler, monkeypatch):
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    before = _as_it_was(scheduler)

    def refuse(*_args):
        raise OpsError("cannot read")

    monkeypatch.setattr("cnequity.ops.scheduler_backend.check_install", refuse)
    plan = preview(scheduler, stale=False)
    with pytest.raises(OpsError, match="cannot read"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert _as_it_was(scheduler) == before and scheduler.backend.enabled


def test_a_new_timer_that_fails_puts_the_old_one_and_its_settings_back(scheduler, monkeypatch):
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    before = _as_it_was(scheduler)
    apply = scheduler.backend.apply

    def refuse_new(enabled, artifact):
        if "/pins/" in artifact:
            raise OpsError("permission denied")
        apply(enabled, artifact)

    monkeypatch.setattr(scheduler.backend, "apply", refuse_new)
    monkeypatch.setattr("cnequity.ops.scheduler_backend.scheduled_python", lambda: "/pins/a/python")
    plan = scheduler.preview(daily=True, stale=False, daily_run_at="19:00", stale_run_at="22:00")
    with pytest.raises(OpsError, match="permission denied"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    now = _as_it_was(scheduler)
    assert now[:2] == before[:2] and scheduler.backend.enabled
    assert json.loads(now[2]) == json.loads(before[2])


def test_the_install_check_reads_the_config_and_the_lake(scheduler, tmp_path, capsys):
    from cnequity.ops.scheduled import check

    assert check(scheduler.path) == 0
    assert check(tmp_path / "missing.toml") == 1 and capsys.readouterr().err
    lake = scheduler.config.data_root / "lake"
    lake.mkdir(parents=True, exist_ok=True)
    (lake / "catalog.sqlite").write_bytes(b"not a catalog")
    assert check(scheduler.path) == 1 and capsys.readouterr().err


@pytest.mark.usefixtures("chinese_output")
def test_confirmation_expiry_replay_and_external_changes(scheduler):
    plan = preview(scheduler)
    with pytest.raises(OpsError, match="确认"):
        scheduler.apply(plan["token"], acknowledged=False, requested_by="test")
    scheduler.path.write_text(scheduler.path.read_text() + "\n# external edit\n")
    with pytest.raises(OpsError, match="变化"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert not scheduler.backend.calls
    plan = preview(scheduler)
    scheduler.previews[plan["token"]]["expires"] = time.monotonic() - 1
    with pytest.raises(OpsError, match="失效"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    plan = preview(scheduler)
    scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    with pytest.raises(OpsError, match="失效"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")


@pytest.mark.usefixtures("chinese_output")
def test_native_failure_remains_paused_and_retryable(scheduler):
    scheduler.backend.failure = True
    with pytest.raises(OpsError, match="保持暂停"):
        scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    assert not settings(scheduler.config)["daily"]
    scheduler.backend.failure = False
    assert scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")[
        "enabled"
    ]
    scheduler.backend.failure = True
    paused = scheduler.apply(
        preview(scheduler, False, False)["token"], acknowledged=True, requested_by="test"
    )
    assert not paused["enabled"] and paused["warning"]


@pytest.mark.usefixtures("chinese_output")
def test_changed_schedule_state_invalidates_old_preview(scheduler):
    plan = preview(scheduler)
    atomic_write(
        state_dir(scheduler.config) / "settings.json",
        {"config_path": str(scheduler.path), "daily": False},
    )
    with pytest.raises(OpsError, match="变化"):
        scheduler.apply(plan["token"], acknowledged=True, requested_by="test")
    assert not scheduler.backend.calls


def test_stale_heartbeat_is_visible_and_pause_works_with_unknown_native_state(
    scheduler, monkeypatch
):
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    atomic_write(
        state_dir(scheduler.config) / "last_tick.json",
        {"at": "2000-01-01T00:00:00+00:00", "status": "idle"},
    )
    assert scheduler.home()["timer_health"] == "stale"
    monkeypatch.setattr(
        scheduler.backend,
        "observe",
        lambda: {
            "available": True,
            "installed": None,
            "active": False,
            "matches": False,
            "fingerprint": None,
            "error": "denied",
        },
    )
    scheduler.backend.failure = True
    paused = scheduler.apply(
        preview(scheduler, False, False)["token"], acknowledged=True, requested_by="test"
    )
    assert not paused["daily"] and not paused["enabled"]


@pytest.mark.usefixtures("chinese_output")
def test_renamed_lake_or_other_config_cannot_be_taken_over(scheduler):
    atomic_write(
        state_dir(scheduler.config) / "settings.json",
        {"config_path": str(scheduler.path.with_name("other.toml")), "daily": True},
    )
    with pytest.raises(OpsError, match="另一份配置"):
        scheduler.home()


@pytest.mark.parametrize(
    "text",
    [
        "[job.daily]\nrun_at = \"17:30\" # keep this\n[job.stale]\nrun_at = '21:00'\n",
        '[job.daily.groups.core]\nsteps = ["instruments"]\n',
        '["job" . \'daily\']\n"run_at" = "17:30"\n',
    ],
)
def test_time_edits_preserve_semantics_and_comments(text):
    result = edit_times(text, "18:10", "21:30")
    assert '"18:10"' in result and '"21:30"' in result
    assert "# keep this" in result if "# keep this" in text else True


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_time_edits_leave_every_other_byte_alone(newline):
    text = newline.join(
        ["[job.daily]", 'run_at = "17:30"', "", "[job.stale]", 'run_at = "21:00"  # late', ""]
    )
    result = edit_times(text, "18:10", "21:30")
    assert result == text.replace("17:30", "18:10").replace("21:00", "21:30")
    assert edit_times(result, "18:10", "21:30") == result


@pytest.mark.usefixtures("chinese_output")
def test_invalid_or_inline_times_refused(scheduler):
    with pytest.raises(OpsError, match="HH:MM"):
        edit_times("", "25:00", "21:00")
    with pytest.raises(OpsError, match="自动修改"):
        edit_times('job = {daily = {run_at = "17:30"}}\n', "18:00", "21:00")
    with pytest.raises(OpsError, match="同时启用日更"):
        preview(scheduler, False, True)


def test_schedule_api_security_and_live_time_refresh(scheduler, monkeypatch):
    client = TestClient(create_app(scheduler.config), base_url="http://127.0.0.1")
    client.app.state.schedule_service = scheduler
    csrf = client.get("/api/ops").json()["csrf_token"]
    headers = {"Origin": "http://127.0.0.1", "X-CNE-CSRF": csrf}
    body = {"daily": True, "stale": True, "daily_run_at": "18:10", "stale_run_at": "21:30"}
    assert client.post("/api/ops/schedule/preview", json=body).status_code == 403
    assert (
        client.post(
            "/api/ops/schedule/preview",
            headers={**headers, "Origin": "https://evil.example"},
            json=body,
        ).status_code
        == 403
    )
    assert client.get("/api/ops/schedule").status_code == 200
    assert not scheduler.backend.calls
    token = client.post("/api/ops/schedule/preview", headers=headers, json=body).json()["token"]
    result = client.post(
        "/api/ops/schedule/apply", headers=headers, json={"token": token, "acknowledged": True}
    )
    assert result.status_code == 200, result.text
    schedule = client.get("/api/ops").json()["occupancy"]["schedule"]
    assert schedule["daily_run_at"] == "18:10"
    assert schedule["today"]
    assert isinstance(schedule["today_is_session"], bool)
    assert isinstance(schedule["before_daily_run_at"], bool)
    read_only = TestClient(
        create_app(scheduler.config, read_only=True), base_url="http://127.0.0.1"
    )
    assert (
        read_only.post("/api/ops/schedule/preview", headers=headers, json=body).status_code == 404
    )
    remote = TestClient(
        create_app(scheduler.config, token="secret"), base_url="http://remote.example"
    )
    assert (
        remote.post(
            "/api/ops/schedule/preview", headers={"Authorization": "Bearer secret"}, json=body
        ).status_code
        == 403
    )
    assert not scheduler.backend.calls[1:]


def test_failed_os_registration_still_refreshes_saved_times_in_web(scheduler):
    client = TestClient(create_app(scheduler.config), base_url="http://127.0.0.1")
    client.app.state.schedule_service = scheduler
    csrf = client.get("/api/ops").json()["csrf_token"]
    headers = {"Origin": "http://127.0.0.1", "X-CNE-CSRF": csrf}
    plan = preview(scheduler)
    scheduler.backend.failure = True
    result = client.post(
        "/api/ops/schedule/apply",
        headers=headers,
        json={"token": plan["token"], "acknowledged": True},
    )
    assert result.status_code == 422
    assert client.get("/api/ops").json()["occupancy"]["schedule"]["daily_run_at"] == "18:10"
    assert not settings(scheduler.config)["daily"]


@pytest.mark.usefixtures("chinese_output")
def test_tick_claims_under_child_lock_and_rejects_duplicate_or_pause(scheduler, monkeypatch):
    service = scheduler
    config = service.config
    directory = state_dir(config)
    atomic_write(
        directory / "settings.json",
        {"config_path": str(service.path), "daily": True, "stale": True},
    )
    session = date(2026, 9, 30)
    monkeypatch.setattr(
        "cnequity.serve.ops.scheduled.pending_session", lambda _config, job: session
    )
    claim_session(config, {"job": "daily", "session": session.isoformat()})
    assert marker_path(config.meta_root, "daily", session).exists()
    monkeypatch.setattr("cnequity.serve.ops.scheduled.pending_session", lambda *_args: None)
    with pytest.raises(OpsError, match="已执行"):
        claim_session(config, {"job": "daily", "session": session.isoformat()})
    atomic_write(directory / "settings.json", {"config_path": str(service.path), "daily": False})
    with pytest.raises(OpsError, match="暂停"):
        claim_session(config, {"job": "daily", "session": session.isoformat()})
    assert tick(config)["status"] == "idle"


def test_idle_tick_reports_the_versions_that_ran(scheduler, monkeypatch):
    versions = {"cnequity": "0.30.0@abcdef123456", "equitylake-core": "0.3.4"}
    monkeypatch.setattr("cnequity.ops.scheduled.code_versions", lambda: versions)
    report = tick(scheduler.config)
    assert report["status"] == "idle"
    assert scheduler.home()["last_tick"]["code"] == versions


def test_an_offline_check_leaves_network_jobs_due_and_still_backs_up(
    scheduler, monkeypatch, tmp_path
):
    config = scheduler.config
    config.events_groups["wire"] = ["flash_news_wire"]
    session = date(2026, 9, 30)
    atomic_write(
        state_dir(config) / "settings.json",
        {
            "config_path": str(scheduler.path),
            "daily": True,
            "stale": True,
            "backup": True,
            "backup_run_at": "21:00",
            "backup_datasets": ["daily_bars"],
            "backup_root": str(tmp_path / "backups"),
            "events": True,
            "events_group": "wire",
        },
    )
    monkeypatch.setattr("cnequity.ops.scheduled.pending_session", lambda *_args: session)
    monkeypatch.setattr("cnequity.ops.scheduled.pending_full_audit", lambda *_args: None)
    monkeypatch.setattr("cnequity.ops.scheduled.events_due", lambda *_args: True)
    backups: list[date | None] = [None]
    monkeypatch.setattr("cnequity.ops.scheduled.backup_session", lambda *_args: backups[0])
    lookups = []
    monkeypatch.setattr("cnequity.sources.network.offline", lambda: lookups.append(1) or True)
    monkeypatch.setattr(
        "cnequity.ops.scheduled.OpsService.preview",
        lambda *_args: {"preview_id": "p", "launch_token": "t", "acknowledgements": []},
    )
    started = []
    monkeypatch.setattr(
        "cnequity.ops.scheduled.OpsService.start",
        lambda self, *_args, scheduled, **_kwargs: (
            started.append(scheduled["job"]) or {"job_id": "job"}
        ),
    )

    report = tick(config)
    assert (report["status"], report["jobs"], started) == ("offline", [], [])
    assert len(lookups) == 1
    assert not marker_path(config.meta_root, "daily", session).exists()

    backups[0] = session
    assert tick(config)["status"] == "started"
    assert started == ["backup"]

    backups[0] = None
    started.clear()
    monkeypatch.setattr("cnequity.sources.network.offline", lambda: False)
    tick(config)
    assert started == ["daily", "maintain", "stale", "events"]


def test_real_timer_child_logs_and_marks_once_without_web(scheduler, monkeypatch):
    # Freeze the exchange window in both parent and a real subprocess. No
    # production clock override or native scheduler installation is needed.

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 9, 30, 14, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr("cnequity.orchestrator.run_window.datetime", FrozenDateTime)
    from executor_thread import executor_in_thread, frozen_worker

    executor_in_thread(
        monkeypatch,
        frozen_worker(
            "from datetime import datetime, timezone; "
            "import cnequity.orchestrator.run_window as window; "
            "window.datetime=type('Frozen', (datetime,), "
            "{'now': classmethod(lambda cls, tz=None: datetime(2026,9,30,14,tzinfo=timezone.utc).astimezone(tz))})"
        ),
    )
    config = scheduler.config
    path = scheduler.path
    text = edit_times(path.read_text(), "00:00", "00:00")
    text += "\n[job.maintenance]\nfull_audit_weekday = 0\n"
    path.write_text(text)
    config = load_config(path)
    atomic_write(
        state_dir(config) / "settings.json",
        {"config_path": str(path), "daily": True, "stale": True},
    )
    monkeypatch.setenv("CNE_OPS_HANDLER", "ops_handler:main")
    monkeypatch.setenv("CNE_OPS_STUB_MODE", "unicode")
    tests = str(Path(__file__).resolve().parents[1])
    monkeypatch.setenv("PYTHONPATH", tests + os.pathsep + os.environ.get("PYTHONPATH", ""))
    from cnequity.orchestrator.run_window import job_attempts, pending_session
    from cnequity.serve.ops.runner import OpsService

    session = pending_session(config, "daily")
    assert session == date(2026, 9, 30)
    report = tick(config)
    assert report["status"] == "started", report
    service = OpsService(config, storage_busy=lambda: False)
    job = report["jobs"][0]
    deadline = time.monotonic() + 20
    while (
        service.get_job(job["job_id"])["state"] in {"queued", "running"}
        and time.monotonic() < deadline
    ):
        time.sleep(0.05)
    record = service.get_job(job["job_id"])
    assert record["state"] == "succeeded", record
    assert record["scheduled"] == {"job": "daily", "session": session.isoformat()}
    assert "中文" in Path(record["logs"]["err"]).read_text(encoding="utf-8")
    assert marker_path(config.meta_root, "daily", session).exists()
    # Once the day's run is done, maintenance and the catch-up are both due;
    # one tick queues both, and the catch-up waits behind maintenance.
    after = tick(config)
    assert [job["job"] for job in after["jobs"]] == ["maintain", "stale"], after
    ended = {}
    deadline = time.monotonic() + 40
    while len(ended) < 2 and time.monotonic() < deadline:
        for job in after["jobs"]:
            shown = service.get_job(job["job_id"])
            if shown["state"] not in {"queued", "running"}:
                ended.setdefault(job["job"], shown)
        time.sleep(0.05)
    assert ended["maintain"]["state"] == "complete", ended
    assert ended["stale"]["state"] == "succeeded", ended
    assert ended["maintain"]["finished_at"] <= ended["stale"]["started_at"]
    assert marker_path(config.meta_root, "maintain", session).exists()
    # One start is recorded; the session is done once a later check finds nothing missing.
    assert len(job_attempts(config.meta_root, "stale", session)) == 1
    assert tick(config)["status"] in {"idle", "waiting"}
    assert read_record(state_dir(config) / "last_tick.json")["status"] in {"idle", "waiting"}


def test_a_schedule_reports_in_the_language_it_was_set_up_in(scheduler, monkeypatch):
    """A launchd/cron/Task Scheduler job has no LANG; the installer's language rides along."""
    from cnequity import i18n
    from cnequity.serve.ops import scheduled

    with i18n.use_language("zh_CN"):
        scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    saved = settings(scheduler.config)
    assert saved["language"] == "zh_CN"

    seen = []
    monkeypatch.setattr(scheduled, "load_config", lambda _path: scheduler.config)
    monkeypatch.setattr(
        scheduled,
        "tick",
        lambda _config: seen.append(i18n.current_language()) or {"status": "idle"},
    )
    monkeypatch.setattr("sys.argv", ["scheduled", "--config", str(scheduler.path)])
    assert scheduled.main() == 0
    assert seen == ["zh_CN"]
    assert i18n.current_language() == "en"


def test_an_unknown_saved_language_is_an_invalid_settings_file(scheduler):
    scheduler.apply(preview(scheduler)["token"], acknowledged=True, requested_by="test")
    path = state_dir(scheduler.config) / "settings.json"
    atomic_write(path, {**read_record(path), "language": "klingon"})
    with pytest.raises(OpsError):
        settings(scheduler.config)
