"""The core timer, claims and fixed installs (`equitylake_core.app`), on fake OS surfaces."""

from __future__ import annotations

import plistlib
import subprocess
import threading

import pytest

from equitylake_core.app import install
from equitylake_core.app.schedule import ScheduleError, Timer, claim_once, timer_name


@pytest.fixture
def timer(tmp_path, monkeypatch):
    value = Timer(
        timer_name("org.example.tick", tmp_path / "lake"),
        ["/opt/market", "--root", str(tmp_path / "lake"), "schedule", "tick"],
        working_directory=str(tmp_path / "lake"),
        control_lock=tmp_path / "control.lock",
        stdout=tmp_path / "lake" / "logs" / "tick.log",
    )
    value.plist = tmp_path / "agents" / f"{value.name}.plist"
    monkeypatch.setattr(value, "available", lambda: True)
    return value


def test_one_name_per_lake(tmp_path):
    first = timer_name("org.example.tick", tmp_path / "a")
    assert first == timer_name("org.example.tick", tmp_path / "a" / ".." / "a")
    assert first != timer_name("org.example.tick", tmp_path / "b")
    assert first.startswith("org.example.tick.") and len(first.rsplit(".", 1)[1]) == 16


def test_launchd_ticks_every_minute_and_names_its_log(timer, monkeypatch):
    timer.platform = "darwin"
    monkeypatch.setattr("equitylake_core.app.schedule.os.getuid", lambda: 501, raising=False)
    loaded = [False]
    monkeypatch.setattr(
        "equitylake_core.app.schedule.subprocess.run",
        lambda *_a, **_k: subprocess.CompletedProcess([], 0 if loaded[0] else 1),
    )

    def run(argv, *, input=None):
        loaded[0] = argv[1] == "bootstrap" or (loaded[0] and argv[1] != "bootout")
        return b""

    monkeypatch.setattr(timer, "run", run)
    job = plistlib.loads(timer.render().encode())
    assert job["StartCalendarInterval"] == [{"Minute": n} for n in range(60)]
    assert job["StandardOutPath"].endswith("tick.log") and "StandardErrorPath" not in job
    assert timer.observe()["installed"] is False
    timer.install()
    seen = timer.observe()
    assert seen["matches"] and seen["active"]
    assert timer.installed_argv() == timer.argv
    assert timer.stdout.parent.is_dir()
    timer.remove()
    assert not timer.plist.exists()


def test_cron_keeps_other_lines_and_refuses_a_foreign_entry(timer, monkeypatch):
    timer.platform = "linux"
    timer.working_directory = "/srv/lake"
    timer.argv = ["/opt/market", "--root", "/srv/lake", "schedule", "tick"]
    table = ["0 0 * * * /usr/bin/true\n"]
    monkeypatch.setattr(timer, "_crontab", lambda: table[0])

    def run(argv, *, input=None):
        table[0] = input.decode()
        return b""

    monkeypatch.setattr(timer, "run", run)
    assert timer.installed_argv() is None
    timer.install()
    assert table[0].startswith("0 0 * * * /usr/bin/true\n") and timer.observe()["matches"]
    assert timer.installed_argv() == timer.argv
    timer.remove()
    assert table[0] == "0 0 * * * /usr/bin/true\n"
    table[0] = f"* * * * * /something/else # {timer.name}\n"
    with pytest.raises(ScheduleError, match="does not match") as caught:
        timer.install()
    assert caught.value.reason == "foreign"


def test_errors_are_english_with_a_reason_and_never_carry_output(timer, monkeypatch):
    monkeypatch.setattr(
        "equitylake_core.app.schedule.subprocess.run",
        lambda *_a, **_k: subprocess.CompletedProcess([], 3, b"token=secret", b"password=x"),
    )
    with pytest.raises(ScheduleError) as caught:
        timer.run(["/usr/bin/crontab", "-l"])
    assert caught.value.reason == "refused"
    assert str(caught.value) == ("The system scheduler refused the request (crontab, exit code 3).")
    assert "secret" not in str(caught.value)


def test_a_market_localizes_by_reason(timer, monkeypatch):
    class Local(Timer):
        def message(self, reason, **fields):
            return f"[{reason}]"

    local = Local(timer.name, timer.argv, working_directory="/x", control_lock=timer.control_lock)
    monkeypatch.setattr(local, "available", lambda: False)
    assert local.observe()["error"] == "[unavailable]"


def test_claim_once_runs_a_key_once_across_threads(tmp_path):
    path = tmp_path / "state" / "claims.json"
    results = []
    threads = [
        threading.Thread(target=lambda: results.append(claim_once(path, "update", "2026-12-08")))
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(results) == [False] * 7 + [True]
    assert claim_once(path, "other", "2026-12-08")
    assert claim_once(path, "update", "2026-12-09")
    assert not claim_once(path, "update", "2026-12-09")
    path.write_text("not json")
    assert claim_once(path, "update", "2026-12-09")


def test_a_checkout_is_pinned_to_a_tool_install_of_its_commit(tmp_path, monkeypatch):
    command = install.tool_install("uv", "market", tmp_path, "abc123", tmp_path / "c.txt")
    assert command[:4] == ["uv", "tool", "install", "--force"]
    assert command[command.index("--constraints") + 1] == str(tmp_path / "c.txt")
    assert command[-1] == f"market @ git+{tmp_path.resolve().as_uri()}@abc123"
    monkeypatch.setattr(install, "editable", lambda name: None)
    monkeypatch.setattr(install, "script_path", lambda script: f"/opt/{script}")
    assert install.pin("market", "market") == install.Pinned("/opt/market")


def test_installed_names_a_version(monkeypatch):
    assert install.installed("no-such-package-here") == "not installed"
    assert install.installed("polars")[0].isdigit()
    assert install.installed_from("/nowhere/bin/market", "market") is None
