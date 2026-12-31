"""The core timer, claims and fixed installs (`equitylake_core.app`), on fake OS surfaces."""

from __future__ import annotations

import json
import os
import plistlib
import shutil
import subprocess
import sys
import threading
from pathlib import Path, PureWindowsPath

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
    assert job["ProcessType"] == "Interactive"
    assert timer.observe()["installed"] is False
    timer.install()
    seen = timer.observe()
    assert seen["matches"] and seen["active"]
    assert timer.installed_argv() == timer.argv
    assert timer.stdout.parent.is_dir()
    # An entry installed before the type was written still counts as this one.
    del job["ProcessType"]
    timer.plist.write_bytes(plistlib.dumps(job))
    assert timer.observe()["matches"]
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


def test_replacing_an_entry_puts_the_old_one_back_unless_the_new_one_is_confirmed(
    timer, monkeypatch
):
    timer.platform = "linux"
    timer.working_directory = "/lake"
    old, new = ["/pins/a/market", "tick"], ["/pins/b/market", "tick"]
    timer.argv = old
    table = ["0 0 * * * /usr/bin/true\n"]
    refuse = [False]

    def run(argv, *, input=None):
        text = input.decode()
        if refuse[0] and "/pins/b/" in text:
            raise timer._fail("refused", name="crontab", returncode=1)
        table[0] = text
        return b""

    monkeypatch.setattr(timer, "_crontab", lambda: table[0])
    monkeypatch.setattr(timer, "run", run)
    timer.replace(old)  # nothing there yet: a plain install
    first = table[0]
    assert timer.definition() == timer.render()

    refuse[0] = True
    with pytest.raises(ScheduleError) as failed:
        timer.replace(new)
    assert failed.value.reason == "refused"
    assert table[0] == first and timer.argv == old

    refuse[0] = False
    seen = timer.observe
    monkeypatch.setattr(
        timer, "observe", lambda: {**seen(), **({"active": False} if timer.argv == new else {})}
    )
    with pytest.raises(ScheduleError) as failed:
        timer.replace(new)
    assert failed.value.reason == "inactive"
    assert table[0] == first and timer.argv == old

    monkeypatch.setattr(timer, "observe", seen)
    timer.replace(new)
    assert "/pins/b/" in table[0] and "/pins/a/" not in table[0]
    assert table[0].startswith("0 0 * * * /usr/bin/true\n")


def test_a_new_install_is_asked_to_read_the_lake():
    install.check_command([sys.executable, "-c", "pass"])
    with pytest.raises(install.InstallError, match="cannot read the lake: no such table"):
        install.check_command([sys.executable, "-c", "raise SystemExit('x\\nno such table')"])
    with pytest.raises(install.InstallError, match="did not answer"):
        install.check_command([sys.executable, "-c", "import time; time.sleep(9)"], timeout=0.2)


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


def test_each_commit_is_pinned_once_in_its_own_folder_and_old_pins_are_pruned(
    tmp_path, monkeypatch
):
    tools = tmp_path / "uv" / "tools"
    head = {"commit": "a" * 40}
    installs = []

    def fake_install(uv, package, checkout, commit, folder, unpinned):
        installs.append(commit[:12])
        script = install.tool_script(folder, package, "market")
        script.parent.mkdir(parents=True)
        script.write_text("")

    def fake_git(folder, *arguments):
        return head["commit"] + "\n" if arguments[0] == "rev-parse" else ""

    monkeypatch.setattr(install, "editable", lambda name: tmp_path / "checkout")
    monkeypatch.setattr(install.shutil, "which", lambda name: "/bin/uv")
    monkeypatch.setattr(install, "_git", fake_git)
    monkeypatch.setattr(install, "_run", lambda arguments, env=None: f"{tools}\n")
    monkeypatch.setattr(install, "_install", fake_install)
    monkeypatch.setattr(install, "_running_commands", lambda: "")
    monkeypatch.setattr(install, "_scheduled_commands", lambda: "")
    frozen = 1_700_000_000_000_000_000

    def frozen_touch(self, mode=0o666, exist_ok=True):
        del mode, exist_ok
        if not self.exists():
            self.parent.mkdir(parents=True, exist_ok=True)
            self.write_bytes(b"")
        os.utime(self, ns=(frozen, frozen))

    # Same clock tick for every pin: pruning must still keep the two last used.
    monkeypatch.setattr(Path, "touch", frozen_touch)
    pins = tmp_path / "uv" / "tool-pins" / "market"

    first = install.pin("market", "market")
    assert first.commit == "a" * 12
    assert first.executable == str(install.tool_script(pins / ("a" * 12), "market", "market"))
    # The same commit again is not rebuilt: a running job keeps its files.
    assert install.pin("market", "market") == first
    assert len(installs) == 1
    for letter in "bcd":
        head["commit"] = letter * 40
        install.pin("market", "market")
    assert sorted(entry.name for entry in pins.iterdir()) == ["c" * 12, "d" * 12]
    assert not tools.exists()  # nothing under uv's own tool folder


def _three_pins(folder: Path) -> list[Path]:
    pins = [folder / letter for letter in ("a", "b", "c")]
    for age, entry in enumerate(pins):
        entry.mkdir(parents=True)
        os.utime(entry, (1_700_000_000 + age,) * 2)
    return pins


@pytest.mark.skipif(sys.platform == "win32", reason="Windows itself refuses the rename")
def test_a_pin_a_process_runs_from_is_kept_until_it_ends(tmp_path):
    # 2026-12-23: a third pin deleted the folder a long sweep was importing from.
    oldest, _, newest = _three_pins(tmp_path / "pins")
    python = oldest / "python"
    python.symlink_to(sys.executable)
    os.utime(oldest, (1_700_000_000,) * 2)  # adding the link made it look new
    running = subprocess.Popen(
        [str(python), "-c", "input()"], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL
    )
    try:
        install._prune(oldest.parent, keep=newest)
        assert python.is_symlink()
    finally:
        running.communicate(b"\n", timeout=30)
    install._prune(oldest.parent, keep=newest)
    assert not oldest.exists()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows does not list processes here")
def test_no_pin_is_removed_when_processes_cannot_be_listed(tmp_path, monkeypatch):
    pins = _three_pins(tmp_path / "pins")
    monkeypatch.setattr(install, "_running_commands", lambda: None)
    install._prune(tmp_path / "pins", keep=pins[-1])
    assert all(entry.exists() for entry in pins)


@pytest.mark.skipif(sys.platform != "darwin", reason="reads launchd's folder")
def test_a_pin_an_idle_timer_names_is_kept(tmp_path, monkeypatch):
    # 2026-12-27: a new pin would have deleted the one another timer runs from.
    pins = _three_pins(tmp_path / "pins")
    agents = tmp_path / "Library" / "LaunchAgents"
    agents.mkdir(parents=True)
    agent = agents / "monitor.plist"
    agent.write_bytes(
        plistlib.dumps({"Label": "monitor", "ProgramArguments": [str(pins[0] / "bin" / "market")]})
    )
    (agents / "broken.plist").write_text("not a plist")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr(install, "_running_commands", lambda: "")
    install._prune(tmp_path / "pins", keep=pins[-1])
    assert pins[0].exists()
    agent.unlink()
    install._prune(tmp_path / "pins", keep=pins[-1])
    assert not pins[0].exists()


def test_no_pin_is_removed_when_timers_cannot_be_listed(tmp_path, monkeypatch):
    pins = _three_pins(tmp_path / "pins")
    monkeypatch.setattr(install, "_running_commands", lambda: "")
    monkeypatch.setattr(install, "_scheduled_commands", lambda: None)
    install._prune(tmp_path / "pins", keep=pins[-1])
    assert all(entry.exists() for entry in pins)


def test_an_empty_crontab_is_not_a_failure(monkeypatch):
    def fake(stderr):
        return lambda *a, **k: subprocess.CompletedProcess(a, 1, "", stderr)

    monkeypatch.setattr(install.subprocess, "run", fake("no crontab for user"))
    assert install._listing(["crontab", "-l"], empty="no crontab for") == ""
    monkeypatch.setattr(install.subprocess, "run", fake("permission denied"))
    assert install._listing(["crontab", "-l"], empty="no crontab for") is None


def test_windows_keeps_a_pin_it_cannot_rename(tmp_path, monkeypatch):
    oldest, _, newest = _three_pins(tmp_path / "pins")
    monkeypatch.setattr(install.sys, "platform", "win32")
    monkeypatch.setattr(install, "_scheduled_commands", lambda: "")
    rename = Path.rename

    def refused(self, target):
        raise PermissionError(self)

    monkeypatch.setattr(Path, "rename", refused)
    install._prune(oldest.parent, keep=newest)
    assert oldest.exists()
    monkeypatch.setattr(Path, "rename", rename)
    install._prune(oldest.parent, keep=newest)
    assert not oldest.exists()


def test_a_pin_installs_with_its_command_links_inside_its_folder(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(install, "_run", lambda arguments, env=None: calls.append(env) or "")
    tree = tmp_path / "checkout"
    tree.mkdir()
    monkeypatch.setattr(install.tarfile, "open", lambda path: _EmptyArchive())
    install._install("uv", "market", tree, "abc", tmp_path / "pin", ())
    assert calls[-1] == {
        "UV_TOOL_DIR": str(tmp_path / "pin"),
        "UV_TOOL_BIN_DIR": str(tmp_path / "pin" / "links"),
    }


class _EmptyArchive:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def extractall(self, path, filter=None):
        pass


def test_installed_names_a_version(monkeypatch):
    assert install.installed("no-such-package-here") == "not installed"
    assert install.installed("polars")[0].isdigit()
    assert install.installed_from("/nowhere/bin/market", "market") is None


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("file:///C:/example/repo", r"C:\example\repo"),
        ("file:///c:/example/repo", r"c:\example\repo"),
        ("file:///C%3A/example/repo", r"C:\example\repo"),
        ("file:///C|/example/repo", r"C:\example\repo"),
        ("file://localhost/C:/example/repo", r"C:\example\repo"),
        ("file:///C:/my%20repo/a%23b%3Fc%3Bd/%E4%B8%AD%E6%96%87", "C:\\my repo\\a#b?c;d\\中文"),
        ("file:///C:/", "C:\\"),
        ("file:///C:", "C:\\"),
        ("file://server/share/repo", r"\\server\share\repo"),
        ("file://server/my%20share/my%20repo", r"\\server\my share\my repo"),
        ("file:////server/share/repo", r"\\server\share\repo"),
        ("file://///server/share/repo", r"\\server\share\repo"),
        ("https://example.com/repo.git", None),
        ("", None),
    ],
)
def test_file_uri_to_text_handles_windows_paths(uri, expected):
    assert install._file_uri_to_text(uri, windows=True) == expected


@pytest.mark.parametrize(
    "raw",
    [
        r"C:\example\repo",
        "C:\\my repo\\a#b?c;d\\中文",
        r"\\server\share\repo",
        r"\\server\my share\my repo",
    ],
)
def test_windows_as_uri_round_trips_through_file_uri_to_text(raw):
    expected = PureWindowsPath(raw)
    converted = install._file_uri_to_text(expected.as_uri(), windows=True)
    assert converted is not None
    assert PureWindowsPath(converted) == expected


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("file:///opt/my%20repo/a%23b%3Fc;d/%E4%B8%AD%E6%96%87", "/opt/my repo/a#b?c;d/中文"),
        ("file://localhost/opt/repo", "/opt/repo"),
        ("file://server/share/repo", None),
        ("https://example.com/repo.git", None),
        ("", None),
    ],
)
def test_file_uri_to_text_handles_posix_paths(uri, expected):
    assert install._file_uri_to_text(uri, windows=False) == expected


def test_editable_and_installed_round_trip_through_direct_url(tmp_path, monkeypatch):
    checkout = (tmp_path / "my repo #1").resolve()
    checkout.mkdir()
    direct_url = json.dumps({"url": checkout.as_uri(), "dir_info": {"editable": True}})

    class _FakeDist:
        version = "1.2.3"

        def read_text(self, filename):
            return direct_url if filename == "direct_url.json" else None

    monkeypatch.setattr(install, "distribution", lambda name: _FakeDist())
    assert install.editable("market") == checkout

    seen: list[Path] = []

    def fake_git(folder, *arguments):
        seen.append(folder)
        if arguments[0] == "rev-parse":
            return "0123456789abcdef0123456789abcdef01234567\n"
        return " M README.md\n"

    monkeypatch.setattr(install, "_git", fake_git)
    assert install.installed("market") == "1.2.3@0123456789ab+edits"
    assert seen == [checkout, checkout]


def test_editable_direct_url_reads_real_git_commit(tmp_path, monkeypatch):
    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    checkout = (tmp_path / "my repo #1").resolve()
    checkout.mkdir()
    git = ["git", "-C", str(checkout)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run(
        [
            *git,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--allow-empty",
            "-q",
            "-m",
            "init",
        ],
        check=True,
    )
    expected = subprocess.run(
        [*git, "rev-parse", "HEAD"], check=True, capture_output=True, encoding="utf-8"
    ).stdout.strip()[:12]
    direct_url = json.dumps({"url": checkout.as_uri(), "dir_info": {"editable": True}})

    class _FakeDist:
        version = "1.2.3"

        def read_text(self, filename):
            return direct_url if filename == "direct_url.json" else None

    monkeypatch.setattr(install, "distribution", lambda name: _FakeDist())
    assert install.editable("market") == checkout
    assert install.installed("market") == f"1.2.3@{expected}"


def test_editable_and_installed_ignore_non_file_direct_url(monkeypatch):
    direct_url = json.dumps({"url": "https://example.com/repo.git", "dir_info": {"editable": True}})

    class _FakeDist:
        version = "1.2.3"

        def read_text(self, filename):
            return direct_url if filename == "direct_url.json" else None

    monkeypatch.setattr(install, "distribution", lambda name: _FakeDist())
    assert install.editable("market") is None
    assert install.installed("market") == "1.2.3"
