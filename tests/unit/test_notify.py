import subprocess

import pytest

from cnequity import notify


def _capture(monkeypatch, returncode=0):
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs.get("env")))
        return subprocess.CompletedProcess(argv, returncode)

    monkeypatch.setattr(notify.subprocess, "run", run)
    return calls


def test_macos_quotes_the_text_into_applescript(monkeypatch):
    monkeypatch.setattr(notify.sys, "platform", "darwin")
    calls = _capture(monkeypatch)
    assert notify.desktop_notify('a "b"', "c")
    argv, _ = calls[0]
    assert argv[:2] == ["osascript", "-e"] and '"a \\"b\\""' in argv[2]


def test_linux_desktop_uses_notify_send_with_the_text_as_arguments(monkeypatch):
    monkeypatch.setattr(notify.sys, "platform", "linux")
    monkeypatch.setattr(notify.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setenv("DISPLAY", ":0")
    calls = _capture(monkeypatch)
    assert notify.desktop_notify("-title", "$(x)")
    assert calls[0][0] == ["/usr/bin/notify-send", "--app-name=cnequity", "--", "-title", "$(x)"]


def test_a_headless_linux_server_shows_nothing(monkeypatch):
    monkeypatch.setattr(notify.sys, "platform", "linux")
    monkeypatch.setattr(notify.shutil, "which", lambda name: f"/usr/bin/{name}")
    for name in ("DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS"):
        monkeypatch.delenv(name, raising=False)
    calls = _capture(monkeypatch)
    assert not notify.available()
    assert notify.desktop_notify("t", "m") is False and calls == []


def test_windows_passes_the_text_through_the_environment(monkeypatch):
    monkeypatch.setattr(notify.sys, "platform", "win32")
    monkeypatch.setattr(notify.shutil, "which", lambda name: "C:/ps/powershell.exe")
    calls = _capture(monkeypatch)
    assert notify.desktop_notify("t'; rm", "m")
    argv, env = calls[0]
    assert argv[0] == "C:/ps/powershell.exe" and "t'; rm" not in " ".join(argv)
    assert env["CNE_NOTIFY_TITLE"] == "t'; rm" and env["CNE_NOTIFY_MESSAGE"] == "m"


@pytest.mark.parametrize("error", [OSError("gone"), subprocess.TimeoutExpired("x", 10)])
def test_a_failing_tool_never_raises(monkeypatch, error):
    monkeypatch.setattr(notify.sys, "platform", "darwin")

    def run(*args, **kwargs):
        raise error

    monkeypatch.setattr(notify.subprocess, "run", run)
    assert notify.desktop_notify("t", "m") is False
