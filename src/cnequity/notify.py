"""A best-effort desktop notification on macOS, a Linux desktop, or Windows.

Nothing here may fail a run: a missing tool, a headless server or a timeout
only means no notification. The text reaches each tool as an argument or an
environment variable, never spliced into a script.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys

_TIMEOUT_SECONDS = 10

# Windows PowerShell 5.1 ships with Windows and can raise a toast through
# WinRT. A toast needs an app id; PowerShell's own is registered everywhere.
_WINDOWS_TOAST = r"""
[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] > $null
$kind = [Windows.UI.Notifications.ToastTemplateType]::ToastText02
$xml = [Windows.UI.Notifications.ToastNotificationManager]::GetTemplateContent($kind)
$texts = $xml.GetElementsByTagName('text')
$texts.Item(0).AppendChild($xml.CreateTextNode($env:CNE_NOTIFY_TITLE)) > $null
$texts.Item(1).AppendChild($xml.CreateTextNode($env:CNE_NOTIFY_MESSAGE)) > $null
$app = '{1AC14E77-02E7-4E5D-B744-2EB1AE5198B7}\WindowsPowerShell\v1.0\powershell.exe'
$toast = [Windows.UI.Notifications.ToastNotification]::new($xml)
[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($app).Show($toast)
"""


def _command(title: str, message: str) -> tuple[list[str], dict | None] | None:
    """The command that shows the notification here, or ``None`` where none can."""
    if sys.platform == "darwin":
        script = f"display notification {json.dumps(message)} with title {json.dumps(title)}"
        return ["osascript", "-e", script], None
    if sys.platform == "win32":
        powershell = shutil.which("powershell")
        if powershell is None:
            return None
        env = {**os.environ, "CNE_NOTIFY_TITLE": title, "CNE_NOTIFY_MESSAGE": message}
        return [powershell, "-NoProfile", "-NonInteractive", "-Command", _WINDOWS_TOAST], env
    if sys.platform.startswith("linux"):
        # A cron job on a desktop has no display; a server has no session bus.
        has_session = any(
            os.environ.get(name)
            for name in ("DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS")
        )
        notify_send = shutil.which("notify-send")
        if notify_send is None or not has_session:
            return None
        return [notify_send, "--app-name=cnequity", "--", title, message], None
    return None


def available() -> bool:
    """Whether this machine can show a desktop notification at all."""
    return _command("", "") is not None


def desktop_notify(title: str, message: str) -> bool:
    """Show *title* and *message*; ``False`` when nothing could be shown."""
    command = _command(title, message)
    if command is None:
        return False
    argv, env = command
    try:
        done = subprocess.run(
            argv, capture_output=True, timeout=_TIMEOUT_SECONDS, check=False, env=env
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return done.returncode == 0
