"""The lake's current-user OS timer: the core timer with CNEquity's command and messages."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from cnequity.i18n import N_, _
from cnequity.meta_layout import WEB_SCHEDULER
from cnequity.ops.catalog import OpsError
from equitylake_core.app.schedule import NS, ScheduleError, Timer, timer_name

__all__ = ["NS", "SchedulerBackend"]

_MESSAGES = {
    "call_failed": N_("Cannot call the system scheduler ({name})."),
    "refused": N_("The system scheduler refused the request ({name}, exit code {returncode})."),
    "windows_user": N_("Cannot determine the current Windows user."),
    "cron_path": N_("cron paths cannot contain newlines or backslashes; use an ordinary path."),
    "crontab_call": N_("Cannot read the current user's crontab."),
    "crontab_read": N_(
        "Cannot read the current user's crontab; check permissions and the cron installation."
    ),
    "unavailable": N_("The current user cannot use the system scheduler."),
    "busy": N_(
        "Another lake of the current user is changing the system scheduler; try again shortly."
    ),
    "foreign": N_(
        "The program of the same-named system task does not match the current install; check it in the system scheduler first."
    ),
}


class SchedulerBackend(Timer):
    def __init__(
        self,
        config_path: Path,
        meta_root: Path,
        *,
        working_directory: str | None = None,
        scheduler_lock_dir: str | None = None,
    ):
        name = timer_name("com.cnequity.web", meta_root)
        # Keep the venv executable path: resolving its symlink loses the venv.
        argv = [
            os.path.abspath(sys.executable),
            "-X",
            "utf8",
            "-m",
            "cnequity.serve.ops.scheduled",
            "--config",
            str(config_path),
            "--scheduler-lock-dir",
            scheduler_lock_dir or str(meta_root.parent / "locks"),
        ]
        super().__init__(
            name,
            argv,
            working_directory=working_directory or os.getcwd(),
            control_lock=Path.home() / ".cnequity" / "scheduler.lock",
            stdout=meta_root / WEB_SCHEDULER / "timer.out.log",
            stderr=meta_root / WEB_SCHEDULER / "timer.err.log",
        )
        self.config_path = config_path
        self.meta_root = meta_root
        self.key = name.rsplit(".", 1)[1]

    def message(self, reason: str, **fields: object) -> str:
        return _(_MESSAGES[reason]).format(**fields)

    @property
    def kind(self) -> str:
        return {
            "launchd": "launchd",
            "task_scheduler": _("Windows Task Scheduler"),
            "cron": "cron",
        }.get(self.backend or "", _("unsupported"))

    def render(self) -> str:
        try:
            return super().render()
        except ScheduleError as exc:
            raise OpsError(str(exc)) from exc

    def apply(self, enabled: bool, artifact: str) -> None:
        try:
            super().apply(enabled, artifact)
        except ScheduleError as exc:
            raise OpsError(str(exc)) from exc
