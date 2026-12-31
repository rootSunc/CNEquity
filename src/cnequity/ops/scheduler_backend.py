"""The lake's current-user OS timer: the core timer with CNEquity's command and messages."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from cnequity.i18n import N_, _
from cnequity.meta_layout import WEB_SCHEDULER
from cnequity.ops.catalog import OpsError
from equitylake_core.app.install import InstallError, check_command, editable, pin
from equitylake_core.app.schedule import NS, ScheduleError, Timer, timer_name

__all__ = ["NS", "SchedulerBackend", "check_install", "scheduled_python"]


def scheduled_python() -> str:
    """The python the timer runs: this one, or from a checkout a fixed install of its commit.

    A timer that ran the checkout's own venv ran whatever the checkout held at
    that minute; half-made edits made it fail to import (16 times in three
    weeks). An installed copy (pip, uv tool) is already fixed and runs as is.
    """
    if editable("cnequity") is None:
        # Keep the venv executable path: resolving its symlink loses the venv.
        return os.path.abspath(sys.executable)
    try:
        pinned = pin("cnequity", "cne", unpinned=("equitylake-core",))
    except InstallError as exc:
        raise OpsError(
            _("Cannot install a fixed copy of this checkout for the timer: {exc}").format(exc=exc)
        ) from exc
    # The python beside the pinned command, not resolved (that loses the venv).
    return str(Path(pinned.executable).with_name(Path(sys.executable).name))


def check_install(python: str, config_path: Path) -> None:
    """Refuse a *python* whose cnequity cannot load this config and read its lake."""
    argv = [python, "-X", "utf8", "-m", "cnequity.ops.scheduled", "--config", str(config_path)]
    try:
        check_command([*argv, "--check"])
    except InstallError as exc:
        raise OpsError(_("The timer was not changed: {exc}").format(exc=exc)) from exc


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
    "inactive": N_(
        "The system task was registered but could not be confirmed active (installed={installed}, active={active}, matches={matches}). {detail}"
    ),
}


#: Arguments older versions put on the timer's command, each with one value,
#: that the scheduled entry point no longer takes. ``--scheduler-lock-dir``
#: went with the scheduler lock (the job queue decides what runs).
RETIRED_ARGUMENTS = ("--scheduler-lock-dir",)


def _current(arguments: list[str]) -> list[str]:
    """*arguments* without the retired ones and their values."""
    out: list[str] = []
    skip = False
    for argument in arguments:
        if skip:
            skip = False
        elif argument in RETIRED_ARGUMENTS:
            skip = True
        else:
            out.append(argument)
    return out


class SchedulerBackend(Timer):
    def __init__(
        self,
        config_path: Path,
        meta_root: Path,
        *,
        working_directory: str | None = None,
    ):
        name = timer_name("com.cnequity.web", meta_root)
        # This process's python until apply() pins one; observe() adopts the installed one.
        argv = [
            os.path.abspath(sys.executable),
            "-X",
            "utf8",
            "-m",
            "cnequity.serve.ops.scheduled",
            "--config",
            str(config_path),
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
        self._arguments = argv[1:]

    def use_python(self, python: str) -> None:
        self.argv = [python, *self._arguments]

    def observe(self) -> dict:
        """As the core's, with the installed entry's own python when it runs this command.

        A pinned timer runs a python other than this process's; it is still ours
        when everything after the python matches. One an older version wrote
        with arguments since retired (:data:`RETIRED_ARGUMENTS`) is ours too,
        and does not match, so installing again rewrites it without them.
        """
        found = self.installed_argv()
        if found and found[0] != self.argv[0]:
            mine = self.argv
            self.use_python(found[0])
            seen = super().observe()
            if seen.get("owned"):
                return seen
            self.argv = mine
        if found and found[1:] != self._arguments and _current(found[1:]) == self._arguments:
            mine = self.argv
            self.argv = found
            seen = super().observe()
            self.argv = mine
            if seen.get("owned"):
                return {**seen, "matches": False}
        return super().observe()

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
