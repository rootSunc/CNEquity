"""A current-user OS timer that runs a market's command every minute, one per lake.

The timer is a launchd agent on macOS, a Task Scheduler task on Windows and a
crontab line elsewhere. Each lake owns one entry, named by the market from the
lake's path (:func:`timer_name`); install, inspect and remove only ever touch
that entry, and a same-named entry that runs another program is left alone.

The timer only ticks. What a tick runs, and whether it already ran today, is
the market's business; :func:`claim_once` is the shared way to run something
once per key (a day, a session) however many ticks see it due.

Messages are English. A market that shows them in another language overrides
:meth:`Timer.message` (and :attr:`Timer.kind`); every error carries a stable
``reason`` for that.
"""

from __future__ import annotations

import hashlib
import json
import os
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from collections.abc import Sequence
from pathlib import Path
from xml.parsers.expat import ExpatError

from equitylake_core.files import write_json_atomic
from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock

__all__ = [
    "claim_once",
    "NS",
    "ScheduleError",
    "Timer",
    "timer_name",
]


def _windows_same(left: str | None, right: str | None) -> bool:
    """Whether two Windows paths name the same place, ignoring case and slash style."""
    if left is None or right is None:
        return left == right

    def canon(value: str) -> str:
        return value.strip().strip('"').replace("/", "\\").rstrip("\\").casefold()

    return canon(left) == canon(right)


NS = "http://schemas.microsoft.com/windows/2004/02/mit/task"
EVERY_MINUTE = [{"Minute": minute} for minute in range(60)]

#: English text for each error reason; ``{name}``-style fields come from the error.
MESSAGES = {
    "call_failed": "Cannot call the system scheduler ({name}).",
    "refused": "The system scheduler refused the request ({name}, exit code {returncode}).",
    "windows_user": "Cannot determine the current Windows user.",
    "cron_path": "cron paths cannot contain newlines or backslashes; use an ordinary path.",
    "crontab_call": "Cannot read the current user's crontab.",
    "crontab_read": (
        "Cannot read the current user's crontab; check permissions and the cron installation."
    ),
    "unavailable": "The current user cannot use the system scheduler.",
    "busy": (
        "Another lake of the current user is changing the system scheduler; try again shortly."
    ),
    "foreign": (
        "The program of the same-named system task does not match the current install; "
        "check it in the system scheduler first."
    ),
    "inactive": (
        "The system task was registered but could not be confirmed active "
        "(installed={installed}, active={active}, matches={matches}). {detail}"
    ),
}


class ScheduleError(RuntimeError):
    """The system scheduler cannot do what was asked; ``reason`` names why."""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def timer_name(prefix: str, path: Path) -> str:
    """``<prefix>.<16 hex>``: one name per lake, from its resolved, case-folded path."""
    identity = os.path.normcase(str(Path(path).resolve()))
    return f"{prefix}.{hashlib.sha256(identity.encode()).hexdigest()[:16]}"


def claim_once(path: Path, job: str, key: str) -> bool:
    """Record that *job* ran for *key*; False when it already had.

    *path* is a small JSON file of ``{job: key}``. A tick claims before it runs,
    so a run that takes longer than a minute, or two ticks at once, still run
    the job once per key.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(path.with_name(path.name + ".lock"), timeout=30, level=LockLevel.LEAF):
        try:
            claimed = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            claimed = {}
        except (OSError, ValueError):
            claimed = {}
        if not isinstance(claimed, dict):
            claimed = {}
        if claimed.get(job) == key:
            return False
        claimed[job] = key
        write_json_atomic(path, claimed)
        return True


class Timer:
    """The lake's own entry in the current user's system scheduler."""

    def __init__(
        self,
        name: str,
        argv: Sequence[str],
        *,
        working_directory: str,
        control_lock: Path,
        stdout: Path | None = None,
        stderr: Path | None = None,
    ):
        #: The entry's name: the launchd label, the task name, the crontab comment.
        self.name = name
        self.argv = list(argv)
        self.working_directory = working_directory
        #: One lock for the whole user: two lakes never edit the crontab at once.
        self.control_lock = Path(control_lock)
        #: Where launchd sends the command's output (other platforms keep their own).
        self.stdout = stdout
        self.stderr = stderr
        self.platform = sys.platform
        self.plist = Path.home() / "Library" / "LaunchAgents" / f"{name}.plist"

    # -- what a market may override to localize -------------------------------------

    def message(self, reason: str, **fields: object) -> str:
        return MESSAGES[reason].format(**fields)

    @property
    def kind(self) -> str:
        """The scheduler's name for people: launchd, Windows Task Scheduler, cron."""
        return {
            "launchd": "launchd",
            "task_scheduler": "Windows Task Scheduler",
            "cron": "cron",
        }.get(self.backend or "", "unsupported")

    # -- the platform ----------------------------------------------------------------

    @property
    def backend(self) -> str | None:
        if self.platform == "darwin":
            return "launchd"
        if self.platform == "win32":
            return "task_scheduler"
        return "cron" if self.platform.startswith("linux") else None

    def available(self) -> bool:
        commands = {
            "launchd": ("launchctl",),
            "task_scheduler": ("schtasks", "powershell"),
            "cron": ("crontab",),
        }.get(self.backend or "", ())
        return bool(commands) and all(shutil.which(item) for item in commands)

    def _fail(self, reason: str, **fields: object) -> ScheduleError:
        return ScheduleError(reason, self.message(reason, **fields))

    @staticmethod
    def environment() -> dict[str, str]:
        env = os.environ.copy()
        env["LC_ALL"] = "C"
        return env

    def run(self, argv: list[str], *, input: bytes | None = None) -> bytes:
        """Run a scheduler command; its output is never put in an error."""
        try:
            result = subprocess.run(
                argv, input=input, capture_output=True, env=self.environment(), timeout=15
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise self._fail("call_failed", name=type(exc).__name__) from exc
        if result.returncode:
            # OS diagnostics can contain credentials or paths from unrelated jobs.
            raise self._fail("refused", name=Path(argv[0]).name, returncode=result.returncode)
        return result.stdout

    # -- the entry -------------------------------------------------------------------

    def render(self) -> str:
        """The entry's definition: a plist, a task XML, or one crontab line."""
        if self.backend == "launchd":
            job = {
                "Label": self.name,
                "ProgramArguments": self.argv,
                "WorkingDirectory": self.working_directory,
                "StartCalendarInterval": EVERY_MINUTE,
                # A tick may start work that outlives it.
                "AbandonProcessGroup": True,
                # Without a type launchd throttles the job and all it starts: on
                # a busy machine a 1 s publish waited 29 s for the CPU. Not part
                # of ``matches``: an entry installed before this still works.
                "ProcessType": "Interactive",
                "EnvironmentVariables": {"PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"},
            }
            if self.stdout is not None:
                job["StandardOutPath"] = str(self.stdout)
            if self.stderr is not None:
                job["StandardErrorPath"] = str(self.stderr)
            return plistlib.dumps(job).decode()
        if self.backend == "task_scheduler":
            return self._render_task()
        # cron interprets % even within shell quotes. Escape after shell quoting.
        if any(
            "\n" in value or "\r" in value or "\\" in value
            for value in [*self.argv, self.working_directory]
        ):
            raise self._fail("cron_path")
        command = (
            f"cd {shlex.quote(self.working_directory)} && exec " + shlex.join(self.argv)
        ).replace("%", r"\%")
        return f"* * * * * {command} # {self.name}\n"

    def _render_task(self) -> str:
        ET.register_namespace("", NS)
        task = ET.Element(f"{{{NS}}}Task", version="1.2")

        def child(parent, tag, value=None, **attrs):
            node = ET.SubElement(parent, f"{{{NS}}}{tag}", attrs)
            node.text = value
            return node

        trigger = child(child(task, "Triggers"), "TimeTrigger")
        repeat = child(trigger, "Repetition")
        child(repeat, "Interval", "PT1M")
        child(repeat, "StopAtDurationEnd", "false")
        child(trigger, "StartBoundary", "2000-01-01T00:00:00")
        child(trigger, "Enabled", "true")
        principal = child(child(task, "Principals"), "Principal", id="User")
        sid = self.run(["whoami", "/user", "/fo", "csv", "/nh"]).decode("utf-8", "replace")
        match = re.search(r"S-1-\d+(?:-\d+)+", sid)
        if match is None:
            raise self._fail("windows_user")
        child(principal, "UserId", match.group())
        child(principal, "LogonType", "InteractiveToken")
        child(principal, "RunLevel", "LeastPrivilege")
        settings = child(task, "Settings")
        for tag, value in {
            "MultipleInstancesPolicy": "IgnoreNew",
            "DisallowStartIfOnBatteries": "false",
            "StopIfGoingOnBatteries": "false",
            "StartWhenAvailable": "true",
            "Enabled": "true",
            "ExecutionTimeLimit": "PT0S",
        }.items():
            child(settings, tag, value)
        action = child(child(task, "Actions", Context="User"), "Exec")
        child(action, "Command", self.argv[0])
        child(action, "Arguments", subprocess.list2cmdline(self.argv[1:]))
        child(action, "WorkingDirectory", self.working_directory)
        return ET.tostring(task, encoding="unicode")

    def _crontab(self) -> str:
        try:
            result = subprocess.run(
                ["crontab", "-l"], capture_output=True, env=self.environment(), timeout=15
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise self._fail("crontab_call") from exc
        if result.returncode:
            if result.returncode == 1 and b"no crontab for" in result.stderr.lower():
                return ""
            raise self._fail("crontab_read")
        return result.stdout.decode("utf-8")

    def _windows_xml(self) -> str:
        # Enumerate with Stop so lack of permission is never mistaken for absence.
        script = (
            "$ErrorActionPreference='Stop'; [Console]::OutputEncoding="
            "[System.Text.UTF8Encoding]::new(); $t=Get-ScheduledTask -TaskPath '\\' | "
            f"Where-Object {{$_.TaskName -eq '{self.name}'}}; "
            "if($t){Export-ScheduledTask -TaskName $t.TaskName -TaskPath '\\'}"
        )
        return (
            self.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", script])
            .decode("utf-8-sig")
            .strip()
        )

    def observe(self) -> dict:
        """What the scheduler holds under this name, without changing anything.

        ``installed``: an entry exists (None when it could not be read);
        ``owned``: it runs this command; ``matches``: it is exactly what
        :meth:`render` gives; ``active``: the scheduler will fire it.
        """
        if not self.available():
            return {
                "available": False,
                "installed": False,
                "active": False,
                "matches": False,
                "fingerprint": None,
                "error": self.message("unavailable"),
            }
        windows_state = ""
        try:
            if self.backend == "launchd":
                content = self.plist.read_text() if self.plist.exists() else ""
                installed = bool(content)
                job = plistlib.loads(content.encode()) if installed else {}
                owned = (
                    installed
                    and job.get("ProgramArguments") == self.argv
                    and job.get("WorkingDirectory") == self.working_directory
                    and job.get("AbandonProcessGroup") is True
                )
                matches = owned and job.get("StartCalendarInterval") == EVERY_MINUTE
                # print returns nonzero for an unloaded service; no mutations.
                result = subprocess.run(
                    ["launchctl", "print", f"gui/{os.getuid()}/{self.name}"],
                    capture_output=True,
                    timeout=15,
                )
                active = result.returncode == 0
            elif self.backend == "task_scheduler":
                content = self._windows_xml()
                installed = bool(content)
                # An empty task when there is none, so every lookup below finds nothing.
                root = ET.fromstring(content or f'<Task xmlns="{NS}"/>')
                command = root.findtext(f".//{{{NS}}}Command")
                arguments = root.findtext(f".//{{{NS}}}Arguments")
                directory = root.findtext(f".//{{{NS}}}WorkingDirectory")
                owned = (
                    installed
                    and _windows_same(command, self.argv[0])
                    and arguments == subprocess.list2cmdline(self.argv[1:])
                    and _windows_same(directory, self.working_directory)
                    and root.findtext(f".//{{{NS}}}ExecutionTimeLimit") == "PT0S"
                    and root.findtext(f".//{{{NS}}}LogonType") == "InteractiveToken"
                    and root.findtext(f".//{{{NS}}}RunLevel") == "LeastPrivilege"
                    and len(root.findall(f"{{{NS}}}Actions/{{{NS}}}Exec")) == 1
                )
                matches = (
                    owned and root.findtext(f".//{{{NS}}}Repetition/{{{NS}}}Interval") == "PT1M"
                )
                enabled = root.findtext(f"{{{NS}}}Settings/{{{NS}}}Enabled")
                trigger = root.findtext(f"{{{NS}}}Triggers/{{{NS}}}TimeTrigger/{{{NS}}}Enabled")
                active = installed and enabled != "false" and trigger != "false"
                windows_state = (
                    f"enabled={enabled or 'true'}, trigger={trigger or 'true'}, "
                    f"account={root.findtext(f'.//{{{NS}}}UserId') or '-'}"
                )
            else:
                table = self._crontab()
                content = "".join(
                    line + "\n"
                    for line in table.splitlines()
                    if line.rstrip().endswith(f"# {self.name}")
                )
                installed = bool(content)
                matches = content == self.render()
                expected = self.render().split(maxsplit=5)[5]
                lines = content.splitlines()
                owned = (
                    len(lines) == 1
                    and len(lines[0].split(maxsplit=5)) == 6
                    and lines[0].split(maxsplit=5)[5] == expected.rstrip("\n")
                )
                active = installed
            observed = {
                "available": True,
                "installed": installed,
                "active": active,
                "matches": bool(matches),
                "owned": bool(owned),
                "fingerprint": hashlib.sha256((content + str(active)).encode()).hexdigest(),
                "error": None,
            }
            if self.backend == "task_scheduler":
                observed["state"] = windows_state
            return observed
        except (
            ScheduleError,
            OSError,
            ValueError,
            ET.ParseError,
            ExpatError,
            subprocess.TimeoutExpired,
        ) as exc:
            return {
                "available": True,
                "installed": None,
                "active": False,
                "matches": False,
                "fingerprint": None,
                "error": str(exc),
            }

    def installed_argv(self) -> list[str] | None:
        """The command the entry under this name runs, read back; None when there is none.

        For showing, and for a market that does not know the exact command it
        installed (a pinned path, an option). Windows arguments are split for
        display only.
        """
        try:
            if self.backend == "launchd":
                if not self.plist.exists():
                    return None
                job = plistlib.loads(self.plist.read_bytes())
                return list(job.get("ProgramArguments") or []) or None
            if self.backend == "task_scheduler":
                content = self._windows_xml()
                if not content:
                    return None
                root = ET.fromstring(content)
                command = root.findtext(f".//{{{NS}}}Command") or ""
                arguments = root.findtext(f".//{{{NS}}}Arguments") or ""
                return [command, *shlex.split(arguments, posix=False)]
            if self.backend == "cron":
                for line in self._crontab().splitlines():
                    if line.rstrip().endswith(f"# {self.name}") and " && exec " in line:
                        command = line.split(" && exec ", 1)[1].rstrip()
                        command = command.removesuffix(f"# {self.name}").replace(r"\%", "%")
                        return shlex.split(command)
        except (ScheduleError, OSError, ValueError, ET.ParseError, ExpatError):
            return None
        return None

    def install(self) -> None:
        self.apply(True, self.render())

    def remove(self) -> None:
        self.apply(False, "")

    def definition(self) -> str | None:
        """The entry as the scheduler holds it, in the form :meth:`apply` takes; None when absent."""
        if self.backend == "launchd":
            return self.plist.read_text(encoding="utf-8") if self.plist.exists() else None
        if self.backend == "task_scheduler":
            return self._windows_xml() or None
        for line in self._crontab().splitlines():
            if line.rstrip().endswith(f"# {self.name}"):
                return line + "\n"
        return None

    def replace(self, argv: Sequence[str]) -> None:
        """Run *argv* from now on, confirmed active; on any failure keep the present entry.

        ``self.argv`` must be what the present entry runs, if there is one. When
        the new entry cannot be confirmed, the old definition goes back in as it
        was and the error is raised; an entry that was not active stays out.
        """
        before = self.observe()
        if before["error"]:
            raise ScheduleError("observe", before["error"])
        old, new = self.argv, list(argv)
        saved = self.definition() if before["installed"] else None
        if saved is not None and not before.get("owned", before["matches"]):
            raise self._fail("foreign")
        try:
            if saved is not None and new != old:
                self.remove()
            self.argv = new
            self.install()
            seen = self.observe()
            if not (seen["active"] and seen["matches"]):
                detail = " ".join(str(seen[k]) for k in ("state", "error") if seen.get(k))
                raise self._fail(
                    "inactive",
                    installed=seen["installed"],
                    active=seen["active"],
                    matches=seen["matches"],
                    detail=detail,
                )
        except BaseException:
            try:
                self.remove()  # whichever of the two is in, under the command it has
            except Exception:  # noqa: BLE001 - the restore below is what matters
                pass
            self.argv = old
            if saved is not None and before["active"]:
                self.apply(True, saved)
            raise

    def apply(self, enabled: bool, artifact: str) -> None:
        """Install *artifact* (a :meth:`render` result) as the entry, or remove it."""
        try:
            with exclusive_lock(self.control_lock, blocking=False, level=LockLevel.JOB):
                self._apply(enabled, artifact)
        except LockUnavailable as exc:
            raise self._fail("busy") from exc

    def _apply(self, enabled: bool, artifact: str) -> None:
        observed = self.observe()
        if observed["error"]:
            raise ScheduleError("observe", observed["error"])
        if observed["installed"] and not observed.get("owned", observed["matches"]):
            raise self._fail("foreign")
        if self.backend == "launchd":
            service = f"gui/{os.getuid()}/{self.name}"
            if observed["active"]:
                self.run(["launchctl", "bootout", service])
            if not enabled:
                self.plist.unlink(missing_ok=True)
                return
            for log in (self.stdout, self.stderr):
                if log is not None:
                    log.parent.mkdir(parents=True, exist_ok=True)
            self.plist.parent.mkdir(parents=True, exist_ok=True)
            self.plist.write_text(artifact, encoding="utf-8")
            self.run(["launchctl", "enable", service])
            self.run(["launchctl", "bootstrap", f"gui/{os.getuid()}", str(self.plist)])
        elif self.backend == "task_scheduler":
            if not enabled:
                if observed["installed"]:
                    self.run(["schtasks", "/Delete", "/TN", self.name, "/F"])
                return
            with tempfile.TemporaryDirectory() as folder:
                xml = Path(folder) / "task.xml"
                xml.write_text(artifact, encoding="utf-16")
                self.run(["schtasks", "/Create", "/TN", self.name, "/XML", str(xml), "/F"])
        else:
            table = self._crontab()
            lines = [
                line
                for line in table.splitlines(keepends=True)
                if not line.rstrip().endswith(f"# {self.name}")
            ]
            content = "".join(lines)
            if enabled:
                content = content.rstrip("\n") + "\n" + artifact
            self.run(["crontab", "-"], input=content.encode("utf-8"))
