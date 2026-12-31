"""Which code is running, and a fixed install of it for scheduled runs.

A run names the code that did it: each package's version and the commit it was
installed from. A package installed from git names its commit; one running
from a checkout in editable mode names the checkout's commit, marked
``+edits`` when the checkout has uncommitted changes (they run too).

A timer that runs an editable checkout runs whatever the checkout holds at that
minute, half-made edits included. :func:`pin` installs the checkout's current
commit as a ``uv tool`` instead, with the versions the commit's ``uv.lock``
pins, and returns that install's command: edits made afterwards, committed or
not, do not reach scheduled runs until the market pins again.

Each commit gets its own folder (``<uv tool dir>/../tool-pins/<package>/<commit>``) and
is never rebuilt in place: a run started from the previous pin keeps importing
its own files while a new pin is made (reinstalling one folder broke imports in
a running process). The newest :data:`KEEP` pins of a package stay, and so does
any older one a process still runs from or one of the user's timers names: a
timer is idle between its runs, so no process gives it away.
"""

from __future__ import annotations

import json
import os
import plistlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path
from urllib.parse import unquote, urlsplit

__all__ = [
    "editable",
    "installed",
    "installed_from",
    "check_command",
    "InstallError",
    "pin",
    "Pinned",
]


#: Pins of a package always kept on disk: the new one and the one before it.
KEEP = 2


class InstallError(RuntimeError):
    """A fixed install cannot be made here."""


def _git(folder: Path, *arguments: str) -> str | None:
    try:
        done = subprocess.run(
            ["git", "-C", str(folder), *arguments],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


def _origin(name: str) -> dict | None:
    try:
        source = distribution(name).read_text("direct_url.json")
    except PackageNotFoundError:
        return None
    return json.loads(source) if source else None


def _file_uri_to_text(url: str, *, windows: bool) -> str | None:
    """Convert a ``file:`` URI (RFC 8089 / PEP 610) to a filesystem path string."""
    parsed = urlsplit(url)
    if parsed.scheme.lower() != "file":
        return None
    netloc = unquote(parsed.netloc)
    path = unquote(parsed.path)
    is_local = not netloc or netloc.lower() == "localhost"
    if not windows:
        if not is_local or not path:
            return None
        return path
    if not is_local:
        return f"\\\\{netloc}" + path.replace("/", "\\")
    if path.startswith("///"):
        rest = path.lstrip("/").replace("/", "\\")
        return f"\\\\{rest}" if rest else None
    if path.startswith("//"):
        return path.replace("/", "\\")
    rest = path[1:] if path.startswith("/") else path
    if (
        len(rest) >= 2
        and rest[0].isascii()
        and rest[0].isalpha()
        and rest[1] in (":", "|")
        and (len(rest) == 2 or rest[2] in ("/", "\\"))
    ):
        tail = rest[2:].replace("/", "\\") or "\\"
        return f"{rest[0]}:{tail}"
    if not path:
        return None
    return path.replace("/", "\\")


def _file_uri_to_path(url: str) -> Path | None:
    text = _file_uri_to_text(url, windows=sys.platform == "win32")
    return Path(text) if text is not None else None


def editable(name: str) -> Path | None:
    """The checkout *name* runs from in editable mode, if it does."""
    origin = _origin(name)
    if not origin or not (origin.get("dir_info") or {}).get("editable"):
        return None
    url = origin.get("url")
    return _file_uri_to_path(url) if isinstance(url, str) else None


def installed(name: str) -> str:
    """``<version>@<commit>``, or just the version when the source is not known."""
    try:
        version = distribution(name).version
    except PackageNotFoundError:
        return "not installed"
    origin = _origin(name) or {}
    commit = None
    vcs = origin.get("vcs_info") or {}
    if vcs.get("commit_id"):
        commit = str(vcs["commit_id"])[:12]
    elif (origin.get("dir_info") or {}).get("editable"):
        url = origin.get("url")
        folder = _file_uri_to_path(url) if isinstance(url, str) else None
        if folder is not None:
            head = _git(folder, "rev-parse", "HEAD")
            if head:
                edits = _git(folder, "status", "--porcelain", "--untracked-files=no")
                commit = head.strip()[:12] + ("+edits" if edits else "")
    return f"{version}@{commit}" if commit else version


def script_path(script: str) -> str:
    """The absolute path of this installation's *script* command."""
    here = Path(sys.argv[0]).resolve()
    if here.stem == script and here.is_file():
        return str(here)
    found = shutil.which(script)
    if found is None:
        raise InstallError(f"cannot find the {script} command to schedule")
    return str(Path(found).resolve())


@dataclass(frozen=True)
class Pinned:
    #: The command the timer runs.
    executable: str
    #: The commit installed for it; None when this installation is not a checkout.
    commit: str | None = None
    #: The checkout had uncommitted changes, which the installed copy leaves out.
    edits: bool = False


def tool_install(
    uv: str, package: str, checkout: Path, commit: str, constraints: Path
) -> list[str]:
    """The ``uv tool install`` of *commit* of *checkout*, held to *constraints*."""
    return [
        uv,
        "tool",
        "install",
        "--force",
        "--python",
        f"{sys.version_info.major}.{sys.version_info.minor}",
        "--constraints",
        str(constraints),
        f"{package} @ git+{checkout.resolve().as_uri()}@{commit}",
    ]


def tool_script(tools: Path, package: str, script: str) -> Path:
    """Where ``uv tool install`` puts *package*'s *script*."""
    if sys.platform == "win32":
        return tools / package / "Scripts" / f"{script}.exe"
    return tools / package / "bin" / script


def _run(arguments: list[str], env: dict[str, str] | None = None) -> str:
    done = subprocess.run(
        arguments,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        env={**os.environ, **env} if env else None,
    )
    if done.returncode != 0:
        raise InstallError(f"{' '.join(arguments)}: {(done.stderr or done.stdout).strip()}")
    return done.stdout


def pin(package: str, script: str, *, unpinned: tuple[str, ...] = ()) -> Pinned:
    """The command to schedule: this one, or from a checkout a fixed install of its commit.

    *unpinned* names locked packages whose source the commit's own
    ``pyproject.toml`` gives (a core pinned by git revision), so they are left
    out of the constraints.
    """
    checkout = editable(package)
    if checkout is None:
        return Pinned(script_path(script))
    uv = shutil.which("uv")
    if uv is None:
        raise InstallError(f"uv is needed to install a fixed copy of this {package} checkout")
    head = _git(checkout, "rev-parse", "HEAD")
    if not head:
        raise InstallError(f"cannot read the commit of {checkout}")
    commit = head.strip()
    edits = bool((_git(checkout, "status", "--porcelain", "--untracked-files=no") or "").strip())
    # Beside uv's tool folder, not in it: uv reads every folder there as a tool.
    pins = Path(_run([uv, "tool", "dir"]).strip()).parent / "tool-pins" / package
    folder = pins / commit[:12]
    executable = tool_script(folder, package, script)
    if not executable.is_file():
        shutil.rmtree(folder, ignore_errors=True)
        try:
            _install(uv, package, checkout, commit, folder, unpinned)
        except InstallError:
            shutil.rmtree(folder, ignore_errors=True)
            raise
        if not executable.is_file():
            raise InstallError(f"uv installed {package}, but {executable} is not there")
    _mark_used(folder, pins)
    _prune(pins, keep=folder)
    return Pinned(str(executable), commit[:12], edits)


def _install(
    uv: str, package: str, checkout: Path, commit: str, folder: Path, unpinned: tuple[str, ...]
) -> None:
    with tempfile.TemporaryDirectory() as scratch:
        tree = Path(scratch) / "tree"
        archive = Path(scratch) / "tree.tar"
        _run(["git", "-C", str(checkout), "archive", "--format=tar", "-o", str(archive), commit])
        with tarfile.open(archive) as bundle:
            bundle.extractall(tree, filter="data")
        constraints = Path(scratch) / "constraints.txt"
        # The commit's lock, not the working tree's.
        export = [uv, "export", "--frozen", "--no-dev", "--no-emit-project", "--no-hashes"]
        for name in unpinned:
            export += ["--no-emit-package", name]
        _run([*export, "--project", str(tree), "-o", str(constraints)])
        # Its own folder, and its command links kept inside it, off the user's PATH.
        env = {"UV_TOOL_DIR": str(folder), "UV_TOOL_BIN_DIR": str(folder / "links")}
        _run(tool_install(uv, package, checkout, commit, constraints), env)


def _mark_used(folder: Path, pins: Path) -> None:
    """Record *folder* as used more recently than every other pin.

    Directory mtimes can stay put when two pins land in the same clock tick.
    Pruning then follows directory order and can drop the newer pin.
    """
    folder.touch()
    newest_other = 0
    for entry in pins.iterdir():
        if entry.is_dir() and entry != folder:
            newest_other = max(newest_other, entry.stat().st_mtime_ns)
    current = folder.stat().st_mtime_ns
    if current <= newest_other:
        stamp = newest_other + 1
        os.utime(folder, ns=(stamp, stamp))


def _prune(pins: Path, *, keep: Path) -> None:
    """Remove all but the newest :data:`KEEP` pins in *pins*; never *keep* or one in use.

    In use means a process runs from it or a timer of this user names it. When
    either cannot be listed, nothing is removed.
    """
    found = sorted(
        (entry for entry in pins.iterdir() if entry.is_dir()),
        key=lambda entry: entry.stat().st_mtime_ns,
        reverse=True,
    )
    old = [entry for entry in found[KEEP:] if entry != keep]
    if not old:
        return
    timers = _scheduled_commands()
    if timers is None:
        return
    old = [entry for entry in old if not _named_in(timers, entry)]
    if sys.platform == "win32":
        for entry in old:
            # Windows refuses to rename a folder with a running program in it.
            aside = entry.with_name(f"{entry.name}.old")
            try:
                entry.rename(aside)
            except OSError:
                continue
            shutil.rmtree(aside, ignore_errors=True)
        return
    commands = _running_commands()
    if commands is None:
        return
    for entry in old:
        if not _named_in(commands, entry):
            shutil.rmtree(entry, ignore_errors=True)


def _named_in(commands: str, folder: Path) -> bool:
    """Whether *commands* holds a path inside *folder*."""
    if sys.platform == "win32":
        commands = commands.casefold()
    return any(
        (f"{path}{os.sep}".casefold() if sys.platform == "win32" else f"{path}{os.sep}") in commands
        for path in {folder, folder.resolve()}
    )


def _scheduled_commands() -> str | None:
    """What this user's timers run, or None when they cannot be listed."""
    if sys.platform == "darwin":
        return _launch_agents(Path.home() / "Library" / "LaunchAgents")
    if sys.platform == "win32":
        script = (
            "$ErrorActionPreference='Stop'; [Console]::OutputEncoding="
            "[System.Text.UTF8Encoding]::new(); Get-ScheduledTask | ForEach-Object "
            '{$_.Actions} | ForEach-Object {"$($_.Execute) $($_.Arguments)"}'
        )
        return _listing(["powershell", "-NoProfile", "-NonInteractive", "-Command", script])
    if shutil.which("crontab") is None:
        return ""
    return _listing(["crontab", "-l"], empty="no crontab for")


def _launch_agents(folder: Path) -> str | None:
    found = []
    try:
        for path in folder.glob("*.plist"):
            raw = path.read_bytes()
            try:
                job = plistlib.loads(raw)
                found.append(json.dumps(job, default=str, ensure_ascii=False))
            except Exception:  # noqa: BLE001 - another program's broken file; its text still counts
                found.append(raw.decode("utf-8", errors="replace"))
    except OSError:
        return None
    return "\n".join(found)


def _listing(arguments: list[str], *, empty: str | None = None) -> str | None:
    """A command's output; "" when it fails saying *empty*, None when it fails otherwise."""
    try:
        done = subprocess.run(
            arguments,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
            env={**os.environ, "LC_ALL": "C"},
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if done.returncode == 0:
        return done.stdout
    return "" if empty is not None and empty in done.stderr.lower() else None


def _running_commands() -> str | None:
    """Every process's command line, or None when they cannot be listed."""
    try:
        done = subprocess.run(
            ["ps", "-e", "-ww", "-o", "args="],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


def check_command(argv: Sequence[str], *, timeout: float = 300) -> None:
    """Run *argv*, a market's own check that this install can read its lake.

    For a new install, before a timer starts to run it. Raises
    :class:`InstallError` with the end of what it printed.
    """
    try:
        done = subprocess.run(
            list(argv),
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise InstallError(f"the new install did not answer: {exc}") from exc
    if done.returncode != 0:
        said = [line for line in (done.stderr or done.stdout).splitlines() if line.strip()]
        why = said[-1].strip() if said else f"exit code {done.returncode}"
        raise InstallError(f"the new install cannot read the lake: {why}")


def installed_from(executable: str, package: str) -> str | None:
    """The version and commit of *package* that the command *executable* runs."""
    folder = Path(executable).parent
    python = folder / ("python.exe" if sys.platform == "win32" else "python")
    if not python.is_file():
        return None
    # Self-contained: the install may predate this module.
    probe = (
        "import json, sys; from importlib.metadata import distribution\n"
        "d = distribution(sys.argv[1]); o = json.loads(d.read_text('direct_url.json') or '{}')\n"
        "c = (o.get('vcs_info') or {}).get('commit_id')\n"
        "print(d.version + ('@' + c[:12] if c else ''))"
    )
    try:
        done = subprocess.run(
            [str(python), "-X", "utf8", "-c", probe, package],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return (done.stdout.strip() or None) if done.returncode == 0 else None
