"""Which locks are held right now, and by whom.

The kernel is the only judge of whether a lock is held, so :func:`held_locks`
asks it: every lock file under the given places is tried without waiting, and
the ones that refuse are held. The holder is named from the lock's holder
note when it has one; otherwise from the operating system: ``/proc/locks`` on
Linux names the process that holds the lock, and ``lsof`` on macOS names the
processes that have the file open (a waiter has it open too).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from equitylake_core.lock import describe_holder, is_locked

__all__ = ["HeldLock", "held_locks"]

_LSOF_TIMEOUT = 10.0


@dataclass(frozen=True)
class HeldLock:
    """One lock some process holds."""

    path: Path
    #: From the holder note left beside the lock, when it keeps one.
    holder: str | None = None
    #: From the operating system: ``pid N (command)`` for each process.
    processes: tuple[str, ...] = ()
    #: True when ``processes`` are the holders (Linux), False when they are
    #: only the processes with the file open (macOS).
    exact: bool = False
    #: Last modification of the lock file; a source slot touches it per grant.
    modified: datetime | None = field(default=None, compare=False)


def _lock_files(place: Path, recursive: bool) -> Iterator[Path]:
    if place.is_file():
        if place.suffix == ".lock":
            yield place
        return
    if not place.is_dir():
        return
    found = place.rglob("*.lock") if recursive else place.glob("*.lock")
    for path in found:
        if path.is_file():
            yield path


def held_locks(
    places: Iterable[Path | str],
    *,
    shallow: Iterable[Path | str] = (),
) -> list[HeldLock]:
    """Every held lock under *places* (searched recursively) and *shallow*
    (their own lock files only), in path order. Nothing waits and nothing is
    created; a lock taken between two probes may be missed."""
    paths: set[Path] = set()
    for place in places:
        paths.update(_lock_files(Path(place), recursive=True))
    for place in shallow:
        paths.update(_lock_files(Path(place), recursive=False))
    held = sorted(path for path in paths if is_locked(path))
    owners, exact = _os_owners(held)
    result = []
    for path in held:
        try:
            modified = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        except OSError:
            modified = None
        result.append(
            HeldLock(
                path=path,
                holder=describe_holder(path),
                processes=tuple(owners.get(path, ())),
                exact=exact,
                modified=modified,
            )
        )
    return result


def _os_owners(paths: list[Path]) -> tuple[dict[Path, list[str]], bool]:
    if not paths:
        return {}, False
    if sys.platform.startswith("linux") and os.path.exists("/proc/locks"):
        return _proc_locks(paths), True
    if sys.platform == "darwin" and shutil.which("lsof"):
        return _lsof(paths), False
    return {}, False


def _command(pid: int) -> str:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return ""
    return raw.replace(b"\0", b" ").decode("utf-8", "replace").strip()


def _describe(pid: int, command: str) -> str:
    return f"pid {pid} ({command})" if command else f"pid {pid}"


def _proc_locks(paths: list[Path]) -> dict[Path, list[str]]:
    by_inode: dict[tuple[int, int, int], Path] = {}
    for path in paths:
        try:
            st = path.stat()
        except OSError:
            continue
        by_inode[(os.major(st.st_dev), os.minor(st.st_dev), st.st_ino)] = path
    owners: dict[Path, list[str]] = {}
    try:
        lines = Path("/proc/locks").read_text().splitlines()
    except OSError:
        return owners
    for line in lines:
        # "1: FLOCK  ADVISORY  WRITE 1234 08:01:5678 0 EOF"; a waiter's line
        # carries "->" after the number and is not a holder.
        fields = line.split()
        if len(fields) < 6 or fields[1] == "->":
            continue
        try:
            pid = int(fields[4])
            major, minor, inode = fields[5].split(":")
            key = (int(major, 16), int(minor, 16), int(inode))
        except ValueError:
            continue
        path = by_inode.get(key)
        if path is not None and pid > 0:
            owners.setdefault(path, []).append(_describe(pid, _command(pid)))
    return owners


def _lsof(paths: list[Path]) -> dict[Path, list[str]]:
    try:
        out = subprocess.run(
            ["lsof", "-w", "-F", "pcn", "--", *map(str, paths)],
            capture_output=True,
            text=True,
            timeout=_LSOF_TIMEOUT,
            check=False,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    wanted = {str(path.resolve()): path for path in paths}
    wanted.update({str(path): path for path in paths})
    owners: dict[Path, list[str]] = {}
    pid, command = 0, ""
    for line in out.splitlines():
        tag, value = line[:1], line[1:]
        if tag == "p":
            pid, command = int(value), ""
        elif tag == "c":
            command = value
        elif tag == "n":
            path = wanted.get(value) or wanted.get(str(Path(value).resolve()))
            if path is not None and pid != os.getpid():
                described = _describe(pid, command)
                if described not in owners.setdefault(path, []):
                    owners[path].append(described)
    return owners
