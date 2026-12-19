"""Where file locks work: one kernel, and a filesystem that keeps its locks.

A file lock is kept by the kernel that granted it. Processes under one kernel
(the host, or every container of one Docker VM) see each other's locks; a
process under another kernel may not. On macOS, Docker Desktop and OrbStack
bind mounts and their NFS volume share pass no locks from the host to a
container, so a `cne` on the host and one in a container can both "hold" the
lake lock. NFSv4 between Linux hosts does pass them.

Two checks follow from that:

* :func:`record_kernel` notes, per run, which kernel ran it and when; two
  kernels whose activity overlaps (:func:`overlapping_kernels`) used one data
  root at the same time. A reboot starts a new kernel after the old one
  stops, so it never overlaps.
* :func:`self_test` checks a directory on this kernel: a lock a child process
  holds must be seen, and freed the moment the child is killed.
"""

from __future__ import annotations

import ctypes
import json
import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path

__all__ = [
    "KernelUse",
    "SelfTest",
    "filesystem_type",
    "kernel_id",
    "overlapping_kernels",
    "record_kernel",
    "self_test",
    "SHARED_FILESYSTEMS",
]

#: Filesystem types whose locks may not reach every process that mounts them.
SHARED_FILESYSTEMS = frozenset(
    {
        "nfs",
        "nfs4",
        "smbfs",
        "cifs",
        "smb3",
        "afpfs",
        "webdav",
        "9p",
        "virtiofs",
        "fakeowner",
        "grpcfuse",
        "osxfs",
        "vboxsf",
        "prl_fs",
    }
)

#: Kernels not seen for this long are dropped from the record.
KEEP_DAYS = 30


@cache
def kernel_id() -> str:
    """An id for the running kernel: shared by every container of one VM,
    new on every boot."""
    if sys.platform.startswith("linux"):
        try:
            return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        except OSError:
            pass
    elif sys.platform == "darwin":
        try:
            libc = ctypes.CDLL(None)
            size = ctypes.c_size_t(64)
            buffer = ctypes.create_string_buffer(64)
            if libc.sysctlbyname(b"kern.bootsessionuuid", buffer, ctypes.byref(size), None, 0) == 0:
                return buffer.value.decode().lower()
        except (OSError, AttributeError):
            pass
    elif sys.platform == "win32":
        try:
            ticks = ctypes.windll.kernel32.GetTickCount64
            ticks.restype = ctypes.c_ulonglong
            booted = int(time.time() - ticks() / 1000) // 60
            return f"{socket.gethostname()}-{booted}"
        except (OSError, AttributeError):
            pass
    return socket.gethostname()


@dataclass(frozen=True)
class KernelUse:
    kernel: str
    host: str
    platform: str
    first_seen: datetime
    last_seen: datetime


def _kernels_dir(lock_dir: Path) -> Path:
    return Path(lock_dir) / "kernels"


def _read(path: Path) -> KernelUse | None:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        return KernelUse(
            kernel=str(record["kernel"]),
            host=str(record.get("host", "")),
            platform=str(record.get("platform", "")),
            first_seen=datetime.fromisoformat(record["first_seen"]),
            last_seen=datetime.fromisoformat(record["last_seen"]),
        )
    except (OSError, ValueError, KeyError, TypeError):
        return None


def record_kernel(lock_dir: Path | str, *, now: datetime | None = None) -> None:
    """Note that this kernel is using *lock_dir* now. Never raises."""
    now = now or datetime.now(timezone.utc)
    directory = _kernels_dir(Path(lock_dir))
    me = kernel_id()
    path = directory / f"{''.join(c if c.isalnum() or c in '-_' else '_' for c in me)}.json"
    try:
        previous = _read(path)
        directory.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        tmp.write_text(
            json.dumps(
                {
                    "kernel": me,
                    "host": socket.gethostname(),
                    "platform": sys.platform,
                    "first_seen": (previous.first_seen if previous else now).isoformat(),
                    "last_seen": now.isoformat(),
                }
            ),
            encoding="utf-8",
        )
        # Imported here: the files module pulls in polars, which a lock check
        # should not need until it writes.
        from equitylake_core.files import replace_with_retry

        replace_with_retry(tmp, path, sync_dir=False)
        cutoff = now - timedelta(days=KEEP_DAYS)
        for other in directory.glob("*.json"):
            use = _read(other)
            if use is not None and use.last_seen < cutoff:
                other.unlink(missing_ok=True)
    except OSError:
        pass


def overlapping_kernels(lock_dir: Path | str, *, now: datetime | None = None) -> list[KernelUse]:
    """Kernels that used *lock_dir* during each other's activity in the last
    :data:`KEEP_DAYS` days; empty when one kernel at a time used it."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=KEEP_DAYS)
    uses = [
        use
        for path in sorted(_kernels_dir(Path(lock_dir)).glob("*.json"))
        if (use := _read(path)) is not None and use.last_seen >= cutoff
    ]
    clashing = {
        a.kernel
        for a in uses
        for b in uses
        if a.kernel != b.kernel and a.first_seen <= b.last_seen and b.first_seen <= a.last_seen
    }
    return [use for use in uses if use.kernel in clashing]


def filesystem_type(path: Path | str) -> str | None:
    """The type of the filesystem holding *path* (``apfs``, ``nfs``, ``virtiofs``…)."""
    path = Path(path).resolve()
    if sys.platform.startswith("linux"):
        best, kind = "", None
        try:
            lines = Path("/proc/self/mounts").read_text().splitlines()
        except OSError:
            return None
        for line in lines:
            fields = line.split()
            if len(fields) < 3:
                continue
            mount = fields[1].replace("\\040", " ")
            inside = str(path) == mount or str(path).startswith(mount.rstrip("/") + "/")
            if inside and len(mount) >= len(best):
                best, kind = mount, fields[2]
        return kind
    if sys.platform == "darwin":
        try:
            mounts = subprocess.run(
                ["/sbin/mount"], capture_output=True, text=True, timeout=5
            ).stdout
        except (OSError, subprocess.SubprocessError):
            return None
        best, kind = "", None
        for line in mounts.splitlines():
            # "/dev/disk3s5 on /System/Volumes/Data (apfs, local, ...)"
            try:
                _, rest = line.split(" on ", 1)
                mount, options = rest.rsplit(" (", 1)
            except ValueError:
                continue
            inside = str(path) == mount or str(path).startswith(mount.rstrip("/") + "/")
            if inside and len(mount) >= len(best):
                best, kind = mount, options.split(",", 1)[0].strip(")")
        return kind
    if sys.platform == "win32":
        try:
            kernel32 = ctypes.windll.kernel32
            root = ctypes.create_unicode_buffer(260)
            if not kernel32.GetVolumePathNameW(str(path), root, 260):
                return None
            if kernel32.GetDriveTypeW(root.value) == 4:  # DRIVE_REMOTE
                return "smb"
            name = ctypes.create_unicode_buffer(64)
            if kernel32.GetVolumeInformationW(root.value, None, 0, None, None, None, name, 64):
                return name.value.lower()
        except (OSError, AttributeError):
            return None
    return None


@dataclass(frozen=True)
class SelfTest:
    ok: bool
    #: What failed, in one line; empty when ``ok``.
    problem: str = ""


_CHILD = """
import sys, time
from equitylake_core.lock import LockLevel, exclusive_lock
with exclusive_lock(sys.argv[1], blocking=False, level=LockLevel.LEAF):
    print("held", flush=True)
    time.sleep(60)
"""


def self_test(directory: Path | str, *, timeout: float = 20.0) -> SelfTest:
    """Check locks in *directory* on this kernel: a child's lock is seen, and
    freed when the child is killed. Leaves nothing behind."""
    from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock

    directory = Path(directory)
    path = directory / f".lock-self-test-{os.getpid()}.lock"
    try:
        directory.mkdir(parents=True, exist_ok=True)
        child = subprocess.Popen(
            [sys.executable, "-c", _CHILD, str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
    except OSError as exc:
        return SelfTest(False, f"could not start the test process: {exc}")
    try:
        line = _readline(child, timeout)
        if line != "held":
            return SelfTest(False, "the test process could not take a lock here")
        try:
            with exclusive_lock(path, blocking=False, level=LockLevel.LEAF):
                return SelfTest(
                    False,
                    "a lock another process holds was not seen: locks on this filesystem "
                    "do not keep two processes apart",
                )
        except LockUnavailable:
            pass
        except OSError as exc:
            return SelfTest(False, f"locking failed: {exc}")
        child.kill()
        child.wait(timeout=timeout)
        try:
            with exclusive_lock(path, timeout=5.0, level=LockLevel.LEAF):
                pass
        except LockUnavailable:
            return SelfTest(False, "a killed process's lock was not released within 5s")
        return SelfTest(True)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=timeout)
        if child.stdout:
            child.stdout.close()
        path.unlink(missing_ok=True)


def _readline(child: subprocess.Popen, timeout: float) -> str:
    import threading

    result: list[str] = []
    reader = threading.Thread(
        target=lambda: result.append(child.stdout.readline() if child.stdout else ""),
        daemon=True,
    )
    reader.start()
    reader.join(timeout)
    return result[0].strip() if result else ""
