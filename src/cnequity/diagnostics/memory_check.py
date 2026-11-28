"""Whether the configured DuckDB memory limits fit this machine's memory.

Each workload's connection has its own limit, and the defaults (4GB for
writes, 8GB for maintenance) assume a machine with at least 16GB. On a 4GB or
8GB machine a limit that large lets DuckDB grow until the system ends the
process instead of spilling to disk. A limit above half the physical memory is
reported, since a run also holds a query connection, Python and its workers.
"""

from __future__ import annotations

import os
import re
import sys

from cnequity.i18n import N_, Message

_UNITS = {
    "": 1,
    "b": 1,
    "kb": 1000,
    "mb": 1000**2,
    "gb": 1000**3,
    "tb": 1000**4,
    "kib": 1024,
    "mib": 1024**2,
    "gib": 1024**3,
    "tib": 1024**4,
}
_SIZE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-z]*)\s*$", re.I)
_WORKLOADS = ("read", "write", "export", "maintenance")


def parse_size(text: str) -> int | None:
    """Bytes in a DuckDB size such as ``"1.5GB"``; ``None`` for a form it does not know.

    DuckDB reads ``GB`` as 1000³ and ``GiB`` as 1024³; this follows it.
    """
    match = _SIZE.match(str(text))
    if not match:
        return None
    unit = _UNITS.get(match.group(2).lower())
    return None if unit is None else int(float(match.group(1)) * unit)


def physical_memory_bytes() -> int | None:
    """Installed memory, or ``None`` where the platform does not say."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class _Status(ctypes.Structure):
            _fields_ = [
                ("dwLength", wintypes.DWORD),
                ("dwMemoryLoad", wintypes.DWORD),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        try:
            status = _Status()
            status.dwLength = ctypes.sizeof(status)
            if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
                return None
        except (AttributeError, OSError):
            return None
        return int(status.ullTotalPhys)
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, OSError, ValueError):
        return None


def oversized_limits(config, physical: int) -> list[tuple[str, str]]:
    """``(workload, limit)`` for each limit above half of *physical*."""
    from cnequity.config.resources import resources_for

    found = []
    for workload in _WORKLOADS:
        limit = resources_for(config, workload).memory_limit
        size = parse_size(limit) if limit else None
        if size is not None and size > physical // 2:
            found.append((workload, str(limit)))
    return found


def check_memory(config, findings: list, *, physical: int | None = None) -> None:
    """Add a warning when a DuckDB memory limit is too large for this machine."""
    from cnequity.diagnostics.report import Finding, Severity

    physical = physical_memory_bytes() if physical is None else physical
    if not physical:
        return
    found = oversized_limits(config, physical)
    if not found:
        return
    listed = ", ".join(f"{workload} {limit}" for workload, limit in found)
    findings.append(
        Finding(
            severity=Severity.WARN,
            title=Message(
                N_("DuckDB memory limits are large for this machine's %s GB: %s"),
                f"{physical / 1024**3:.0f}",
                listed,
            ),
            detail=N_(
                "A run that reaches such a limit can use up the memory, and the system may "
                "end the process instead of DuckDB spilling to disk."
            ),
            fix=N_(
                "Lower memory_limit under [duckdb] and [duckdb.<workload>], and the "
                "[orchestrator] workers; see the configuration reference, Machines with "
                "little memory or disk."
            ),
        )
    )
