"""Small, dependency-free ingestion metrics helpers.

Metrics describe the source and storage work a run did; they promise no
particular wall-clock speed.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any

try:
    import resource
except ImportError:  # pragma: no cover - Windows has no resource module
    resource = None  # type: ignore[assignment]

COUNTER_KEYS = (
    "requests",
    "pages",
    "cache_hits",
    "fallback_requests",
    "retries",
    # Explicit spelling for adapter/request retries. ``retries`` remains in
    # the public payload for compatibility; the manifest stores this field on
    # each batch separately from the orchestrator retry budget.
    "request_retries",
    "failed_requests",
    "rows_read",
    "rows_written",
    "bytes_read",
    "bytes_written",
    "changed_partitions",
)

# These are observations rather than additive counters.  They are kept out of
# ``COUNTER_KEYS`` because combining two parallel stages must take the maximum
# in-flight peak and sum elapsed wire time, not blindly apply one operation to
# every field.
OBSERVATION_KEYS = (
    "request_seconds",
    "concurrency_wait_seconds",
    "concurrency_peak",
    "throughput_requests_per_second",
)


def new_metrics() -> dict[str, Any]:
    """Return a JSON-safe metrics payload with stable counter names."""

    return {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": 0.0,
        "peak_memory_bytes": 0,
        **{key: 0 for key in COUNTER_KEYS},
        "request_seconds": 0.0,
        "concurrency_wait_seconds": 0.0,
        "concurrency_peak": 0,
        "throughput_requests_per_second": 0.0,
        "source_metrics": {},
        "stages": {},
    }


def _windows_peak_bytes() -> int:
    """The process's peak working set on Windows (``GetProcessMemoryInfo``)."""
    import ctypes
    from ctypes import wintypes

    class _Counters(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    try:
        # Declared types: left to ctypes' int default, the pseudo-handle -1
        # reaches the call truncated to 32 bits on x64 and the call fails.
        kernel32 = ctypes.WinDLL("kernel32")
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.GetCurrentProcess.argtypes = []
        query = kernel32.K32GetProcessMemoryInfo
        query.restype = wintypes.BOOL
        query.argtypes = [wintypes.HANDLE, ctypes.POINTER(_Counters), wintypes.DWORD]
        counters = _Counters()
        counters.cb = ctypes.sizeof(counters)
        if not query(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
            return 0
    except (AttributeError, OSError):
        return 0
    return int(counters.PeakWorkingSetSize)


def _rss_bytes() -> int:
    """Return process peak RSS in bytes; 0 where the platform cannot say."""

    if os.sys.platform == "win32":
        return _windows_peak_bytes()
    if resource is None:
        return 0
    try:
        value = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    except (AttributeError, OSError, ValueError):
        return 0
    # macOS reports bytes; Linux reports KiB.
    return value if os.sys.platform == "darwin" else value * 1024


def add_metrics(target: dict[str, Any], source: Mapping[str, Any] | None) -> None:
    """Accumulate counters and stage records from *source* into *target*."""

    if not source:
        return
    for key in COUNTER_KEYS:
        raw = source.get(key, 0)
        try:
            target[key] = int(target.get(key, 0) or 0) + int(raw or 0)
        except (TypeError, ValueError):
            continue
    target["peak_memory_bytes"] = max(
        int(target.get("peak_memory_bytes", 0) or 0),
        int(source.get("peak_memory_bytes", 0) or 0),
    )
    for key in ("request_seconds", "concurrency_wait_seconds"):
        try:
            target[key] = float(target.get(key, 0.0) or 0.0) + float(source.get(key, 0.0) or 0.0)
        except (TypeError, ValueError):
            continue
    try:
        target["concurrency_peak"] = max(
            int(target.get("concurrency_peak", 0) or 0),
            int(source.get("concurrency_peak", 0) or 0),
        )
    except (TypeError, ValueError):
        pass
    source_metrics = source.get("source_metrics")
    if isinstance(source_metrics, Mapping):
        target_metrics = target.setdefault("source_metrics", {})
        if isinstance(target_metrics, dict):
            for name, item in source_metrics.items():
                if isinstance(item, Mapping):
                    target_metrics[str(name)] = deepcopy(dict(item))
    stages = source.get("stages")
    if isinstance(stages, Mapping):
        target_stages = target.setdefault("stages", {})
        if isinstance(target_stages, dict):
            for stage, item in stages.items():
                if not isinstance(item, Mapping):
                    continue
                current = target_stages.setdefault(str(stage), {})
                if not isinstance(current, dict):
                    current = {}
                    target_stages[str(stage)] = current
                for key, value in item.items():
                    if key in COUNTER_KEYS:
                        try:
                            current[key] = int(current.get(key, 0) or 0) + int(value or 0)
                        except (TypeError, ValueError):
                            continue
                    elif key == "elapsed_seconds":
                        try:
                            current[key] = float(current.get(key, 0.0) or 0.0) + float(value or 0.0)
                        except (TypeError, ValueError):
                            continue
                    elif key in {"request_seconds", "concurrency_wait_seconds"}:
                        try:
                            current[key] = float(current.get(key, 0.0) or 0.0) + float(value or 0.0)
                        except (TypeError, ValueError):
                            continue
                    elif key == "concurrency_peak":
                        try:
                            current[key] = max(int(current.get(key, 0) or 0), int(value or 0))
                        except (TypeError, ValueError):
                            continue
                    else:
                        current[key] = value


def stage_metrics(
    stage: str,
    *,
    elapsed_seconds: float,
    metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build one stage record suitable for a run manifest."""

    item = {"elapsed_seconds": round(max(0.0, float(elapsed_seconds)), 6)}
    if metrics:
        for key in COUNTER_KEYS:
            if key in metrics:
                try:
                    item[key] = max(0, int(metrics[key] or 0))
                except (TypeError, ValueError):
                    pass
        # Existing adapters emit ``retries`` for request attempts. Preserve
        # that contract while making the batch/manifest hand-off explicit for
        # new callers. Do not infer retries from request counts or failures.
        if "request_retries" not in metrics and "retries" in metrics:
            try:
                item["request_retries"] = max(0, int(metrics["retries"] or 0))
            except (TypeError, ValueError):
                pass
        if "peak_memory_bytes" in metrics:
            try:
                item["peak_memory_bytes"] = max(0, int(metrics["peak_memory_bytes"] or 0))
            except (TypeError, ValueError):
                pass
        for key in (
            "request_seconds",
            "concurrency_wait_seconds",
            "throughput_requests_per_second",
        ):
            if key in metrics:
                try:
                    item[key] = max(0.0, float(metrics[key] or 0.0))
                except (TypeError, ValueError):
                    pass
        if "concurrency_peak" in metrics:
            try:
                item["concurrency_peak"] = max(0, int(metrics["concurrency_peak"] or 0))
            except (TypeError, ValueError):
                pass
        if isinstance(metrics.get("source_metrics"), Mapping):
            item["source_metrics"] = deepcopy(dict(metrics["source_metrics"]))
    return {"stages": {stage: item}, **item}
