"""Pack finished days of the raw archive (``equitylake_core.raw_pack``), as configured."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

from equitylake_core.raw_pack import (
    PACK_FILES,
    PAYLOADS,
    SIDECARS,
    allocated_bytes,
    is_packed,
    loose_files,
    pack_candidates,
    pack_day,
    packed,
    packed_entries,
    stored_stat,
)

__all__ = [
    "PACK_FILES",
    "PAYLOADS",
    "SIDECARS",
    "is_packed",
    "pack_candidates",
    "pack_day",
    "pack_raw_archive",
    "packed",
    "packed_entries",
    "stored_stat",
]


def pack_raw_archive(config, *, apply: bool, today: date | None = None) -> dict[str, Any]:
    """Preview, or with *apply* pack, every day of the archive older than ``pack_after_days``."""
    from equitylake_core.lock import LockLevel, exclusive_lock

    after = int(getattr(config, "raw_archive_pack_after_days", 7) or 0)
    meta = Path(config.meta_root)
    days = pack_candidates(meta, after_days=after, today=today or date.today())
    report: dict[str, Any] = {
        "applied": False,
        "pack_after_days": after,
        "days": len(days),
        "files": 0,
        "bytes_before": 0,
        "bytes_after": 0,
        "failed": [],
    }
    if not apply:
        for day in days:
            loose = loose_files(day)
            report["files"] += len(loose)
            report["bytes_before"] += sum(allocated_bytes(p) for p in loose)
        return report
    # One packer at a time; writers never wait on it (see the module docstring).
    with exclusive_lock(meta / "locks" / "raw-pack.lock", blocking=False, level=LockLevel.JOB):
        for day in days:
            try:
                done = pack_day(day)
            except (OSError, ValueError) as exc:
                report["failed"].append({"directory": str(day), "error": str(exc)})
                continue
            report["files"] += done["files"]
            report["bytes_before"] += done["bytes"]
            report["bytes_after"] += done.get("pack_bytes", 0)
    report["applied"] = True
    return report
