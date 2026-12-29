"""Atomic, versioned publication of a completed market session."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from .files import write_json_atomic
from .lake import Lake
from .lock import lake_lock

__all__ = ["build_release", "publish_release", "release_lake_id"]


def release_lake_id(root: Path, market: str) -> str:
    """Use a declared lake id, or bind an unlabelled lake to its canonical location."""
    root = root.resolve()
    record = root / ("meta/lake.json" if market == "cn" else "lake.json")
    if record.is_file():
        value = json.loads(record.read_text(encoding="utf-8")).get("lake_id")
        if isinstance(value, str) and value.strip():
            return value
    digest = hashlib.sha256(json.dumps(str(root)).encode()).hexdigest()[:24]
    return f"{market}-path-{digest}"


def build_release(
    lake: Lake,
    *,
    root: Path,
    market: str,
    session: date,
    snapshot: int,
    required: Iterable[str],
    issues: Iterable[str] = (),
    now: datetime | None = None,
) -> dict[str, Any]:
    """Bind the required tables and quality verdict to a single checked snapshot."""
    moment = now or datetime.now(timezone.utc)
    if moment.utcoffset() is None:
        raise ValueError("publication time must have a time zone")
    names = set(required)
    if not names or market not in ("cn", "us"):
        raise ValueError("a market and its required datasets are needed")
    with lake.catalog() as catalog, catalog.pin_snapshot(snapshot) as version:
        rows = catalog.execute(
            "SELECT dataset, revision_id, snapshot_id FROM lake._revisions "
            f"AT (VERSION => {int(version)})"
        ).fetchall()
    revisions = {
        name: str(revision or f"snapshot:{at}")
        for name, revision, at in rows
        if name in names and at is not None
    }
    problems = sorted(set(issues) | {f"missing revision: {n}" for n in names - revisions.keys()})
    payload = {
        "schema_version": 1,
        "market": market,
        "lake_id": release_lake_id(root, market),
        "session_date": session.isoformat(),
        "snapshot": version,
        "revisions": revisions,
        "datasets_updated": sorted(revisions),
        "quality_gate_ok": not problems,
        "quality_issues": problems,
    }
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    return {
        **payload,
        "release_id": f"{market}-{digest[:24]}",
        "published_at_utc": moment.astimezone(timezone.utc).isoformat(),
    }


def publish_release(lake: Lake, root: Path, payload: dict[str, Any]) -> Path:
    """Publish once. Refuse a moved catalog, a different lake or a session rollback."""
    root = root.resolve()
    target = root / "meta" / "latest_release.json"
    if target.is_symlink() or target.parent.is_symlink():
        raise ValueError("unsafe release manifest path")
    with lake_lock(lake.root):
        if payload["lake_id"] != release_lake_id(root, payload["market"]):
            raise ValueError("release belongs to another lake")
        if lake.snapshot() != payload["snapshot"]:
            raise ValueError("snapshot changed during release checks")
        if target.is_file():
            previous = json.loads(target.read_text(encoding="utf-8"))
            if previous.get("session_date", "") > payload["session_date"]:
                raise ValueError("release date would move backwards")
            if all(previous.get(k) == v for k, v in payload.items() if k != "published_at_utc"):
                return target
        return write_json_atomic(target, payload, sort_keys=True, indent=2)
