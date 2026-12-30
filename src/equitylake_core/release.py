"""Atomic, versioned publication of a completed market session.

A release file names the last session whose required tables were checked, the
snapshot to read them at, and the verdict. Its ``release_id`` follows from what
a reader would see: the lake, the session, the required tables' revisions and
data versions, and the verdict. A write to any other table makes no new release.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from .catalog import ALIAS
from .files import write_json_atomic
from .holds import snapshot_object
from .lake import Lake
from .lock import lake_lock
from .records import CURRENT_TABLE, live_snapshots

__all__ = ["build_release", "publish_release", "released_objects", "stable_lake_id"]

SCHEMA_VERSION = 1

#: What a release is identified by. The snapshot and the clock are left out.
_IDENTITY = (
    "schema_version",
    "market",
    "lake_id",
    "session_date",
    "revisions",
    "data_versions",
    "quality_gate_ok",
    "quality_issues",
)


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()[:24]


def stable_lake_id(record: Path, root: Path, *, prefix: str) -> str:
    """The ``lake_id`` the JSON file *record* declares, or one bound to where *root* is."""
    if record.is_file():
        declared = json.loads(record.read_text(encoding="utf-8")).get("lake_id")
        if isinstance(declared, str) and declared.strip():
            return declared
    return f"{prefix}-path-{_digest(str(root.resolve()))}"


def build_release(
    lake: Lake,
    *,
    lake_id: str,
    market: str,
    session: date,
    snapshot: int,
    required: Iterable[str],
    also: Iterable[str] = (),
    data_versions: Mapping[str, str] | None = None,
    issues: Iterable[str] = (),
    now: datetime | None = None,
) -> dict[str, Any]:
    """Bind the required tables and quality verdict to a single checked snapshot.

    *also* names tables a change in which makes a new release, but which a lake may lack.
    *data_versions* names the rule version of the named tables that have one.
    *market* and *lake_id* are the caller's labels; the engine does not read them.
    """
    moment = now or datetime.now(timezone.utc)
    if moment.utcoffset() is None:
        raise ValueError("publication time must have a time zone")
    names, follows = set(required), set(also)
    if not names or not market.strip() or not lake_id.strip():
        raise ValueError("a market, a lake id and the required datasets are needed")
    versions = dict(sorted((data_versions or {}).items()))
    if unknown := sorted(versions.keys() - names - follows):
        raise ValueError(f"data versions of tables that are not named: {', '.join(unknown)}")
    with lake.catalog() as catalog, catalog.pin_snapshot(snapshot) as version:
        # `_revisions` keeps every publish; this table names the current one.
        rows = catalog.execute(
            f"SELECT dataset, revision_id FROM {ALIAS}.{CURRENT_TABLE} "
            f"AT (VERSION => {int(version)})"
        ).fetchall()
    revisions = {name: str(revision) for name, revision in sorted(rows) if name in names | follows}
    versions = {n: v for n, v in versions.items() if n in names or n in revisions}
    problems = sorted(set(issues) | {f"missing revision: {n}" for n in names - revisions.keys()})
    payload = {
        "schema_version": SCHEMA_VERSION,
        "market": market,
        "lake_id": lake_id,
        "session_date": session.isoformat(),
        "snapshot": version,
        "revisions": revisions,
        "data_versions": versions,
        "quality_gate_ok": not problems,
        "quality_issues": problems,
    }
    return {
        **payload,
        "release_id": f"{market}-{_digest({key: payload[key] for key in _IDENTITY})}",
        "published_at_utc": moment.astimezone(timezone.utc).isoformat(),
    }


def publish_release(lake: Lake, target: Path, payload: dict[str, Any]) -> dict[str, Any]:
    """Write *payload* to *target* and return the release that stands there.

    A release already published under the same id stays as it is, snapshot
    included, for as long as the catalog holds that snapshot. Refuses a
    catalog that moved during the checks and a session earlier than the
    published one.
    """
    target = Path(target)
    if target.is_symlink() or target.parent.is_symlink():
        raise ValueError("unsafe release manifest path")
    with lake_lock(lake.root):
        if lake.snapshot() != payload["snapshot"]:
            raise ValueError("snapshot changed during release checks")
        if target.is_file():
            previous = json.loads(target.read_text(encoding="utf-8"))
            if previous.get("session_date", "") > payload["session_date"]:
                raise ValueError("release date would move backwards")
            if previous.get("release_id") == payload["release_id"]:
                with lake.catalog() as catalog:
                    if previous.get("snapshot") in live_snapshots(catalog):
                        return previous
        write_json_atomic(target, payload, sort_keys=True, indent=2)
        return payload


def released_objects(target: Path) -> set[str]:
    """What retention must keep for the readers of the release at *target*.

    Pass it to retention with the lake's other holds, reading it under the lake
    lock. The release's snapshot then stays until a newer release replaces it.
    Without a release file there is nothing to keep.
    """
    try:
        payload = json.loads(Path(target).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return set()
    snapshot = payload.get("snapshot") if isinstance(payload, dict) else None
    if not isinstance(snapshot, int) or isinstance(snapshot, bool):
        raise ValueError(f"{target} is not a session release")
    return {snapshot_object(snapshot)}
