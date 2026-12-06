"""Holds: what retention must keep, whatever its age.

A hold names an object and gives a reason. Retention reads only the names:
``revision/<dataset>/<revision_id>`` keeps that revision readable,
``snapshot/<n>`` keeps the lake as it was at snapshot *n*. An entry may
carry a last day (``expires_at``); after it, the entry holds nothing.

:class:`HoldStore` keeps holds in the ``holds`` key of a JSON file and leaves
every other key alone, so a market whose own registry has more in it (cases,
the lake's identity) keeps its holds in the same shape in that file, and a
market with no registry uses a file of its own.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from equitylake_core.files import write_json_atomic

__all__ = [
    "HoldStore",
    "entry",
    "held_snapshots",
    "lapsed",
    "revision_object",
    "snapshot_object",
]


def revision_object(dataset: str, revision_id: str) -> str:
    return f"revision/{dataset}/{revision_id}"


def snapshot_object(snapshot: int) -> str:
    return f"snapshot/{int(snapshot)}"


def held_snapshots(held: Iterable[str]) -> set[int]:
    """The snapshots named among *held*."""
    found = set()
    for name in held:
        kind, _, rest = str(name).partition("/")
        if kind == "snapshot" and rest.isdigit():
            found.add(int(rest))
    return found


def entry(reason: str, *, until: date | None = None) -> dict[str, str]:
    """A hold entry: why, since when, and the last day it holds (none: until released)."""
    if not reason.strip():
        raise ValueError("a hold needs a reason")
    if until is not None and until < date.today():
        raise ValueError("a hold's last day cannot be in the past")
    value = {"reason": reason, "created_at": datetime.now(timezone.utc).isoformat()}
    if until is not None:
        value["expires_at"] = until.isoformat()
    return value


def lapsed(value: Mapping[str, Any], today: date) -> bool:
    """Whether the entry's last day (``expires_at``) has passed."""
    until = value.get("expires_at") if isinstance(value, Mapping) else None
    if until is None:
        return False
    return date.fromisoformat(str(until)) < today


class HoldStore:
    """Holds kept in the ``holds`` key of the JSON file at *path*.

    The caller serializes changes (CNEquity takes the lake's write lock); a
    write replaces the file atomically.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def _read(self) -> dict[str, Any]:
        try:
            value = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(value, dict) or not isinstance(value.get("holds", {}), dict):
            raise ValueError(f"{self.path} is not a hold file")
        return value

    def holds(self) -> dict[str, list[dict[str, Any]]]:
        return dict(self._read().get("holds", {}))

    def held(self, today: date | None = None) -> set[str]:
        """Every object at least one entry still holds."""
        today = date.today() if today is None else today
        return {
            name
            for name, entries in self.holds().items()
            if any(not lapsed(value, today) for value in entries)
        }

    def hold(self, name: str, reason: str, *, until: date | None = None) -> None:
        value = self._read()
        value.setdefault("holds", {}).setdefault(name, []).append(entry(reason, until=until))
        write_json_atomic(self.path, value, indent=2, ensure_ascii=False)

    def release(self, name: str) -> list[dict[str, Any]]:
        """Drop every entry on *name*; returns them."""
        value = self._read()
        dropped = value.get("holds", {}).pop(name, [])
        if dropped:
            write_json_atomic(self.path, value, indent=2, ensure_ascii=False)
        return dropped
