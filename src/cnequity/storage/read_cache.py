"""Small answers about the lake, kept on disk for the next command, in bounded files.

A cache holds one answer per *slot* (a dataset, a dataset and column) with the
*stamp* it was computed from (a revision, a snapshot). A new stamp replaces the
slot's answer, so what an earlier revision said does not pile up, and a file
that would pass its limit drops the slots written longest ago.

Keep conclusions here (dates, labels, verdicts), not tables of rows. 0.30.0
kept whole ``trading_status`` and plan frames, one per revision and never
dropped: a lake of 15 GB had a cache of 12 GB four days later, and reading it
took ``cne status`` longer than the answer did.

Files live where :mod:`equitylake_core.snapshot_store` puts them: the user's
cache folder, never the lake. ``EQUITYLAKE_READ_CACHE=0`` turns them off.
"""

from __future__ import annotations

import hashlib
import pickle
import threading
from collections.abc import Hashable, Iterable
from pathlib import Path
from typing import Any

from equitylake_core import snapshot_store

__all__ = ["MISS", "ReadCache"]

#: What :meth:`ReadCache.get` returns when it has no answer; ``None`` is an answer.
MISS: Any = object()

#: Files 0.30.0 wrote that nothing reads now, some of them gigabytes.
_RETIRED = ("trading_status", "planned", "answered_cells", "answered_on", "published_tables")

_FORMAT = "slots-1"
_emptied: set[str] = set()


def _digest(stamp: object) -> str:
    # Stamps are tuples of strings, numbers and dates, some naming thousands of files.
    return hashlib.sha256(repr(stamp).encode("utf-8")).hexdigest()


class ReadCache:
    """One bounded cache file per lake. Raise *version* when an answer's meaning changes."""

    def __init__(self, name: str, *, version: int = 1, max_bytes: int = 4 * 1024 * 1024):
        self.name = name
        self._version = (_FORMAT, version)
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        # Per lake: slot -> (stamp digest, pickled answer), written longest ago first.
        self._held: dict[str, dict[Hashable, tuple[str, bytes]]] = {}

    def _stored(self, root: Path) -> dict[Hashable, tuple[str, bytes]] | None:
        stored = snapshot_store.load_any(root, self.name)
        if (
            isinstance(stored, dict)
            and stored.get("version") == self._version
            and isinstance(stored.get("items"), dict)
        ):
            return dict(stored["items"])
        return None

    def get(self, root: Path, slot: Hashable, stamp: object) -> Any:
        """The answer *slot* holds for *stamp*, or :data:`MISS`."""
        with self._lock:
            held = self._held.get(str(root))
            if held is None:
                held = self._held[str(root)] = self._stored(root) or {}
            entry = held.get(slot)
        if entry is None or entry[0] != _digest(stamp):
            return MISS
        try:
            return pickle.loads(entry[1])
        except Exception:  # noqa: BLE001 - an answer another release wrote is a miss
            return MISS

    def put(self, root: Path, slot: Hashable, stamp: object, answer: object) -> None:
        self.put_all(root, [(slot, stamp, answer)])

    def put_all(self, root: Path, answers: Iterable[tuple[Hashable, object, object]]) -> None:
        """Keep each ``(slot, stamp, answer)``, written together."""
        with self._lock:
            # From the file, so answers another command wrote meanwhile stay.
            items = self._stored(root)
            if items is None:
                items = dict(self._held.get(str(root)) or {})
            for slot, stamp, answer in answers:
                items.pop(slot, None)
                items[slot] = (
                    _digest(stamp),
                    pickle.dumps(answer, protocol=pickle.HIGHEST_PROTOCOL),
                )
            size = sum(len(blob) for _stamp, blob in items.values())
            for slot in list(items):
                if size <= self._max_bytes:
                    break
                size -= len(items.pop(slot)[1])
            self._held[str(root)] = items
            snapshot_store.save_any(root, self.name, {"version": self._version, "items": items})
        _empty_retired(root)


def _empty_retired(root: Path) -> None:
    """Give back the space of 0.30.0's files, once per process and lake."""
    if str(root) in _emptied:
        return
    _emptied.add(str(root))
    for name in _RETIRED:
        snapshot_store.save_any(root, name, None)
