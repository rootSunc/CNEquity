"""Small JSON records under a directory of ``meta/``, one file per name, each under its lock."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from typing import IO

from equitylake_core.files import replace_with_retry
from equitylake_core.lock import LockLevel, exclusive_lock


class StateStore:
    """JSON records named by key in ``meta/<area>/`` (``meta/state/`` by default)."""

    def __init__(self, meta_root: Path, area: Path | str = "state"):
        self.root = Path(meta_root) / area
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, dataset: str) -> Path:
        return self.root / f"{dataset}.json"

    def _lock_path(self, dataset: str) -> Path:
        return self.root / f"{dataset}.lock"

    def _dataset_lock(self, dataset: str) -> AbstractContextManager[IO]:
        return exclusive_lock(self._lock_path(dataset), level=LockLevel.DATA)

    @contextmanager
    def transaction(self, dataset: str) -> Iterator[dict]:
        """Yield the dataset's mutable state payload under its exclusive lock.

        The yielded dict is written back atomically when the block exits
        normally; if the block raises, nothing is written. This is the
        supported way for another store to read the current state, do work
        that must happen inside the lock, and advance the payload in one step.
        Callers set their own timestamp fields.
        """
        path = self._path(dataset)
        with self._dataset_lock(dataset):
            payload = self._read_payload(path)
            yield payload
            self._write_payload(path, payload)

    def _read_payload(self, path: Path) -> dict:
        if not path.exists():
            return {}
        return json.loads(path.read_text(encoding="utf-8"))

    def _write_payload(self, path: Path, payload: dict) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            dir=path.parent,
            prefix=f".{path.stem}-",
            suffix=".tmp",
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            replace_with_retry(tmp_path, path)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    def get_date(self, dataset: str, field: str = "last_success_trade_date") -> date | None:
        with self._dataset_lock(dataset):
            value = self._read_payload(self._path(dataset)).get(field)
        if not value:
            return None
        return date.fromisoformat(str(value))

    def set_date(
        self,
        dataset: str,
        value: date,
        *,
        field: str = "last_success_trade_date",
    ) -> None:
        path = self._path(dataset)
        with self._dataset_lock(dataset):
            payload = self._read_payload(path)
            payload[field] = value.isoformat()
            payload["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._write_payload(path, payload)

    def get_string_set(self, dataset: str, field: str) -> set[str]:
        """Read a set-like string field from a dataset state payload."""
        with self._dataset_lock(dataset):
            value = self._read_payload(self._path(dataset)).get(field)
        if value is None:
            return set()
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise ValueError(f"state field {dataset}.{field} must be a list of strings")
        return set(value)

    def set_string_set(self, dataset: str, field: str, values: Iterable[str]) -> None:
        """Atomically replace a set-like string field in a dataset state payload."""
        normalized = sorted(set(values))
        path = self._path(dataset)
        with self._dataset_lock(dataset):
            payload = self._read_payload(path)
            if normalized:
                payload[field] = normalized
            else:
                payload.pop(field, None)
            payload["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._write_payload(path, payload)
