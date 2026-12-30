"""What the lake's jobs reported, read without touching the run record.

A date a table reaches says nothing about whether last night's job ran, or
whether all of it did. The run record does. Opening it here never creates,
migrates or locks it, so a monitor can poll a lake it may not write to.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from cnequity.config import Config
from cnequity.orchestrator.manifest import Manifest, _ClosingConnection
from cnequity.query.reader import resolve_config
from cnequity.sqlite_readonly import connect_readonly

__all__ = ["RunLog", "open_run_log"]


class _ReadOnlyManifest(Manifest):
    def __init__(self, db_path: Path):  # no super(): that one creates and migrates
        self._config = None
        self.db_path = db_path

    def _connect(self) -> sqlite3.Connection:
        conn = connect_readonly(self.db_path, timeout=5, factory=_ClosingConnection)
        conn.row_factory = sqlite3.Row
        return conn


class RunLog:
    """The runs of one lake, newest first, as plain dictionaries."""

    def __init__(self, path: Path):
        self.path = path
        self._manifest = _ReadOnlyManifest(path)

    def runs(self, job: str | None = None) -> list[dict[str, Any]]:
        """Every recorded run, or only those of *job* (``daily:core``, ``init``)."""
        return [dict(row) for row in self._manifest.list_runs(job)]

    def dataset_results(self, run_id: str) -> list[dict[str, Any]]:
        """What the run did with each dataset, one row per dataset and stage."""
        return [dict(row) for row in self._manifest.get_dataset_results(run_id)]

    def verdict(self, run_id: str) -> dict[str, Any]:
        """Whether the run got what was due and why not, with its totals."""
        return {
            **self._manifest.aggregate_run_status(run_id),
            **self._manifest.run_verdict(run_id).to_dict(),
        }

    def incomplete_init(self) -> dict[str, Any] | None:
        """The ``cne init`` that left a step no later run has completed, if any."""
        row = self._manifest.latest_incomplete_init_run(discharged_by_later_runs=True)
        return None if row is None else dict(row)


def open_run_log(
    *, config: Config | str | Path | None = None, data_root: str | Path | None = None
) -> RunLog:
    """The run record of a lake; ``FileNotFoundError`` when no job has run there."""
    path = Path(resolve_config(config=config, data_root=data_root).manifest_path)
    if not path.is_file():
        raise FileNotFoundError(f"no run record at {path}")
    return RunLog(path)
