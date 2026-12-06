"""A lake's revisions as its catalog records them.

Every revision published into the catalog has a ``_revisions`` row, written in
the snapshot that holds its rows; a revision synced in from a generation, or
one only a receipt file describes, has a ``_revision_history`` row with the
same columns (``RECEIPT_COLUMNS``). The ``_sync_state`` table names each
dataset's current revision. Together they say everything the revision store's
pointer and receipt files say, apart from the receipt's per-file lists.

``RevisionStore`` reads a dataset's revision from here: a lake built before
0.25.0 imported its receipts during the 0.25 upgrade.

Every read of a dataset resolves its current revision, so the answer is cached
per catalog and kept for as long as the catalog's latest snapshot is the same.
The snapshot comes from the process's shared read-only connection
(``equitylake_core.catalog_cache``), which sees every later commit: about
1.4 ms on a real lake, and once per pass inside ``pinned_snapshots``.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cnequity.meta_layout import LAKE_DIR, REVISION_DATA, REVISION_RECORDS
from equitylake_core.catalog import CATALOG_FILE, REVISIONS_TABLE
from equitylake_core.catalog_cache import close_shared, read_with

#: The migration that imports the receipts; until a lake has had it, its files are read.
MIGRATION_ID = "revision-records"
#: Lakes built by this release or later never wrote a receipt the catalog lacks.
INTRODUCED_IN = "0.25.0"

_POINTER_SCHEMA_VERSION = 1
STORAGE_CATALOG = "catalog"
HISTORY_TABLE = "_revision_history"
SYNC_TABLE = "_sync_state"

#: What a revision's receipt records. A ``_revisions`` row carries these columns,
#: and so does a history row: a revision synced in from a generation, or one
#: imported from the receipts a lake kept before (``snapshot`` empty when the
#: catalog no longer holds it).
RECEIPT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("revision", "BIGINT"),
    ("run_id", "VARCHAR"),
    ("committed_at", "VARCHAR"),
    ("schema_version", "BIGINT"),
    ("contract_fingerprint", "VARCHAR"),
    ("content_digest", "VARCHAR"),
    ("changed_partitions", "VARCHAR"),
    ("metadata", "VARCHAR"),
)


def receipt_columns(receipt: dict) -> dict[str, object]:
    """The :data:`RECEIPT_COLUMNS` of a receipt (a ``DatasetRevision.to_dict()``)."""
    return {
        "revision": receipt["revision"],
        "run_id": receipt.get("run_id"),
        "committed_at": receipt.get("committed_at"),
        "schema_version": receipt.get("schema_version"),
        "contract_fingerprint": receipt.get("contract_fingerprint"),
        "content_digest": receipt.get("content_digest"),
        "changed_partitions": json.dumps(list(receipt.get("changed_partitions") or ())),
        "metadata": json.dumps(receipt.get("metadata") or {}, sort_keys=True, default=str),
    }


_COLUMNS = ", ".join(name for name, _ in RECEIPT_COLUMNS)


@dataclass(frozen=True)
class RevisionRecord:
    """One revision of a dataset, as the catalog records it."""

    dataset: str
    revision: int
    revision_id: str
    run_id: str | None
    committed_at: str | None
    schema_version: int | None
    contract_fingerprint: str | None
    content_digest: str | None
    changed_partitions: tuple[str, ...]
    metadata: dict[str, Any]
    #: The catalog snapshot that holds it; ``None`` once the catalog let it go.
    snapshot: int | None

    @property
    def generation_path(self) -> str:
        return (REVISION_DATA / self.dataset / self.revision_id).as_posix()

    @property
    def receipt_path(self) -> str | None:
        if self.revision == 0:
            return None
        return (
            REVISION_RECORDS / self.dataset / f"{self.revision:08d}-{self.revision_id}.json"
        ).as_posix()

    def pointer(self) -> dict[str, Any]:
        """What the revision store's ``current.json`` says for this revision."""
        pointer = {
            "schema_version": _POINTER_SCHEMA_VERSION,
            "dataset": self.dataset,
            "revision": self.revision,
            "revision_id": self.revision_id,
            "generation_path": self.generation_path,
            "receipt": self.receipt_path,
            "content_digest": self.content_digest,
            "committed_at": self.committed_at,
        }
        if self.metadata.get("storage") == STORAGE_CATALOG:
            pointer["storage"] = STORAGE_CATALOG
        return pointer


def _record(row) -> RevisionRecord:
    (
        dataset,
        revision_id,
        revision,
        run_id,
        committed,
        schema,
        contract,
        digest,
        parts,
        meta,
        snap,
    ) = row
    return RevisionRecord(
        dataset=dataset,
        revision=int(revision),
        revision_id=revision_id,
        run_id=run_id,
        committed_at=committed,
        schema_version=None if schema is None else int(schema),
        contract_fingerprint=contract,
        content_digest=digest,
        changed_partitions=tuple(json.loads(parts) if parts else ()),
        metadata=json.loads(meta) if meta else {},
        snapshot=None if snap is None else int(snap),
    )


def _all_records_sql(where: str = "") -> str:
    """Every recorded revision, a published one's row first when both tables name it."""
    return (
        "SELECT dataset, revision_id, " + _COLUMNS + ", snapshot FROM ("
        f"SELECT dataset, revision_id, {_COLUMNS}, snapshot_id AS snapshot, 0 AS rank "
        f"FROM {REVISIONS_TABLE} "
        f"UNION ALL SELECT dataset, revision_id, {_COLUMNS}, snapshot, 1 AS rank "
        f"FROM {HISTORY_TABLE} WHERE revision IS NOT NULL"
        f") {where} "
        "QUALIFY row_number() OVER (PARTITION BY dataset, revision_id "
        "ORDER BY rank, snapshot DESC NULLS LAST) = 1"
    )


@dataclass
class CatalogRecords:
    """The revisions of one catalog as of one snapshot."""

    root: Path
    snapshot: int
    #: Each dataset's current revision; a dataset whose record is missing maps to ``None``.
    current: dict[str, RevisionRecord | None]
    _history: dict[str, list[RevisionRecord]] = field(default_factory=dict)
    _history_loaded: bool = False
    _archived: set[tuple[str, str]] | None = None

    def pointer(self, dataset: str) -> dict[str, Any] | None:
        record = self.current.get(dataset)
        return None if record is None else record.pointer()

    def history(self, dataset: str) -> list[RevisionRecord]:
        """Every recorded revision of *dataset*, oldest first."""
        if not self._history_loaded:
            # Every dataset in one query: each filtered query costs a full
            # scan of the union (~0.17 s on a real lake), and the storage
            # inventory asks for every dataset in turn.
            if _has_tables(self.root, REVISIONS_TABLE, HISTORY_TABLE):
                rows = _query(self.root, _all_records_sql() + " ORDER BY dataset, revision")
                for row in rows:
                    self._history.setdefault(row[0], []).append(_record(row))
            self._history_loaded = True
        return self._history.get(dataset, [])

    def revision_ids(self) -> set[tuple[str, str]]:
        """``(dataset, revision id)`` of every revision the catalog still holds rows for."""
        if not _has_tables(self.root, REVISIONS_TABLE, HISTORY_TABLE):
            return set()
        rows = _query(
            self.root,
            "SELECT dataset, revision_id FROM (" + _all_records_sql() + ") "
            "WHERE snapshot IS NOT NULL",
        )
        return {(dataset, revision_id) for dataset, revision_id in rows} | self.archived()

    def archived(self) -> set[tuple[str, str]]:
        """``(dataset, revision id)`` of every held pre-0.25 revision archived into the catalog."""
        if self._archived is None:
            self._archived = (
                {
                    (dataset, revision_id)
                    for dataset, revision_id in _query(
                        self.root, f"SELECT dataset, revision_id FROM {ARCHIVE_TABLE}"
                    )
                }
                if _has_tables(self.root, ARCHIVE_TABLE)
                else set()
            )
        return self._archived

    def find(self, dataset: str, revision: int | str) -> RevisionRecord | None:
        """The revision of *dataset* with this number or id."""
        for record in self.history(dataset):
            if (isinstance(revision, int) and record.revision == revision) or (
                isinstance(revision, str) and record.revision_id == revision
            ):
                return record
        return None


#: Revisions from before 0.25.0 that a hold kept, each moved into a catalog table of
#: its own (``storage.catalog_bridge.archive_generation``).
ARCHIVE_TABLE = "_archived_revisions"

#: Guards the cache; queries go through the shared catalog of each lake.
_lock = threading.Lock()
_cache: dict[Path, CatalogRecords] = {}


def _query(root: Path, sql: str, parameters: list | None = None) -> list:
    return read_with(root, lambda catalog: catalog.execute(sql, parameters).fetchall())


def latest_snapshot(root: Path) -> int | None:
    """The latest snapshot of the catalog at *root*.

    Answered once per read-only catalog inside
    :func:`equitylake_core.catalog.pinned_snapshots`, so a pass that asks for
    every dataset's records confirms the snapshot once.
    """
    value = read_with(root, lambda catalog: catalog.snapshot())
    return None if value is None else int(value)


def _has_tables(root: Path, *names: str) -> bool:
    return read_with(root, lambda catalog: all(catalog.has_table(name) for name in names))


def _load_current(root: Path) -> dict[str, RevisionRecord | None]:
    """Each dataset's current revision as the catalog records it; ``None`` where it has no record."""
    if not _has_tables(root, SYNC_TABLE, REVISIONS_TABLE, HISTORY_TABLE):
        return {}
    columns = ", ".join(f"r.{column}" for column in _COLUMNS.split(", "))
    rows = _query(
        root,
        f"SELECT s.dataset, r.revision_id, {columns}, r.snapshot FROM {SYNC_TABLE} s "
        f"LEFT JOIN ({_all_records_sql()}) r "
        "ON r.dataset = s.dataset AND r.revision_id = s.revision_id",
    )
    return {row[0]: (None if row[1] is None else _record(row)) for row in rows}


def records_for(meta_root: Path) -> CatalogRecords | None:
    """The catalog's revisions for the lake whose metadata is *meta_root*; ``None`` without one.

    The lake keeps its catalog beside ``meta/`` (``<data root>/lake``).
    """
    meta = Path(meta_root)
    root = (meta.parent / LAKE_DIR).resolve()
    catalog_file = root / CATALOG_FILE
    if not catalog_file.is_file():
        return None
    snapshot = latest_snapshot(root)
    if snapshot is None:
        return None
    with _lock:
        cached = _cache.get(root)
    if cached is not None and cached.snapshot == snapshot:
        return cached
    records = CatalogRecords(root, snapshot, _load_current(root))
    with _lock:
        _cache[root] = records
    return records


def forget(meta_root: Path | None = None) -> None:
    """Drop cached records and close the shared reader (of every lake, or *meta_root*'s)."""
    if meta_root is None:
        with _lock:
            _cache.clear()
        close_shared()
        return
    root = (Path(meta_root).parent / LAKE_DIR).resolve()
    with _lock:
        _cache.pop(root, None)
    close_shared(root)
