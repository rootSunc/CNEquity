"""What a lake records about its revisions: one row per publish, which one is current, the rest.

A revision is one publish of one dataset. Its record says who published it
(``run_id``, ``committed_at``), what it changed (``changed_partitions``,
``metadata``), what it wrote (``rows`` and a digest of them, ``rejected``), and
the identity readers pin (``revision``, a number per dataset, and
``revision_id``). Four small tables hold the records, each kept inline in the
catalog database:

* ``_revisions``: a row per dataset per publish, written in the snapshot that
  holds its rows; that row's own ``snapshot_id`` is the revision's snapshot.
* ``_revision_history``: the same columns and an explicit ``snapshot``, for
  revisions recorded before the lake kept ``_revisions`` in this shape; the
  snapshot is empty if the catalog no longer held it when the row was moved.
  Either table's snapshot is where the revision was committed, which retention
  may expire later; :func:`revision_snapshot` answers only for one still held.
* ``_sync_state``: each dataset's current revision, and whether its table has
  one row per key.
* ``_revision_reads``: where retention moved a kept revision's reads, a later
  snapshot holding the same rows.

A lake whose ``_revisions`` still has the earlier shape (``run``,
``partitions``, no revision ids) is read as it is, but not written:
:func:`prepare_record_tables`, which every writer calls, refuses it until the
upgrade has moved its rows to the history (:func:`move_lean_records`, run by
``equitylake_core.upgrade``). A column this shape gained is added by the
writer, as a dataset's new column is.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NamedTuple

from equitylake_core import hooks, snapshot_store
from equitylake_core.catalog import ALIAS, CATALOG_FILE, REVISIONS_TABLE, Catalog, quote_literal
from equitylake_core.catalog_cache import per_snapshot, read_with

__all__ = [
    "catalog_stamp",
    "changed_partitions",
    "content_digest",
    "current_revision_id",
    "current_revision_ids",
    "keys_unique",
    "LakeMigrationRequired",
    "live_snapshots",
    "prepare_record_tables",
    "READS_TABLE",
    "receipt_columns",
    "Records",
    "records",
    "Revision",
    "revision_read_snapshots",
    "revision_snapshot",
    "revision_snapshots",
    "set_current",
]

HISTORY_TABLE = "_revision_history"
CURRENT_TABLE = "_sync_state"
READS_TABLE = "_revision_reads"

#: What a publish says about itself.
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
#: What a publish wrote: the rows it left in the partitions it changed (those
#: *digest_where* selects, all of them when empty), and the rows it left out.
WRITE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("rows", "BIGINT"),
    ("rows_digest", "VARCHAR"),
    ("digest_algorithm", "VARCHAR"),
    ("digest_where", "VARCHAR"),
    ("rejected", "BIGINT"),
)
RECORD_COLUMNS = RECEIPT_COLUMNS + WRITE_COLUMNS
_KEYS = "dataset VARCHAR, revision_id VARCHAR, unique_keys BOOLEAN"
_RECORD_DDL = ", ".join(f"{name} {kind}" for name, kind in RECORD_COLUMNS)
_RECEIPT = ", ".join(name for name, _ in RECEIPT_COLUMNS)


def receipt_columns(receipt: dict) -> dict[str, object]:
    """The :data:`RECEIPT_COLUMNS` of a receipt: a mapping with those keys, lists and dicts as-is."""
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


# --- writing -------------------------------------------------------------------


def content_digest(
    dataset: str,
    schema_version: int,
    contract_fingerprint: str,
    files: Sequence[Mapping[str, Any]],
) -> str:
    """A revision's ``content_digest``: its dataset, shape and the files it wrote.

    *files* are ``{"path", "size_bytes", "sha256"}`` for each file the revision
    placed, ``path`` relative to the lake's data root and led by the dataset.
    """
    import hashlib

    payload = {
        "dataset": dataset,
        "schema_version": schema_version,
        "contract_fingerprint": contract_fingerprint,
        "files": [
            {"path": f["path"], "size_bytes": f["size_bytes"], "sha256": f["sha256"]} for f in files
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def changed_partitions(dataset: str, labels) -> list[str]:
    """``<dataset>/<label>`` for each partition a revision changed; the dataset alone for ``""``."""
    return sorted(f"{dataset}/{label}" if label else dataset for label in labels)


class LakeMigrationRequired(RuntimeError):
    """The lake stores something in an earlier shape; only an upgrade may rewrite it."""


def lean_records(catalog: Catalog) -> bool:
    """Whether ``_revisions`` still has the earlier shape (``run``, ``partitions``, no ids)."""
    return catalog.has_table(REVISIONS_TABLE) and "revision_id" not in catalog.column_types(
        REVISIONS_TABLE
    )


def lean_record_count(catalog: Catalog) -> int:
    """How many records of the earlier shape :func:`move_lean_records` would move."""
    if not lean_records(catalog):
        return 0
    row = catalog.execute(f"SELECT count(*) FROM {REVISIONS_TABLE}").fetchone()
    return int(row[0]) if row else 0


def prepare_record_tables(catalog: Catalog) -> None:
    """Make the record tables, in this shape, and keep their rows in the catalog database.

    Called by a writer outside its transaction: the catalog cannot set
    inlining for a table the same transaction made. Raises
    :class:`LakeMigrationRequired` on records of the earlier shape: moving
    them is the upgrade's, not a write's.
    """
    existing = set(catalog.tables())
    if REVISIONS_TABLE in existing and "revision_id" not in catalog.column_types(REVISIONS_TABLE):
        raise LakeMigrationRequired(
            "this lake keeps its revision records in an earlier shape and must be upgraded "
            f"before anything is written to it (owes core.revision-history): run "
            f"{hooks.upgrade_command()}"
        )
    if CURRENT_TABLE not in existing:
        catalog.execute(f"CREATE TABLE {CURRENT_TABLE} ({_KEYS})")
    if REVISIONS_TABLE not in existing:
        catalog.execute(f"CREATE TABLE {REVISIONS_TABLE} ({_KEYS}, {_RECORD_DDL})")
    if HISTORY_TABLE not in existing:
        catalog.execute(
            f"CREATE TABLE {HISTORY_TABLE} "
            f"(dataset VARCHAR, revision_id VARCHAR, snapshot BIGINT, unique_keys BOOLEAN, "
            f"{_RECORD_DDL})"
        )
    # Check inlining for both small record tables in one catalog query instead
    # of one per table, and only migrate columns on tables that already existed.
    inline_targets = (CURRENT_TABLE, REVISIONS_TABLE)
    inlined = {
        row[0]
        for row in catalog.execute(
            f"SELECT scope_entry FROM ducklake_options({quote_literal(ALIAS)}) "
            "WHERE option_name = 'data_inlining_row_limit' AND scope = 'TABLE' AND value = '10000'"
        ).fetchall()
    }
    for table in inline_targets:
        if f"main.{table}" not in inlined:
            catalog.keep_rows_inline(table)
    for table in (REVISIONS_TABLE, HISTORY_TABLE):
        if table not in existing:
            continue
        have = set(catalog.column_types(table))
        for name, kind in RECORD_COLUMNS:
            if name not in have:
                catalog.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")


def move_lean_records(catalog: Catalog) -> int:
    """Move records of the earlier shape (``run``, ``partitions``) into the history.

    A row's snapshot is its own ``snapshot_id``, which no update could keep, so
    the rows are copied into the history with it and the old table dropped,
    all in one commit; a row whose snapshot retention already expired keeps
    what it says with no snapshot (and no commit time). Revisions are
    numbered per dataset in publish order; the id is the snapshot and the
    number, so two copies of one lake name them alike. The latest of each
    dataset becomes current. Returns how many records moved; on a lake
    already in this shape, 0.
    """
    if not lean_records(catalog):
        return 0
    moved = lean_record_count(catalog)
    columns = set(catalog.column_types(REVISIONS_TABLE))
    rejected = "rejected" if "rejected" in columns else "NULL"
    with catalog.transaction(message="move revision records into the history"):
        catalog.execute(
            f"CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} "
            "(dataset VARCHAR, revision_id VARCHAR, snapshot BIGINT, unique_keys BOOLEAN)"
        )
        have = set(catalog.column_types(HISTORY_TABLE))
        for name, kind in RECORD_COLUMNS:
            if name not in have:
                catalog.execute(f"ALTER TABLE {HISTORY_TABLE} ADD COLUMN {name} {kind}")
        catalog.execute(
            f"INSERT INTO {HISTORY_TABLE} BY NAME "
            "SELECT dataset, revision_id, snapshot, NULL::BOOLEAN AS unique_keys, revision, "
            "run AS run_id, committed_at, changed_partitions, '{}' AS metadata, rows, "
            f"rows_digest, digest_algorithm, {rejected} AS rejected FROM ("
            "SELECT r.*, CASE WHEN s.snapshot_id IS NULL THEN NULL ELSE r.snapshot_id END "
            "AS snapshot, "
            "row_number() OVER (PARTITION BY r.dataset ORDER BY r.snapshot_id) AS revision, "
            "printf('%d-%d', r.snapshot_id, row_number() OVER "
            "(PARTITION BY r.dataset ORDER BY r.snapshot_id)) AS revision_id, "
            "strftime(s.snapshot_time AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%f+00:00') "
            "AS committed_at, "
            "CASE WHEN r.partitions IS NULL OR r.partitions = '' THEN '[]' "
            "ELSE to_json(string_split(r.partitions, ','))::VARCHAR END AS changed_partitions "
            f"FROM {REVISIONS_TABLE} r LEFT JOIN ducklake_snapshots({quote_literal(ALIAS)}) s "
            "ON s.snapshot_id = r.snapshot_id)"
        )
        catalog.execute(f"DROP TABLE {REVISIONS_TABLE}")
        catalog.execute(f"CREATE TABLE IF NOT EXISTS {CURRENT_TABLE} ({_KEYS})")
        catalog.execute(
            f"INSERT INTO {CURRENT_TABLE} "
            f"SELECT dataset, arg_max(revision_id, revision), NULL FROM {HISTORY_TABLE} "
            f"WHERE dataset NOT IN (SELECT dataset FROM {CURRENT_TABLE}) GROUP BY dataset"
        )
    # Outside the transaction: the empty tables of this shape, kept inline.
    prepare_record_tables(catalog)
    return moved


def next_revision(catalog: Catalog, dataset: str) -> int:
    """The number the next revision of *dataset* takes: one more than any recorded."""
    existing = set(catalog.tables())
    sources = [
        f"SELECT max(revision) AS r FROM {table} WHERE dataset = ?"
        for table in (REVISIONS_TABLE, HISTORY_TABLE)
        if table in existing
    ]
    if not sources:
        return 1
    row = catalog.execute(
        f"SELECT max(r) FROM ({' UNION ALL '.join(sources)})", [dataset] * len(sources)
    ).fetchone()
    return (int(row[0]) if row and row[0] is not None else 0) + 1


def set_current(catalog: Catalog, dataset: str, revision_id: str, unique: bool | None) -> None:
    """Make *revision_id* the current revision of *dataset*; inside the publishing transaction."""
    catalog.execute(f"CREATE TABLE IF NOT EXISTS {CURRENT_TABLE} ({_KEYS})")
    catalog.execute(f"DELETE FROM {CURRENT_TABLE} WHERE dataset = ?", [dataset])
    catalog.execute(f"INSERT INTO {CURRENT_TABLE} VALUES (?, ?, ?)", [dataset, revision_id, unique])


# --- looking revisions up on one connection ------------------------------------------------


class _Lookup(NamedTuple):
    """The small record tables of one catalog snapshot, read whole."""

    #: dataset -> (revision_id, unique_keys) of the current revision.
    current: dict[str, tuple[str, bool | None]]
    #: (dataset, revision_id) -> (snapshot, unique_keys), the latest snapshot holding it.
    snapshots: dict[tuple[str, str], tuple[int, bool]]


_lookup_lock = threading.Lock()


def _lookup(catalog: Catalog) -> _Lookup | None:
    """The record tables of a read-only catalog at its current snapshot, read once.

    Every filtered query on a catalog table costs about 0.13 s on a large lake
    whatever it reads, and a publish resolves a revision hundreds of times. A
    writer's catalog is never cached: its open transaction is newer than any
    snapshot. Kept on the connection, not by path: two copies of a catalog at
    one path can reach the same snapshot number with different contents.
    """
    if not catalog.read_only:
        return None
    current_snapshot = catalog.snapshot()
    with _lookup_lock:
        kept = getattr(catalog, "_record_lookup", None)
    if kept is not None and kept[0] == current_snapshot:
        return kept[1]
    ident = snapshot_store.identity(catalog, current_snapshot)
    stored = snapshot_store.load(catalog.root, "lookup", ident)
    if not snapshot_store.is_miss(stored):
        found = stored
    else:
        found = _read_lookup(catalog)
        snapshot_store.save(catalog.root, "lookup", ident, found)
    with _lookup_lock:
        catalog._record_lookup = (current_snapshot, found)
    return found


def _read_lookup(catalog: Catalog) -> _Lookup:
    tables = set(catalog.tables())
    current: dict[str, tuple[str, bool | None]] = {}
    if CURRENT_TABLE in tables:
        for dataset, revision_id, flag in catalog.execute(
            f"SELECT dataset, revision_id, unique_keys FROM {CURRENT_TABLE}"
        ).fetchall():
            current[dataset] = (revision_id, flag)
    return _Lookup(current, _snapshot_map(catalog, tables))


def _snapshot_map(catalog: Catalog, tables: set[str]) -> dict[tuple[str, str], tuple[int, bool]]:
    """Each revision at the latest snapshot it is read from (retention's moves applied)."""
    snapshots: dict[tuple[str, str], tuple[int, bool]] = {}
    sources = []
    # The history first, so ``_revisions`` wins where both name a revision.
    if HISTORY_TABLE in tables:
        sources.append(
            f"SELECT dataset, revision_id, snapshot, unique_keys FROM {HISTORY_TABLE} "
            "WHERE snapshot IS NOT NULL"
        )
    if REVISIONS_TABLE in tables and "revision_id" in catalog.column_types(REVISIONS_TABLE):
        sources.append(
            f"SELECT dataset, revision_id, snapshot_id, unique_keys FROM {REVISIONS_TABLE}"
        )
    for sql in sources:
        latest: dict[tuple[str, str], tuple[int, bool]] = {}
        for dataset, revision_id, snapshot, flag in catalog.execute(sql).fetchall():
            old = latest.get((dataset, revision_id))
            if old is None or int(snapshot) > old[0]:
                latest[(dataset, revision_id)] = (int(snapshot), bool(flag))
        snapshots.update(latest)
    if READS_TABLE in tables:
        snapshots.update(read_overrides(catalog))
    return snapshots


def read_overrides(catalog: Catalog) -> dict[tuple[str, str], tuple[int, bool]]:
    """Revisions whose reads retention moved: ``(dataset, revision_id) -> (snapshot, unique_keys)``."""
    if not catalog.has_table(READS_TABLE):
        return {}
    return {
        (dataset, revision_id): (int(snapshot), bool(flag))
        for dataset, revision_id, snapshot, flag in catalog.execute(
            f"SELECT dataset, revision_id, snapshot, unique_keys FROM {READS_TABLE}"
        ).fetchall()
    }


def _current_lookup(catalog: Catalog) -> dict[str, tuple[str, bool | None]] | None:
    """Current revision and key-uniqueness flag for every dataset on a read-only catalog.

    Reads only ``_sync_state`` so callers that never need ``_snapshot_map`` do
    not pay to scan ``_revisions``, ``_revision_history`` and ``_revision_reads``.
    """
    if not catalog.read_only:
        return None
    current_snapshot = catalog.snapshot()
    with _lookup_lock:
        full = getattr(catalog, "_record_lookup", None)
        if full is not None and full[0] == current_snapshot:
            return full[1].current
        kept = getattr(catalog, "_current_record_lookup", None)
    if kept is not None and kept[0] == current_snapshot:
        return kept[1]
    current: dict[str, tuple[str, bool | None]] = {}
    if catalog.has_table(CURRENT_TABLE):
        for dataset, revision_id, flag in catalog.execute(
            f"SELECT dataset, revision_id, unique_keys FROM {CURRENT_TABLE}"
        ).fetchall():
            current[dataset] = (revision_id, flag)
    with _lookup_lock:
        catalog._current_record_lookup = (current_snapshot, current)
    return current


def current_revision_id(catalog: Catalog, dataset: str) -> str | None:
    """The current revision of *dataset*: the one its table was last brought to."""
    current = _current_lookup(catalog)
    if current is not None:
        entry = current.get(dataset)
        return entry[0] if entry else None
    if not catalog.has_table(CURRENT_TABLE):
        return None
    row = catalog.execute(
        f"SELECT revision_id FROM {CURRENT_TABLE} WHERE dataset = ?", [dataset]
    ).fetchone()
    return row[0] if row else None


def current_revision_ids(catalog: Catalog) -> dict[str, str]:
    """The current revision of every dataset."""
    if not catalog.has_table(CURRENT_TABLE):
        return {}
    return dict(catalog.execute(f"SELECT dataset, revision_id FROM {CURRENT_TABLE}").fetchall())


def keys_unique(catalog: Catalog, dataset: str) -> bool | None:
    """Whether *dataset*'s table has one row per key; ``None`` when not yet checked."""
    current = _current_lookup(catalog)
    if current is not None:
        entry = current.get(dataset)
        return entry[1] if entry else None
    if not catalog.has_table(CURRENT_TABLE):
        return None
    row = catalog.execute(
        f"SELECT unique_keys FROM {CURRENT_TABLE} WHERE dataset = ?", [dataset]
    ).fetchone()
    return row[0] if row else None


def revision_snapshots(catalog: Catalog) -> list[tuple[str, str, int, bool]]:
    """``(dataset, revision_id, snapshot, unique_keys)`` of every revision the catalog names.

    Each at the snapshot it was recorded at; a revision recorded more than once
    appears once per record.
    """
    rows: list[tuple[str, str, int, bool]] = []
    if catalog.has_table(REVISIONS_TABLE) and "revision_id" in catalog.column_types(
        REVISIONS_TABLE
    ):
        rows += catalog.execute(
            f"SELECT dataset, revision_id, snapshot_id, unique_keys FROM {REVISIONS_TABLE}"
        ).fetchall()
    if catalog.has_table(HISTORY_TABLE):
        rows += catalog.execute(
            f"SELECT dataset, revision_id, snapshot, unique_keys FROM {HISTORY_TABLE} "
            "WHERE snapshot IS NOT NULL"
        ).fetchall()
    return [(d, r, int(s), bool(u)) for d, r, s, u in rows]


def revision_read_snapshots(catalog: Catalog) -> list[tuple[str, str, int, bool]]:
    """Like :func:`revision_snapshots`, once per revision, at the snapshot it is read from.

    That is the latest one recorded, unless retention moved the revision's
    reads to a later snapshot holding the same rows (:data:`READS_TABLE`).
    """
    found: dict[tuple[str, str], tuple[int, bool]] = {}
    for dataset, revision_id, snapshot, flag in revision_snapshots(catalog):
        key = (dataset, revision_id)
        if key not in found or snapshot > found[key][0]:
            found[key] = (snapshot, flag)
    found.update(read_overrides(catalog))
    return [(d, r, s, u) for (d, r), (s, u) in found.items()]


def live_snapshots(catalog: Catalog) -> set[int]:
    """Every snapshot the catalog still has; retention expires the others."""
    rows = catalog.execute(f"SELECT snapshot_id FROM ducklake_snapshots({quote_literal(ALIAS)})")
    return {int(snapshot) for (snapshot,) in rows.fetchall()}


def revision_snapshot(catalog: Catalog, dataset: str, revision_id: str) -> tuple[int, bool] | None:
    """The snapshot *dataset* is read from at *revision_id*, with its unique-keys flag.

    ``None`` when no revision has that id, or when retention let its rows go:
    the snapshot it was read from is no longer in the catalog.
    """
    lookup = _lookup(catalog)
    if lookup is not None:
        found = lookup.snapshots.get((dataset, revision_id))
    else:
        found = _snapshot_map(catalog, set(catalog.tables())).get((dataset, revision_id))
    if found is None:
        return None
    held = catalog.execute(
        f"SELECT 1 FROM ducklake_snapshots({quote_literal(ALIAS)}) WHERE snapshot_id = ?",
        [int(found[0])],
    ).fetchone()
    return found if held is not None else None


# --- the records of a lake, as a model ------------------------------------------------------


@dataclass(frozen=True)
class Revision:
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
    #: The catalog snapshot it was committed in, which retention may since have
    #: expired (:meth:`Records.revision_ids` says which revisions are still held);
    #: ``None`` for a revision recorded before the lake kept ``_revisions`` whose
    #: snapshot was already gone when the upgrade moved it.
    snapshot: int | None


def _revision(row) -> Revision:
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
    return Revision(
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


def _all_records_sql() -> str:
    """Every recorded revision, a ``_revisions`` row first when both tables name it."""
    return (
        f"SELECT dataset, revision_id, {_RECEIPT}, snapshot FROM ("
        f"SELECT dataset, revision_id, {_RECEIPT}, snapshot_id AS snapshot, 0 AS rank "
        f"FROM {REVISIONS_TABLE} "
        f"UNION ALL SELECT dataset, revision_id, {_RECEIPT}, snapshot, 1 AS rank "
        f"FROM {HISTORY_TABLE} WHERE revision IS NOT NULL"
        ") QUALIFY row_number() OVER (PARTITION BY dataset, revision_id "
        "ORDER BY rank, snapshot DESC NULLS LAST) = 1"
    )


def _has_model(catalog: Catalog) -> bool:
    return all(catalog.has_table(t) for t in (CURRENT_TABLE, REVISIONS_TABLE, HISTORY_TABLE)) and (
        "revision" in catalog.column_types(REVISIONS_TABLE)
    )


@dataclass
class Records:
    """The revisions of one lake as of one snapshot."""

    root: Path
    snapshot: int
    #: Each dataset's current revision; a dataset whose record is missing maps to ``None``.
    current: dict[str, Revision | None]
    _history: dict[str, list[Revision]] = field(default_factory=dict)
    _history_loaded: bool = False

    def history(self, dataset: str) -> list[Revision]:
        """Every recorded revision of *dataset*, oldest first."""
        if not self._history_loaded:
            # Every dataset in one query: each filtered query costs a full scan
            # of the union, and an inventory asks for every dataset in turn.
            def read(catalog: Catalog) -> list:
                if not _has_model(catalog):
                    return []
                return catalog.execute(
                    _all_records_sql() + " ORDER BY dataset, revision"
                ).fetchall()

            for row in read_with(self.root, read):
                self._history.setdefault(row[0], []).append(_revision(row))
            self._history_loaded = True
        return self._history.get(dataset, [])

    def revision_ids(self) -> set[tuple[str, str]]:
        """``(dataset, revision id)`` of every revision the catalog still holds rows for.

        A revision is held while the snapshot it is read from (its own, or the
        later one retention moved its reads to) is still in the catalog.
        """

        def read(catalog: Catalog) -> set[tuple[str, str]]:
            if not _has_model(catalog):
                return set()
            live = live_snapshots(catalog)
            return {
                (dataset, revision_id)
                for dataset, revision_id, snapshot, _ in revision_read_snapshots(catalog)
                if snapshot in live
            }

        return read_with(self.root, read)

    def find(self, dataset: str, revision: int | str) -> Revision | None:
        """The revision of *dataset* with this number or id."""
        for record in self.history(dataset):
            if (isinstance(revision, int) and record.revision == revision) or (
                isinstance(revision, str) and record.revision_id == revision
            ):
                return record
        return None


#: Records held while the catalog database and its WAL are unchanged.
_HELD_RECORDS: dict[Path, tuple[tuple[tuple[int, int], tuple[int, int]], Records | None]] = {}


def catalog_stamp(root: Path) -> tuple[tuple[int, int], tuple[int, int]]:
    """Identity of the catalog database files, without opening DuckLake."""

    def one(name: str) -> tuple[int, int]:
        try:
            info = (root / name).stat()
        except OSError:
            return (0, 0)
        return (info.st_mtime_ns, info.st_size)

    return (one(CATALOG_FILE), one(f"{CATALOG_FILE}-wal"))


def records(root: str | Path) -> Records | None:
    """The records of the lake at *root*, as of its latest snapshot; ``None`` without a catalog.

    Kept until the next commit, so every read of a pass shares one.
    """
    root = Path(root).resolve()
    if not (root / CATALOG_FILE).is_file():
        return None
    stamp = catalog_stamp(root)
    held = _HELD_RECORDS.get(root)
    if held is not None and held[0] == stamp:
        return held[1]
    stored = snapshot_store.load_any(root, "records_stamp")
    if (
        isinstance(stored, dict)
        and stored.get("version") == 1
        and stored.get("stamp") == stamp
        and (stored.get("records") is None or isinstance(stored.get("records"), Records))
    ):
        found = stored["records"]
        if len(_HELD_RECORDS) > 8:
            _HELD_RECORDS.clear()
        _HELD_RECORDS[root] = (stamp, found)
        return found

    def load(catalog: Catalog) -> Records | None:
        snapshot = catalog.snapshot()
        if snapshot is None:
            return None
        current: dict[str, Revision | None] = {}
        if _has_model(catalog):
            columns = ", ".join(f"r.{name}" for name, _ in RECEIPT_COLUMNS)
            rows = catalog.execute(
                f"SELECT s.dataset, r.revision_id, {columns}, r.snapshot FROM {CURRENT_TABLE} s "
                f"LEFT JOIN ({_all_records_sql()}) r "
                "ON r.dataset = s.dataset AND r.revision_id = s.revision_id"
            ).fetchall()
            current = {row[0]: (None if row[1] is None else _revision(row)) for row in rows}
        return Records(root, int(snapshot), current)

    found = per_snapshot(root, "records", load, persist="records")
    if catalog_stamp(root) == stamp:
        if len(_HELD_RECORDS) > 8:
            _HELD_RECORDS.clear()
        _HELD_RECORDS[root] = (stamp, found)
        snapshot_store.save_any(
            root, "records_stamp", {"version": 1, "stamp": stamp, "records": found}
        )
    return found
