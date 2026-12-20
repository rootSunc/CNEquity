"""A dataset's revisions as the lake catalog holds them: files, schema, statistics, scans.

A revision is the dataset's table at the snapshot that published it, or the
archive table a kept pre-0.25 revision was moved into. Every answer is for
exactly the revision asked for; ``None`` when the catalog does not hold it.
Rows are read by the core (``equitylake_core.read.scan``).
"""

from __future__ import annotations

import logging
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import NamedTuple

import polars as pl

from cnequity.config.resources import resources_for
from cnequity.storage.catalog_bridge import archived_revision, lake_root
from equitylake_core.catalog import ALIAS, CATALOG_FILE, Catalog, quote_identifier
from equitylake_core.catalog_cache import close_shared, reading
from equitylake_core.records import current_revision_id, keys_unique, revision_snapshot

logger = logging.getLogger(__name__)

#: Guards the memos below; the catalog itself is the process's shared one
#: (``equitylake_core.catalog_cache.reading``), held per lake while in use.
_lock = threading.Lock()


@contextmanager
def _reading(config) -> Iterator[Catalog | None]:
    """The shared read-only catalog of *config*'s lake, opened with its read budget; ``None`` without one."""
    root = lake_root(config).resolve()
    if not (root / CATALOG_FILE).exists():
        yield None
        return
    with reading(root, resources_for(config, "read").options()) as catalog:
        yield catalog


def close(config) -> None:
    """Close the shared connection to *config*'s lake, so the next read sees it as it is now."""
    with _lock:
        _tables.clear()
        _schemas.clear()
    close_shared(lake_root(config))


def close_all() -> None:
    with _lock:
        _tables.clear()
        _schemas.clear()
    close_shared()


def _resolve_revision(
    catalog, dataset: str, revision_id: str
) -> tuple[str, int | None, bool] | None:
    """``(table, snapshot, unique_keys)`` holding *dataset* at *revision_id*.

    The dataset's own table at the revision's snapshot (``None`` = latest),
    or, for a revision from before 0.25.0 that a hold kept, the archive table
    it was moved into (whose keys are not known to be unique).
    """
    if current_revision_id(catalog, dataset) == revision_id:
        return dataset, None, bool(keys_unique(catalog, dataset))
    found = revision_snapshot(catalog, dataset, revision_id)
    if found is not None:
        return dataset, found[0], found[1]
    archived = archived_revision(catalog, dataset, revision_id)
    return None if archived is None else (archived, None, False)


def _at(snapshot: int | None) -> str:
    return "" if snapshot is None else f" AT (VERSION => {int(snapshot)})"


class PublishedTable(NamedTuple):
    files: list[str]
    # Column name -> DuckDB type, in table order.
    columns: dict[str, str]
    unique_keys: bool


_MEMO_LIMIT = 2048
# (open catalog, snapshot, dataset, revision) -> PublishedTable or None; only
# the latest snapshot's answers are kept. Keyed on the connection, not the
# path: two copies of a catalog at one path can share a snapshot number.
_tables: dict[tuple[Catalog, int, str, str], PublishedTable | None] = {}
_schemas: dict[tuple[Catalog, int, str, str], pl.Schema] = {}
# (files, column, label SQL) -> partition labels. Data files never change once
# written, so the same files always hold the same labels.
_labels: dict[tuple[tuple[str, ...], str, str], list[str]] = {}


def _published_table(catalog, dataset: str, revision_id: str) -> PublishedTable | None:
    resolved = _resolve_revision(catalog, dataset, revision_id)
    if resolved is None:
        return None
    table, snapshot, unique = resolved
    files = catalog.data_files(table, snapshot)
    if not files:
        return None
    columns = catalog.column_types(table, snapshot)
    return PublishedTable(files, columns, unique)


def published_table(config, dataset: str, revision_id: str) -> PublishedTable | None:
    """The catalog's data files for exactly that revision of *dataset*.

    ``None`` when the catalog does not hold that revision, or the table is not
    file-complete; the caller then reads the generation.
    """
    from cnequity.read_trace import note

    note(dataset)
    try:
        with _reading(config) as catalog:
            if catalog is None:
                return None
            # Determined by the catalog's snapshot and the revision: a summary
            # asks the same question several times per dataset per page.
            key = (catalog, catalog.snapshot(), dataset, revision_id)
            with _lock:
                if key in _tables:
                    return _tables[key]
            disk = _load_published_table(config, dataset, revision_id)
            if disk is not None:
                resolved = _resolve_revision(catalog, dataset, revision_id)
                if resolved is not None and _published_stamp_matches(catalog):
                    with _lock:
                        _tables[key] = disk
                    return disk
                files = None if resolved is None else catalog.data_files(resolved[0], resolved[1])
                if files is not None and list(disk.files) == list(files):
                    _save_published_stamp(catalog)
                    with _lock:
                        _tables[key] = disk
                    return disk
            table = _published_table(catalog, dataset, revision_id)
            if table is not None:
                _save_published_table(config, dataset, revision_id, table)
            with _lock:
                if len(_tables) >= _MEMO_LIMIT or any(k[:2] != key[:2] for k in _tables):
                    _tables.clear()
                _tables[key] = table
            return table
    except Exception as exc:  # noqa: BLE001 - the generation is always a correct answer
        logger.warning("catalog files of %s unavailable, reading the generation: %s", dataset, exc)
        return None


def published_files(config, dataset: str, revision_id: str) -> tuple[list[str], pl.Schema] | None:
    """The catalog's data files for that revision, with the table's Polars schema."""
    table = published_table(config, dataset, revision_id)
    if table is None:
        return None
    try:
        with _reading(config) as catalog:
            if catalog is None:
                return None
            key = (catalog, catalog.snapshot(), dataset, revision_id)
            with _lock:
                schema = _schemas.get(key)
            if schema is None:
                cached = _load_schema(config, dataset, revision_id)
                if cached is not None and set(cached.names()) == set(table.columns):
                    schema = cached
            if schema is None:
                table_name, snapshot, _ = _resolve_revision(catalog, dataset, revision_id) or (
                    dataset,
                    None,
                    False,
                )
                relation = catalog.relation(
                    f"SELECT * FROM {ALIAS}.{quote_identifier(table_name)}{_at(snapshot)} LIMIT 0"
                )
                schema = relation.pl().schema
                _save_schema(config, dataset, revision_id, schema)
            with _lock:
                if len(_schemas) >= _MEMO_LIMIT or any(k[:2] != key[:2] for k in _schemas):
                    _schemas.clear()
                _schemas[key] = schema
    except Exception as exc:  # noqa: BLE001
        logger.warning("catalog schema of %s unavailable, scanning instead: %s", dataset, exc)
        return None
    return table.files, schema


def scan_revision(
    config,
    dataset: str,
    revision_id: str,
    *,
    partition_col: str | None = None,
    start: date | None = None,
    end: date | None = None,
) -> tuple[pl.LazyFrame, bool] | None:
    """A lazy scan of exactly that revision of *dataset*, with whether its keys are unique.

    Read by the core (``equitylake_core.read.scan``): the files of the
    revision's snapshot, or the catalog's own answer for a table whose files
    alone do not hold its rows. When *partition_col* is the dataset's date
    column, whole partition files outside [*start*, *end*] are skipped; the
    caller still filters rows. ``None`` when the catalog does not hold the
    revision or it has no rows.
    """
    from cnequity.domain.core_registry import core_spec
    from equitylake_core import read as core_read

    with _reading(config) as catalog:
        if catalog is None:
            return None
        resolved = _resolve_revision(catalog, dataset, revision_id)
        if resolved is None:
            return None
        table, snapshot, unique = resolved
        if catalog.data_files(table, snapshot) == []:
            return None
        described = catalog.execute(
            f"DESCRIBE SELECT * FROM {ALIAS}.{quote_identifier(table)}{_at(snapshot)}"
        ).fetchall()
        spec = core_spec(dataset, columns={row[0]: row[1] for row in described})
        prune = partition_col is not None and partition_col == spec.time
        prune = prune and spec.columns[spec.time] == "DATE"
        frame = core_read.scan(
            catalog,
            spec,
            snapshot=snapshot,
            table=table,
            start=start if prune else None,
            end=end if prune else None,
        )
        return frame, unique


def files_sql(table: PublishedTable, con) -> str:
    """A DuckDB relation over the table's files with exactly the table's columns.

    Files can carry the catalog's internal row-lineage columns, and a column
    added after a file was written is absent from that file; both are
    normalised here. *con* is used only to look at the files' columns.
    """
    paths = ", ".join("'" + path.replace("'", "''") + "'" for path in table.files)
    scan = f"read_parquet([{paths}], union_by_name = true, hive_partitioning = false)"
    present = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()}
    select = ", ".join(
        f"CAST({quote_identifier(name) if name in present else 'NULL'} AS {kind}) "
        f"AS {quote_identifier(name)}"
        for name, kind in table.columns.items()
    )
    return f"(SELECT {select} FROM {scan})"


def published_stats(config, dataset: str, revision_id: str, *, column: str | None):
    """Per-file statistics for exactly that revision of *dataset*, with its unique-keys flag.

    ``None`` under the same conditions as :func:`published_table`.
    """
    try:
        with _reading(config) as catalog:
            if catalog is None:
                return None
            resolved = _resolve_revision(catalog, dataset, revision_id)
            if resolved is None:
                return None
            table_name, snapshot, unique = resolved
            published = published_files(config, dataset, revision_id)
            if published is None:
                return None
            _files, schema = published
            if column is not None and column not in schema.names():
                column = None
            stats = catalog.file_stats(table_name, column, snapshot)
            if stats is None:
                return None
            return stats, unique, schema
    except Exception as exc:  # noqa: BLE001 - the generation is always a correct answer
        logger.warning(
            "catalog statistics of %s unavailable, reading the generation: %s", dataset, exc
        )
        return None


def catalog_partition_values(
    config, dataset: str, revision_id: str, *, column: str
) -> list[str] | None:
    """The partition labels (``2024-06``, ``2024Q2``) that hold rows in that revision.

    Labelled at the dataset's granularity, as its partition directories were.
    ``None`` when the catalog does not hold that revision.
    """
    from cnequity.domain.datasets import DATASETS

    table = published_table(config, dataset, revision_id)
    spec = DATASETS.get(dataset)
    if table is None or spec is None or column not in table.columns:
        return None
    name = quote_identifier(column)
    kind = table.columns[column]
    granularity = spec.partition_granularity
    if kind.startswith(("DATE", "TIMESTAMP")):
        label = {
            "day": f"strftime({name}, '%Y-%m-%d')",
            "month": f"strftime({name}, '%Y-%m')",
            "year": f"strftime({name}, '%Y')",
            "quarter": f"(year({name})::VARCHAR || 'Q' || quarter({name})::VARCHAR)",
        }.get(granularity)
        if label is None:
            return None
    else:
        label = f"CAST({name} AS VARCHAR)"
    memo = (tuple(table.files), column, label)
    with _lock:
        hit = _labels.get(memo)
    if hit is not None:
        return list(hit)
    disk = _load_labels(config, memo)
    if disk is not None:
        with _lock:
            _labels[memo] = disk
        return list(disk)
    # A file whose smallest and largest value share one label holds rows of
    # that label and no other, which the catalog's per-file statistics say
    # without opening it. Only the other files are read: scanning every file
    # made this cost grow with the dataset's history.
    found = set()
    unread = list(table.files)
    stats = published_stats(config, dataset, revision_id, column=column)
    if stats is not None:
        unread = []
        for item in stats[0]:
            low = _stat_label(item.low, kind, granularity)
            if low is not None and low == _stat_label(item.high, kind, granularity):
                found.add(low)
            else:
                unread.append(item.path)
    if unread:
        proved, unread = _labels_from_row_groups(unread, column, kind, granularity)
        found.update(proved)
    if unread:
        import duckdb

        con = duckdb.connect()
        try:
            resources_for(config, "read").apply(con)
            source = files_sql(table._replace(files=unread), con)
            rows = con.execute(
                f"SELECT DISTINCT {label} FROM {source} WHERE {name} IS NOT NULL"
            ).fetchall()
        finally:
            con.close()
        found.update(str(row[0]) for row in rows if row[0] is not None)
    labels = sorted(found)
    with _lock:
        if len(_labels) >= _MEMO_LIMIT:
            _labels.clear()
        _labels[memo] = labels
    _save_labels(config, memo, labels)
    return list(labels)


def _label_cache_key(memo: tuple) -> str:
    import hashlib

    files, column, label = memo
    digest = hashlib.sha256()
    digest.update(column.encode())
    digest.update(b"\0")
    digest.update(label.encode())
    for path in files:
        digest.update(b"\0")
        digest.update(path.encode())
    return digest.hexdigest()


_LABEL_DISK: dict[str, dict] = {}


def _label_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _LABEL_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "partition_labels")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _LABEL_DISK[key] = found
    return found


def _load_labels(config, memo: tuple) -> list[str] | None:
    from cnequity.storage.catalog_bridge import lake_root

    found = _label_disk(lake_root(config)).get(_label_cache_key(memo))
    return list(found) if isinstance(found, list) else None


def _save_labels(config, memo: tuple, labels: list[str]) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(config)
    payload = _label_disk(root)
    payload[_label_cache_key(memo)] = list(labels)
    snapshot_store.save_any(root, "partition_labels", {"version": 1, "items": payload})


_ISO_DATE = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
_PLAIN_KINDS = ("VARCHAR", "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT")


def column_bounds(config, dataset: str, column: str) -> tuple[date, date] | None:
    """Smallest and largest *column* value from catalog file statistics.

    ``None`` when any file lacks a usable statistic, so the caller can scan.
    """
    from cnequity.query.parquet_scan import _selection

    selected, _folder = _selection(config, dataset, None, None)
    if selected is None:
        return None
    cached = _load_bounds(config, dataset, selected, column)
    if isinstance(cached, tuple):
        return cached
    found = published_stats(config, dataset, selected, column=column)
    if found is None:
        return None
    stats, _unique, schema = found
    if column not in schema.names() or schema[column] != pl.Date:
        return None
    lows: list[date] = []
    highs: list[date] = []
    for item in stats:
        low = _stat_date(item.low)
        high = _stat_date(item.high)
        if low is None or high is None:
            return None
        lows.append(low)
        highs.append(high)
    if not lows:
        return None
    bounds = (min(lows), max(highs))
    _save_bounds(config, dataset, selected, column, bounds)
    return bounds


_BOUNDS_MISS = object()
_BOUNDS_DISK: dict[str, dict] = {}


def _bounds_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _BOUNDS_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "column_bounds")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _BOUNDS_DISK[key] = found
    return found


def _load_bounds(config, dataset: str, revision_id: str, column: str):
    from cnequity.storage.catalog_bridge import lake_root

    found = _bounds_disk(lake_root(config)).get((dataset, revision_id, column))
    if found is None:
        return _BOUNDS_MISS
    if (
        isinstance(found, (list, tuple))
        and len(found) == 2
        and all(isinstance(item, str) for item in found)
    ):
        return date.fromisoformat(found[0]), date.fromisoformat(found[1])
    return _BOUNDS_MISS


def _save_bounds(
    config, dataset: str, revision_id: str, column: str, bounds: tuple[date, date]
) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(config)
    payload = _bounds_disk(root)
    payload[(dataset, revision_id, column)] = (bounds[0].isoformat(), bounds[1].isoformat())
    snapshot_store.save_any(root, "column_bounds", {"version": 1, "items": payload})


def _stat_date(value: str | None) -> date | None:
    if value is None:
        return None
    match = _ISO_DATE.match(value)
    if match is None:
        return None
    year, month, day = match.groups()
    try:
        return date(int(year), int(month), int(day))
    except ValueError:
        return None


def _stat_text(value: object) -> str | None:
    if value is None:
        return None
    iso = getattr(value, "isoformat", None)
    if callable(iso):
        text = iso()
        return text if isinstance(text, str) else str(value)
    return str(value)


def _labels_from_row_groups(
    files: list[str], column: str, kind: str, granularity: str | None
) -> tuple[set[str], list[str]]:
    """Partition labels proved by Parquet row-group min/max, and files still unread.

    A merged file often holds many day labels, so the catalog's file min/max
    cannot name them. Each row group that sits inside one label can.
    """
    import duckdb

    listed = "[" + ", ".join("'" + path.replace("'", "''") + "'" for path in files) + "]"
    try:
        con = duckdb.connect()
        try:
            rows = con.execute(
                f"SELECT file_name, stats_min_value, stats_max_value "
                f"FROM parquet_metadata({listed}) WHERE path_in_schema = ?",
                [column],
            ).fetchall()
        finally:
            con.close()
    except Exception:  # noqa: BLE001 - the row scan remains a correct answer
        return set(), list(files)
    by_file: dict[str, list[tuple[object, object]]] = {path: [] for path in files}
    names = {Path(path).name: path for path in files}
    for file_name, low, high in rows:
        path = names.get(Path(str(file_name)).name)
        if path is None:
            continue
        by_file[path].append((low, high))
    found: set[str] = set()
    unread: list[str] = []
    for path in files:
        groups = by_file[path]
        labels: list[str] = []
        proved = bool(groups)
        for low, high in groups:
            start = _stat_label(_stat_text(low), kind, granularity)
            end = _stat_label(_stat_text(high), kind, granularity)
            if start is None or start != end:
                proved = False
                break
            labels.append(start)
        if proved:
            found.update(labels)
        else:
            unread.append(path)
    return found, unread


_TABLE_DISK: dict[str, dict] = {}
_SCHEMA_DISK: dict[str, dict] = {}


def _revision_disk(root, name: str, memo: dict[str, dict]) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = memo.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, name)
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        memo[key] = found
    return found


_PUBLISHED_STAMP: dict[str, tuple] = {}


def _published_stamp_matches(catalog) -> bool:
    from equitylake_core import snapshot_store
    from equitylake_core.records import catalog_stamp

    stamp = catalog_stamp(catalog.root)
    key = str(catalog.root)
    held = _PUBLISHED_STAMP.get(key)
    if held is not None and held[0] == stamp:
        return held[1]
    stored = snapshot_store.load_any(catalog.root, "published_tables")
    matched = isinstance(stored, dict) and stored.get("stamp") == stamp
    _PUBLISHED_STAMP[key] = (stamp, matched)
    return matched


def _save_published_stamp(catalog) -> None:
    from equitylake_core import snapshot_store
    from equitylake_core.records import catalog_stamp

    payload = _revision_disk(catalog.root, "published_tables", _TABLE_DISK)
    stamp = catalog_stamp(catalog.root)
    snapshot_store.save_any(
        catalog.root,
        "published_tables",
        {"version": 1, "stamp": stamp, "items": payload},
    )
    _PUBLISHED_STAMP[str(catalog.root)] = (stamp, True)


def _load_published_table(config, dataset: str, revision_id: str) -> PublishedTable | None:
    from cnequity.storage.catalog_bridge import lake_root

    found = _revision_disk(lake_root(config), "published_tables", _TABLE_DISK).get(
        (dataset, revision_id)
    )
    return found if isinstance(found, PublishedTable) else None


def _save_published_table(config, dataset: str, revision_id: str, table: PublishedTable) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(config)
    payload = _revision_disk(root, "published_tables", _TABLE_DISK)
    payload[(dataset, revision_id)] = table
    from equitylake_core.records import catalog_stamp

    stamp = catalog_stamp(root)
    snapshot_store.save_any(
        root,
        "published_tables",
        {"version": 1, "stamp": stamp, "items": payload},
    )
    _PUBLISHED_STAMP[str(root)] = (stamp, True)


def _load_schema(config, dataset: str, revision_id: str) -> pl.Schema | None:
    from cnequity.storage.catalog_bridge import lake_root

    found = _revision_disk(lake_root(config), "published_schemas", _SCHEMA_DISK).get(
        (dataset, revision_id)
    )
    return found if isinstance(found, pl.Schema) else None


def _save_schema(config, dataset: str, revision_id: str, schema: pl.Schema) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(config)
    payload = _revision_disk(root, "published_schemas", _SCHEMA_DISK)
    payload[(dataset, revision_id)] = schema
    snapshot_store.save_any(root, "published_schemas", {"version": 1, "items": payload})


def _stat_label(value: str | None, kind: str, granularity: str | None) -> str | None:
    """The partition label of a catalog statistic, as the scan would print it.

    ``None`` when the text cannot be labelled with certainty (a zoned
    timestamp, a float, an unexpected spelling): that file is then read.
    """
    if value is None:
        return None
    if kind.startswith(("DATE", "TIMESTAMP")):
        match = _ISO_DATE.match(value)
        if match is None or "TIME ZONE" in kind:
            return None
        year, month, day = match.groups()
        return {
            "day": f"{year}-{month}-{day}",
            "month": f"{year}-{month}",
            "year": year,
            "quarter": f"{year}Q{(int(month) - 1) // 3 + 1}",
        }.get(granularity or "")
    return value if kind in _PLAIN_KINDS else None
