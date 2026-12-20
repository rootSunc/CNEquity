"""A dataset's published data as groups of files, from the lake catalog or the generation.

Code that works one partition at a time (coverage answers cached per
partition, read-size estimates, per-day derivations) used to walk the
committed generation's ``<column>=<value>`` directories. The lake catalog
lays files out by its own rules, so that walk does not carry over. This
module gives both layouts one shape:

* a :class:`FileGroup` is a set of files whose rows no other group holds;
* ``low``/``high`` bound the partition column inside the group;
* ``root`` is the directory every group's ``key`` is relative to, so a
  per-group cache can stamp the files the way ``storage.partition_cache`` does.

From the catalog every data file is its own group and its range comes from
the catalog's per-file statistics; from a generation a group is one
partition directory and its range is the directory's period.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

from cnequity.domain.datasets import DATASETS
from equitylake_core.partitions import parse_partition

#: Combined day digests for a published file list. The partition cache already
#: skips unchanged files; this skips restamping and recombining them.
_DIGESTS: dict[tuple, dict[date, str]] = {}


@dataclass(frozen=True)
class FileGroup:
    key: str
    files: tuple[Path, ...]
    low: date | None
    high: date | None
    bytes: int
    rows: int

    def overlaps(self, start: date | None, end: date | None) -> bool:
        """Whether the group can hold rows in ``[start, end]``; unknown bounds overlap."""
        if start is not None and self.high is not None and self.high < start:
            return False
        if end is not None and self.low is not None and self.low > end:
            return False
        return True


@dataclass(frozen=True)
class Published:
    dataset: str
    root: Path
    groups: tuple[FileGroup, ...]
    from_catalog: bool
    # One row per primary key across the whole dataset.
    unique_keys: bool
    # The catalog table's schema; ``None`` for a generation, whose files say.
    schema: pl.Schema | None = None

    @property
    def files(self) -> list[Path]:
        return [path for group in self.groups for path in group.files]

    def in_range(self, start: date | None, end: date | None) -> list[FileGroup]:
        return [group for group in self.groups if group.overlaps(start, end)]

    def identity(self) -> str:
        """Changes whenever a published row may have: a cache key, not a content digest.

        Catalog files are never rewritten in place, so their names suffice; a
        generation's files are named by partition, so their sizes and times
        are added. A merge that only moves rows still changes it, which costs
        one recomputation and never hides a change.
        """
        entries = []
        for group in self.groups:
            for path in group.files:
                relative = Path(path).relative_to(self.root).as_posix()
                if self.from_catalog:
                    entries.append(relative)
                else:
                    info = Path(path).stat()
                    entries.append(f"{relative}|{info.st_size}|{info.st_mtime_ns}")
        source = "catalog" if self.from_catalog else "generation"
        return hashlib.sha256("\n".join([source, *sorted(entries)]).encode()).hexdigest()

    def scan(self, groups: list[FileGroup] | None = None) -> pl.LazyFrame | None:
        """A lazy scan of the published rows (of *groups*, if given), or ``None`` if empty.

        Catalog files are read against the table's schema: a file can carry the
        catalog's internal row-lineage columns, which are left out, and lack a
        column added after it was written, which reads as null.
        """
        files = [
            path for group in (self.groups if groups is None else groups) for path in group.files
        ]
        if not files:
            return None
        if self.schema is not None:
            return pl.scan_parquet(
                [str(path) for path in files],
                schema=self.schema,
                hive_partitioning=False,
                missing_columns="insert",
                extra_columns="ignore",
            )
        from cnequity.query.parquet_scan import scan_parquet_files

        return scan_parquet_files(files)


def _as_date(value: str | None, *, upper: bool) -> date | None:
    """A column statistic as a date; a period label (``2024Q3``) is its first or last day."""
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        period = parse_partition(str(value))
        if period is None:
            return None
        return period.end if upper else period.start


def _from_catalog(config, dataset: str, revision: str) -> Published | None:
    from cnequity.query.catalog_read import published_stats
    from cnequity.storage.catalog_bridge import lake_root
    from cnequity.storage.lake_write import _LAID_OUT
    from equitylake_core.catalog import lake_data_root

    identity = (dataset, revision)
    table = lake_data_root(lake_root(config)) / "main" / dataset
    column = DATASETS[dataset].partition_col
    found = published_stats(config, *identity, column=None)
    if found is None:
        return None
    stats, unique, schema = found
    if not stats:
        return None

    def folder(path: str) -> str | None:
        """The partition folder of a file the lake's writers laid out, else ``None``."""
        relative = Path(path)
        if table not in relative.parents or not _LAID_OUT.match(relative.name):
            return None
        parts = relative.relative_to(table).parts
        return parts[0] if len(parts) == 2 else "" if len(parts) == 1 else None

    folders = [folder(item.path) for item in stats]
    if None not in folders:
        # One group per partition: its range is the partition's period, as in
        # a generation, so nothing is read from the catalog's statistics.
        grouped: dict[str, list] = {}
        for name, item in zip(folders, stats, strict=True):
            grouped.setdefault(name, []).append(item)
        groups = []
        for name, items in sorted(grouped.items()):
            period = parse_partition(name) if name and column else None
            groups.append(
                FileGroup(
                    key=name,
                    files=tuple(Path(item.path) for item in sorted(items, key=lambda i: i.path)),
                    low=period.start if period else None,
                    high=period.end if period else None,
                    bytes=sum(item.bytes for item in items),
                    rows=sum(item.rows for item in items),
                )
            )
        return Published(dataset, table, tuple(groups), True, unique, schema)
    # Files the catalog laid out itself: every file is a group, bounded by its statistics.
    found = published_stats(config, *identity, column=column)
    if found is None:
        return None
    stats, unique, schema = found
    root = Path(stats[0].path).parent
    while root.name.startswith(("year=", "month=")):
        root = root.parent
    if any(root not in Path(item.path).parents for item in stats):
        root = table
    groups = tuple(
        FileGroup(
            key=Path(item.path).relative_to(root).as_posix(),
            files=(Path(item.path),),
            low=_as_date(item.low, upper=False),
            high=_as_date(item.high, upper=True),
            bytes=item.bytes,
            rows=item.rows,
        )
        for item in stats
    )
    return Published(dataset, root, groups, True, unique, schema)


def _footer_rows(path: Path) -> int:
    """A file's row count from its footer; an unreadable file counts as empty.

    Sizing is a guard, not a reader: the read that follows reports the broken
    file in its own words.
    """
    try:
        return pq.ParquetFile(path).metadata.num_rows
    except (OSError, ValueError):
        return 0


def _from_generation(dataset: str, root: Path) -> Published:
    """One group per partition directory, or one group for an unpartitioned dataset."""
    by_part: dict[str, list[Path]] = {}
    for path in sorted(root.rglob("*.parquet")) if root.is_dir() else []:
        relative = path.relative_to(root)
        head = relative.parts[0] if len(relative.parts) > 1 and "=" in relative.parts[0] else ""
        by_part.setdefault(head, []).append(path)
    groups = []
    for part, files in sorted(by_part.items()):
        period = parse_partition(part.partition("=")[2]) if part else None
        groups.append(
            FileGroup(
                key=part,
                files=tuple(files),
                low=period.start if period else None,
                high=period.end if period else None,
                bytes=sum(path.stat().st_size for path in files),
                rows=sum(_footer_rows(path) for path in files),
            )
        )
    return Published(dataset, root, tuple(groups), False, False)


#: Catalog file groups already built for one dataset revision.
_PUBLISHED: dict[tuple, Published | None] = {}


def catalog_published(config, dataset: str, read_context=None) -> Published | None:
    """*dataset*'s published files when the lake catalog holds them, else ``None``."""
    from cnequity.read_trace import note

    note(dataset)
    from cnequity.storage.read_context import selected_revision

    revision = selected_revision(config, dataset, read_context)
    if revision is None:
        return None
    key = (str(config.data_root), dataset, revision)
    if key in _PUBLISHED:
        return _PUBLISHED[key]
    stored = _load_published(config, key)
    if stored is not None:
        _PUBLISHED[key] = stored
        return stored
    found = _from_catalog(config, dataset, revision)
    if len(_PUBLISHED) > 256:
        _PUBLISHED.clear()
    _PUBLISHED[key] = found
    _save_published(config, key, found)
    return found


_PUBLISHED_DISK: dict[str, dict] = {}


def _published_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _PUBLISHED_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "catalog_published")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _PUBLISHED_DISK[key] = found
    return found


def _load_published(config, key: tuple) -> Published | None:
    from cnequity.storage.catalog_bridge import lake_root

    found = _published_disk(lake_root(config)).get(key)
    return found if isinstance(found, Published) else None


def _save_published(config, key: tuple, found: Published | None) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    if found is None:
        return
    root = lake_root(config)
    payload = _published_disk(root)
    if len(payload) > 256:
        payload.clear()
    payload[key] = found
    snapshot_store.save_any(root, "catalog_published", {"version": 1, "items": payload})


def published(config, dataset: str, read_context=None) -> Published:
    """*dataset*'s published files, pinned by *read_context* when one is given.

    A lake reads only its catalog; a folder without one is read as it is.
    """
    from cnequity.read_trace import note

    note(dataset)
    from cnequity.storage.locator import logical_root
    from cnequity.storage.revisions import is_lake_meta

    found = catalog_published(config, dataset, read_context)
    if found is not None:
        return found
    root = logical_root(config, dataset)
    if is_lake_meta(config.meta_root):
        # A lake that has published none of it holds no rows.
        return Published(dataset, root, (), False, False)
    return _from_generation(dataset, root)


#: Bump when the digest computation changes; every cached answer is then recomputed.
_DIGEST_VERSION = 2


def _digest_columns(dataset: str) -> list[str]:
    """The columns a row hash covers: the registry's, in name order.

    Not the files' columns: catalog files can carry internal columns, and an
    optional column a file predates must hash the same as a stored null.
    """
    from cnequity.domain.schemas import DATASET_SCHEMAS

    return sorted(DATASET_SCHEMAS[dataset])


def _day_rows_sql(scan: str, present: set[str], dataset: str, column: str) -> str:
    values = ", ".join(
        f'"{name}"' if name in present else "NULL" for name in _digest_columns(dataset)
    )
    return (
        f'SELECT CAST("{column}" AS DATE) AS day, count(*), '
        "bit_xor(h)::VARCHAR, sum(h::HUGEINT)::VARCHAR "
        f'FROM (SELECT "{column}", hash({values}) AS h FROM {scan}) GROUP BY 1'
    )


def _digest(count: int, xor: int, total: int) -> str:
    return hashlib.sha256(f"{count}:{xor}:{total}".encode()).hexdigest()


def frame_day_digests(frame: pl.DataFrame, dataset: str) -> dict[date, str]:
    """:func:`day_digests` of rows not yet published, e.g. a derivation's output."""
    import duckdb

    column = DATASETS[dataset].partition_col
    con = duckdb.connect()
    try:
        con.register("frame_rows", frame)
        rows = con.execute(
            _day_rows_sql("frame_rows", set(frame.columns), dataset, column)
        ).fetchall()
    finally:
        con.close()
    return {day: _digest(c, int(x), int(t)) for day, c, x, t in rows if day}


def day_digests(config, dataset: str, read_context=None) -> dict[date, str]:
    """A content digest of *dataset*'s published rows on each day of its partition column.

    A day's digest changes exactly when that day's rows do, whatever files
    hold them: moving rows between files (a merge, the catalog's own layout)
    leaves it unchanged. It is the order-independent combination of one
    hash per row over the registry's columns, so it is computed per file
    group and cached under the group's stamp (``storage.partition_cache``),
    and only groups whose files changed are read again.
    """
    import duckdb

    from cnequity.storage.partition_cache import cached_partition_values

    column = DATASETS[dataset].partition_col
    if column is None:
        raise ValueError(f"{dataset} has no partition column to digest by")
    store = published(config, dataset, read_context)
    if not store.groups:
        return {}
    memo = (
        str(config.data_root),
        dataset,
        tuple((group.key, tuple(str(path) for path in group.files)) for group in store.groups),
        _DIGEST_VERSION,
        _duckdb_major_minor(),
    )
    hit = _DIGESTS.get(memo)
    if hit is not None:
        return dict(hit)
    stored = _load_digests(config, memo)
    if stored is not None:
        _DIGESTS[memo] = stored
        return dict(stored)

    def compute(files: list[Path]) -> list:
        paths = ", ".join("'" + Path(path).as_posix().replace("'", "''") + "'" for path in files)
        scan = f"read_parquet([{paths}], union_by_name = true, hive_partitioning = false)"
        con = duckdb.connect()
        try:
            present = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()}
            rows = con.execute(_day_rows_sql(scan, present, dataset, column)).fetchall()
        finally:
            con.close()
        return [[day.isoformat(), count, xor, total] for day, count, xor, total in rows if day]

    answers = cached_partition_values(
        config.meta_root,
        store.root,
        f"day_digests-{dataset}",
        {group.key: list(group.files) for group in store.groups},
        compute,
        version=_DIGEST_VERSION * 1000 + _duckdb_major_minor(),
    )
    combined: dict[str, list[int]] = {}
    for parts in answers.values():
        for day, count, xor, total in parts:
            entry = combined.setdefault(day, [0, 0, 0])
            entry[0] += int(count)
            entry[1] ^= int(xor)
            entry[2] += int(total)
    found = {date.fromisoformat(day): _digest(*entry) for day, entry in combined.items()}
    if len(_DIGESTS) > 32:
        _DIGESTS.clear()
    _DIGESTS[memo] = found
    _save_digests(config, memo, found)
    return dict(found)


_DIGEST_DISK: dict[str, dict] = {}


def _digest_disk(root) -> dict:
    from equitylake_core import snapshot_store

    key = str(root)
    found = _DIGEST_DISK.get(key)
    if found is None:
        stored = snapshot_store.load_any(root, "day_digests")
        found = (
            dict(stored["items"])
            if isinstance(stored, dict)
            and stored.get("version") == 1
            and isinstance(stored.get("items"), dict)
            else {}
        )
        _DIGEST_DISK[key] = found
    return found


def _digest_cache_key(memo: tuple) -> str:
    import hashlib

    digest = hashlib.sha256(repr(memo).encode())
    return digest.hexdigest()


def _load_digests(config, memo: tuple) -> dict[date, str] | None:
    from cnequity.storage.catalog_bridge import lake_root

    found = _digest_disk(lake_root(config)).get(_digest_cache_key(memo))
    if not isinstance(found, dict):
        return None
    try:
        return {date.fromisoformat(day): value for day, value in found.items()}
    except (TypeError, ValueError):
        return None


def _save_digests(config, memo: tuple, found: dict[date, str]) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    root = lake_root(config)
    payload = _digest_disk(root)
    payload[_digest_cache_key(memo)] = {day.isoformat(): value for day, value in found.items()}
    snapshot_store.save_any(root, "day_digests", {"version": 1, "items": payload})


def period_digest(days: dict[date, str], period_days) -> str | None:
    """One digest for several days (a month of futures bars), or ``None`` if none has rows."""
    found = sorted(f"{day.isoformat()}:{days[day]}" for day in period_days if day in days)
    return hashlib.sha256("\n".join(found).encode()).hexdigest() if found else None


def _duckdb_major_minor() -> int:
    """Row hashes are DuckDB's; a new DuckDB may hash differently."""
    import duckdb

    major, minor, *_ = (int(part) for part in duckdb.__version__.split(".")[:2] + ["0"])
    return major * 100 + minor
