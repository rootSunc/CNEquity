"""A lake of declared datasets: rows go in, partition files come out, one snapshot per write.

A :class:`Lake` is a catalog directory plus the :class:`~equitylake_core.spec.Registry`
of the market it serves. A writer hands it rows (:meth:`LakeWrite.put`,
:meth:`LakeWrite.replace`); on :meth:`LakeWrite.commit` every partition those
rows change is written once, as one file sorted by the dataset's key, and all
of them become visible in one catalog snapshot together with a ``_revisions``
row per dataset.

Layout: ``data/main/<dataset>/<partition label>/part.<8 hex>.parquet``, or
straight under ``data/main/<dataset>/`` for a dataset in one file. A file
belongs to exactly one partition and is never written again; the directory
name is the partition, so a reader needs no catalog internals to prune.

What a write refuses, and what it only records:

* A frame with a column the dataset does not declare, or without a key
  column, is a programming error: :class:`ValueError`, nothing staged.
* A row that breaks a hard rule (a NULL key column other than an interval's start, a value that is not of the
  column's type, a NaN or infinite number, a declared :class:`Rule`, two
  different rows with one key in the same frame) is left out and counted in
  ``_rejects``; the rest of the frame is stored.
* A write that would change nothing makes no snapshot.

Each dataset a commit changes gets a revision: a number and an id, recorded in
``_revisions`` with what it wrote and made current (``equitylake_core.records``).

A write also says what it asked a source for and got nothing to store
(:meth:`LakeWrite.empty`). That goes into ``_attempts`` in the same snapshot,
so the planner does not take an empty cell for one nobody asked about.

When a publication moves a dataset's newest session or day forward, the
same snapshot records that moment in ``_arrivals``.

Only the commit holds the lake lock. Merging runs without it and is
protected by a check under the lock: a dataset another writer published to
since this write looked at it refuses the commit, and the write is run again.
"""

from __future__ import annotations

import json
import re
import shutil
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from equitylake_core import adjust as adjusting
from equitylake_core import arrivals, derived, repairs
from equitylake_core.catalog import (
    CATALOG_FILE,
    DATA_DIR,
    DATA_LINK,
    Catalog,
    CatalogError,
    _snapshot_reader,
    pinned_snapshots,
    quote_identifier,
    quote_literal,
)
from equitylake_core.catalog import REVISIONS_TABLE as REVISIONS
from equitylake_core.coverage import ATTEMPT_COLUMNS, ATTEMPTS, Cell, cell_keys
from equitylake_core.intervals import Identity
from equitylake_core.lock import LAKE_LOCK_FILE, lake_operation, lake_read
from equitylake_core.market import Adjustment, Arbitration, DefaultScope, Read, SourceRules
from equitylake_core.read import _day, as_of_moment, empty, load
from equitylake_core.read import rows as read_rows
from equitylake_core.records import (
    HISTORY_TABLE,
    changed_partitions,
    content_digest,
    current_revision_ids,
    keys_unique,
    next_revision,
    prepare_record_tables,
    set_current,
)
from equitylake_core.spec import _NAME, DatasetSpec, Registry
from equitylake_core.write import Write, WriteRejected, files_digest

__all__ = [
    "Commit",
    "InputChanged",
    "lake_file_name",
    "PartitionFiles",
    "DatasetSummary",
    "Lake",
    "LakeWrite",
    "Scan",
]

#: Rows a write left out, counted by reason, with a few of them as JSON.
REJECTS = "_rejects"
STAGING_DIR = "staging"
#: The lake lock (:func:`equitylake_core.lock.lake_lock`); its writable catalog holds it.
LOCK_FILE = LAKE_LOCK_FILE


class Scan:
    """The lazy form of :meth:`Lake.load`. :meth:`collect` returns that frame.

    A read of stored rows keeps the snapshot pinned until it is collected or
    closed. Identity and adjustment run at collect.
    """

    def __init__(
        self,
        collect: Callable[[], pl.DataFrame],
        *,
        lazy: Callable[[], pl.LazyFrame] | None = None,
        close: Callable[[], None] | None = None,
    ) -> None:
        self._collect = collect
        self._lazy = lazy
        self._close = close

    def collect(self) -> pl.DataFrame:
        """The rows :meth:`Lake.load` returns for the same arguments."""
        try:
            return self._collect()
        finally:
            self.close()

    def lazy(self) -> pl.LazyFrame:
        """The stored rows, while this scan still holds the snapshot.

        A read that identifies securities or adjusts prices collects first:
        those steps run on a frame.
        """
        if self._lazy is None:
            return self.collect().lazy()
        return self._lazy()

    def close(self) -> None:
        """Release the snapshot this scan holds, if it still holds one."""
        close, self._close = self._close, None
        if close is not None:
            close()

    def __enter__(self) -> Scan:
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


_RECORD_TABLES = {
    REJECTS: "dataset VARCHAR, run VARCHAR, reason VARCHAR, rows BIGINT, sample VARCHAR",
    ATTEMPTS: ATTEMPT_COLUMNS,
    arrivals.TABLE: arrivals.TABLE_SQL,
    derived.TABLE: derived.TABLE_SQL,
}
_FLOATS = frozenset({"DOUBLE", "FLOAT"})
_INTEGERS = frozenset(
    {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"}
    | {"UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}
)
_SAMPLE_ROWS = 3
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class Commit:
    """What one committed write changed."""

    snapshot: int
    #: Rows each dataset holds in the partitions this write changed.
    rows: dict[str, int]
    partitions: dict[str, tuple[str, ...]]
    #: Rows left out of each dataset, by the reason they were refused.
    rejected: dict[str, dict[str, int]]
    #: The ``_revisions`` row this write recorded for each dataset it changed.
    revisions: dict[str, dict[str, Any]] = field(default_factory=dict)


class InputChanged(WriteRejected):
    """A dataset the write rests on moved since it was read; run the write again."""

    def __init__(self, dataset: str, since: str = "this one read it"):
        super().__init__(f"{dataset} was published by another write since {since}; run it again")
        self.dataset = dataset


@dataclass(frozen=True)
class PartitionFiles:
    """One partition whose new data files the market wrote itself.

    See :meth:`LakeWrite.swap_partitions`. Paths in *remove* and *keep* are
    data files of the lake the write was opened on.
    """

    label: str
    #: SQL selecting the partition's rows; ``None`` for the whole table.
    where: str | None
    #: The lake folder its files go in, relative to the table's folder.
    folder: str = ""
    add: tuple[Path, ...] = ()
    remove: tuple[str, ...] = ()
    keep: tuple[str, ...] = ()


@dataclass
class _MarketSwap:
    partitions: tuple[PartitionFiles, ...]
    base: str | None
    files_root: Path
    partition_column: str | None
    metadata: dict[str, Any]
    identity: Mapping[str, Any] | None
    unpartition: bool
    name: Callable[[Path], str]
    schema_version: int
    contract_fingerprint: str
    rows_unchanged: bool = False


#: The expectation of a dataset two expectations disagree about: no revision has this id.
_CONFLICTING = "\x00conflicting expectations"


#: Past this many rows a whole-table key check does not fit in memory; it goes
#: one month of the partition column at a time.
WHOLE_TABLE_CHECK_MAX_ROWS = 100_000_000


def _duplicate_keys(catalog: Catalog, spec: DatasetSpec, where: str | None = None) -> bool:
    keys = ", ".join(quote_identifier(key) for key in spec.key)
    scope = f" WHERE {where}" if where else ""
    return (
        catalog.execute(
            f"SELECT 1 FROM {quote_identifier(spec.name)}{scope} "
            f"GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
        ).fetchone()
        is not None
    )


def _files_have_duplicate_keys(catalog: Catalog, spec: DatasetSpec, files: list[str]) -> bool:
    if not files:
        return False
    keys = ", ".join(quote_identifier(key) for key in spec.key)
    listed = ", ".join(quote_literal(path) for path in files)
    return (
        catalog.execute(
            f"SELECT 1 FROM read_parquet([{listed}], union_by_name => true, "
            f"hive_partitioning => false) GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
        ).fetchone()
        is not None
    )


def _date_key_column(catalog: Catalog, spec: DatasetSpec, column: str | None) -> str | None:
    """*column*, when it is a date key column: partitions by it then cannot share a key."""
    if not column or column not in spec.key:
        return None
    kind = catalog.column_types(spec.name).get(column, "")
    return column if kind.startswith(("DATE", "TIMESTAMP")) else None


def _table_keys_unique(catalog: Catalog, spec: DatasetSpec, column: str | None) -> bool:
    """One row per key in the whole table."""
    if not spec.unique or not set(spec.key) <= set(catalog.column_types(spec.name)):
        return False
    table = quote_identifier(spec.name)
    found = catalog.execute(f"SELECT count(*) FROM {table}").fetchone()
    rows = int(found[0]) if found else 0
    if rows <= WHOLE_TABLE_CHECK_MAX_ROWS:
        return not _duplicate_keys(catalog, spec)
    column = _date_key_column(catalog, spec, column)
    if column is None:
        return False
    name = quote_identifier(column)
    months = catalog.execute(f"SELECT DISTINCT year({name}), month({name}) FROM {table}").fetchall()
    return not any(
        _duplicate_keys(catalog, spec, f"year({name}) = {year} AND month({name}) = {month}")
        for year, month in months
        if year is not None
    )


@dataclass(frozen=True)
class DatasetSummary:
    dataset: str
    rows: int
    files: int
    #: Smallest and largest value of the time column, as text; ``None`` without one.
    first: str | None
    last: str | None
    #: The snapshot of the dataset's latest revision; ``None`` if it was never written.
    snapshot: int | None


@dataclass
class _Pending:
    table: str
    replace: bool = False
    #: reason -> [rows, samples]
    rejects: dict[str, list[Any]] = field(default_factory=dict)


@dataclass(frozen=True)
class _Change:
    label: str
    add: tuple[Path, ...]
    remove: tuple[str, ...]


def _prepare_records(catalog: Catalog) -> None:
    """Make the record tables and keep their rows in the catalog database.

    Outside a transaction: the catalog cannot set inlining for a table the
    same transaction made.
    """
    prepare_record_tables(catalog)
    for table, columns in _RECORD_TABLES.items():
        if not catalog.has_table(table):
            catalog.execute(f"CREATE TABLE {table} ({columns})")
        catalog.keep_rows_inline(table)


def _head(catalog: Catalog, dataset: str) -> int | None:
    """The snapshot of *dataset*'s latest revision, wherever it is recorded."""
    found = []
    if catalog.has_table(REVISIONS):
        rows = catalog.records(REVISIONS, "dataset, snapshot_id")
        found += rows.filter(pl.col("dataset") == dataset)["snapshot_id"].to_list()
    if catalog.has_table(HISTORY_TABLE):
        rows = catalog.records(HISTORY_TABLE, "dataset, snapshot")
        found += rows.filter(pl.col("dataset") == dataset)["snapshot"].drop_nulls().to_list()
    return max((int(value) for value in found), default=None)


def lake_file_name(source: Path) -> str:
    """A fresh name in the lake for a market's file: ``<its stem>.<8 hex>.parquet``."""
    return f"{source.stem}.{uuid.uuid4().hex[:8]}.parquet"


def _sha256(path: Path) -> str:
    import hashlib

    sha = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            sha.update(block)
    return sha.hexdigest()


def _recorded(catalog: Catalog, dataset: str, revision_id: str) -> bool:
    """Whether *dataset* already records a revision *revision_id*."""
    for table in (REVISIONS, HISTORY_TABLE):
        if (
            catalog.has_table(table)
            and catalog.execute(
                f"SELECT 1 FROM {table} WHERE dataset = ? AND revision_id = ?",
                [dataset, revision_id],
            ).fetchone()
        ):
            return True
    return False


def _file_entry(dataset: str, source: Path, target: Path, home: Path) -> dict[str, object]:
    """What a revision's ``content_digest`` records of one file it placed."""
    return {
        "path": f"{dataset}/{target.relative_to(home).as_posix()}",
        "size_bytes": source.stat().st_size,
        "sha256": _sha256(source),
    }


class Lake:
    """The lake at *root*, holding the datasets *registry* declares.

    *adjustment* is the market's, for reads with ``adjust``; *identity* says
    which security a symbol meant on a day, for reads by security. *sources*
    settles the rows several sources answered, and *scope* leaves out what the
    market's readers do not get by default. Without these two a read returns
    the stored rows as they are.
    """

    def __init__(
        self,
        root: str | Path,
        registry: Registry,
        adjustment: Adjustment | None = None,
        identity: Identity | None = None,
        catalog_options: Mapping[str, Any] | None = None,
        *,
        sources: SourceRules | None = None,
        scope: DefaultScope | None = None,
    ):
        self.root = Path(root).expanduser().resolve()
        self.registry = registry
        #: Passed to every :class:`Catalog` this lake opens (memory, threads, scratch).
        self.catalog_options = dict(catalog_options or {})
        self.adjustment = adjustment
        self.identity = identity
        self.sources = sources
        self.scope = scope
        if identity is not None and registry[identity.dataset].interval is None:
            raise ValueError(f"identity dataset {identity.dataset} declares no interval")
        if not (self.root / CATALOG_FILE).exists():
            raise CatalogError(f"no lake at {self.root}")

    @classmethod
    def init(
        cls,
        root: str | Path,
        registry: Registry,
        adjustment: Adjustment | None = None,
        identity: Identity | None = None,
    ) -> Lake:
        """Make an empty lake at *root*; a lake already there is left as it is."""
        with Catalog(root, create=True) as catalog:
            _prepare_records(catalog)
        return cls(root, registry, adjustment, identity)

    def catalog(self, *, read_only: bool = True) -> Catalog:
        return Catalog(self.root, read_only=read_only, **self.catalog_options)

    def _read_catalog(self):
        # A non-default configuration must keep its own resource settings.
        reader = None if self.catalog_options else _snapshot_reader(self.root)
        return nullcontext(reader) if reader is not None else self.catalog()

    def write(self, run: str | None = None) -> LakeWrite:
        """A write to this lake; use as a context manager. *run* names it in the records."""
        return LakeWrite(self, run)

    def _arbitration(self, dataset: str) -> Arbitration | None:
        return None if self.sources is None else self.sources.arbitration(dataset)

    def _keep(
        self, dataset: str, read: Read, scoped: bool = True
    ) -> Callable[[pl.LazyFrame], pl.LazyFrame] | None:
        """The market's default scope of *dataset*, reading what it needs through *read*."""
        default = self.scope.default(dataset) if scoped and self.scope is not None else None
        return None if default is None else lambda rows: default(rows, read)

    def _reader(self, catalog: Catalog, version: int | None) -> Read:
        """:data:`~equitylake_core.market.Read` at *version*: settled rows, no default scope."""

        def read(name, *, start=None, end=None, symbols=None, missing_ok=False):
            other = self.registry[name]
            chosen = None if symbols is None else pl.col("symbol").is_in(list(symbols))
            try:
                return load(
                    catalog,
                    other,
                    start=start,
                    end=end,
                    snapshot=version,
                    where=chosen,
                    registry=self.registry,
                    arbitration=self._arbitration(name),
                )
            except duckdb.CatalogException as exc:
                # Not created yet, or not at the pinned snapshot.
                if f"Table with name {name} does not exist" not in str(exc):
                    raise
                if missing_ok:
                    return empty(catalog, other)
                raise CatalogError(f"{name} has nothing published") from None

        return read

    def by_security(self, dataset: str) -> bool:
        """Whether *dataset* is read by security: the lake has an identity, the dataset a
        symbol key column and a time column."""
        spec, identity = self.registry[dataset], self.identity
        return (
            identity is not None
            and dataset != identity.dataset
            and identity.symbol in spec.key
            and spec.time is not None
        )

    def load(
        self,
        dataset: str,
        *,
        start: date | str | None = None,
        end: date | str | None = None,
        columns: Sequence[str] | None = None,
        snapshot: int | None = None,
        where=None,
        as_of: date | datetime | str | None = None,
        versions: bool = False,
        adjust: str | None = None,
        strict_adjust: bool = False,
        symbols: Sequence[str] | None = None,
        identify: bool = False,
        on: date | str | None = None,
        sort: bool = True,
        scoped: bool = True,
    ):
        """The rows of *dataset* as a Polars frame: :meth:`scan` collected."""
        return Lake.scan(
            self,
            dataset,
            start=start,
            end=end,
            columns=columns,
            snapshot=snapshot,
            where=where,
            as_of=as_of,
            versions=versions,
            adjust=adjust,
            strict_adjust=strict_adjust,
            symbols=symbols,
            identify=identify,
            on=on,
            sort=sort,
            scoped=scoped,
        ).collect()

    def load_session(
        self, datasets: Iterable[str], *, day: date, snapshot: int
    ) -> dict[str, pl.DataFrame]:
        """Load unsorted, unadjusted daily tables using one pinned reader.

        The reader is local to this call. No lazy frames or cached connections
        escape the snapshot lock. Use the same missing-table rules as scan().
        """
        frames = {}
        with self._read_catalog() as catalog, catalog.pin_snapshot(snapshot) as version:
            for name in datasets:
                spec = self.registry[name]
                try:
                    frames[name] = load(
                        catalog,
                        spec,
                        start=day,
                        end=day,
                        snapshot=version,
                        sort=False,
                        registry=self.registry,
                        arbitration=self._arbitration(name),
                        keep=self._keep(name, self._reader(catalog, version)),
                    )
                except duckdb.CatalogException as exc:
                    if f"Table with name {name} does not exist at version" not in str(exc):
                        raise
                    frames[name] = empty(catalog, spec)
        return frames

    def scan(
        self,
        dataset: str,
        *,
        start: date | str | None = None,
        end: date | str | None = None,
        columns: Sequence[str] | None = None,
        snapshot: int | None = None,
        where=None,
        as_of: date | datetime | str | None = None,
        versions: bool = False,
        adjust: str | None = None,
        strict_adjust: bool = False,
        symbols: Sequence[str] | None = None,
        identify: bool = False,
        on: date | str | None = None,
        sort: bool = True,
        scoped: bool = True,
    ) -> Scan:
        """The rows of *dataset* as a lazy read; see :func:`equitylake_core.read.load`.

        *adjust* (one of :data:`equitylake_core.adjust.MODES`) adds ``adj_*``
        columns for the dataset's ``prices`` and ``adj_is_exact``, from the
        lake's market adjustment and the same snapshot; *strict_adjust* raises
        :class:`~equitylake_core.adjust.AdjustmentMissing` for a bar without a
        factor instead of flagging it.

        *on* keeps the rows of an interval dataset that hold on that day.

        For a dataset read by security (:meth:`by_security`), *identify* adds
        the identity's security column, empty where no interval covers the
        row, as the last column. *symbols* (which implies *identify*) names
        securities, not symbols: a security's rows under every
        symbol it had, none of another security's that used one of them. A
        symbol names the security that held it on *as_of*'s day, or without
        it the one that holds it now or held it last. When such a dataset
        declares no availability, *as_of* only picks the holder.

        *sort* keeps the declared order. ``sort=False`` leaves the scan order,
        which is the fast path for a later aggregation.

        ``scoped=False`` also returns the rows the market's default scope
        leaves out; it changes nothing in a lake without one.
        """
        spec = self.registry[dataset]
        market, time, identity = self.adjustment, spec.time, self.identity
        if adjust is not None:
            if not spec.prices or time is None:
                raise ValueError(f"{dataset} has no adjustable prices")
            if market is None:
                raise ValueError("this lake has no market adjustment")
        by_security = identity is not None and time is not None and self.by_security(dataset)
        if (symbols is not None or identify) and not by_security:
            raise ValueError(f"{dataset} is not read by security")
        resolving = by_security and (identify or symbols is not None)
        if on is not None:
            if spec.interval is None:
                raise ValueError(f"{dataset} declares no interval")
            day = _day(on)
            assert day is not None
            held = spec.interval.covers(day)
            where = held if where is None else held & where
        holder_day = None
        if resolving and as_of is not None:
            if symbols is None and spec.available is None:
                raise ValueError(
                    f"{dataset} declares no availability, so it cannot be read as of a moment"
                )
            moment = as_of_moment(as_of)
            holder_day = (
                moment.astimezone(self.registry.zone).date()
                if isinstance(moment, datetime)
                else moment
            )
            if spec.available is None:
                as_of = None
        if columns is not None:
            allowed = set(spec.columns)
            if resolving and identity is not None:
                allowed.add(identity.security)
            unknown = [column for column in columns if column not in allowed]
            if unknown:
                raise ValueError(f"{dataset} has no column(s) {', '.join(unknown)}")
        whole = adjust is not None or resolving
        if not whole:
            return self._scan_rows(
                spec,
                start=start,
                end=end,
                columns=columns,
                snapshot=snapshot,
                where=where,
                as_of=as_of,
                versions=versions,
                sort=sort,
                scoped=scoped,
            )

        def collect() -> pl.DataFrame:
            with (
                lake_operation(self.root),
                self._read_catalog() as catalog,
                catalog.pin_snapshot(snapshot) as version,
            ):
                read = self._reader(catalog, version)
                spans = intervals = span = None
                held_where = where
                if resolving and identity is not None and time is not None:
                    intervals = read(identity.dataset, missing_ok=True)
                    span = self.registry[identity.dataset].interval
                    assert span is not None
                    if symbols is not None:
                        spans = identity.named(intervals, span, list(symbols), holder_day)
                        named = pl.col(identity.symbol).is_in(
                            spans[identity.symbol].unique().to_list()
                        )
                        held_where = named if held_where is None else named & held_where
                try:
                    frame = load(
                        catalog,
                        spec,
                        start=start,
                        end=end,
                        columns=None,
                        snapshot=version,
                        where=held_where,
                        as_of=as_of,
                        versions=versions,
                        registry=self.registry,
                        sort=sort,
                        arbitration=self._arbitration(dataset),
                        keep=self._keep(dataset, read, scoped),
                    )
                except duckdb.CatalogException as exc:
                    # Created after the pinned snapshot: it had no rows then.
                    if f"Table with name {dataset} does not exist at version" not in str(exc):
                        raise
                    frame = empty(catalog, spec)
                if intervals is not None and span is not None and identity is not None and time:
                    if spans is not None:
                        frame = identity.within(frame, spans, span, time)
                    frame = identity.attach(frame, intervals, span, time)
                if adjust is not None and market is not None and time is not None:
                    frame = adjusting.apply(
                        frame,
                        market,
                        adjust,
                        prices=spec.prices,
                        time=time,
                        start=_day(start),
                        end=_day(end),
                        read=read,
                        strict=strict_adjust,
                    )
                if sort:
                    keys = [column for column in spec.order if column in frame.columns]
                    if keys:
                        frame = frame.sort(keys, maintain_order=True)
            wanted = list(spec.columns) if columns is None else list(columns)
            security = (
                [identity.security]
                if resolving and identity is not None and identity.security not in wanted
                else []
            )
            added = [
                column
                for column in frame.columns
                if column not in spec.columns and column not in wanted and column not in security
            ]
            if columns is None and not resolving:
                return frame
            return frame.select(*wanted, *added, *security)

        return Scan(collect)

    def _scan_rows(
        self,
        spec: DatasetSpec,
        *,
        start,
        end,
        columns,
        snapshot,
        where,
        as_of,
        versions,
        sort,
        scoped,
    ) -> Scan:
        stack = ExitStack()
        try:
            stack.enter_context(lake_operation(self.root))
            # Planning ordinary scans can reuse the outer pin's catalog. Each
            # scan still owns its lock, including scans collected after that pin.
            catalog = stack.enter_context(self._read_catalog())
            version = stack.enter_context(catalog.pin_snapshot(snapshot))
            try:
                frame = read_rows(
                    catalog,
                    spec,
                    start=start,
                    end=end,
                    columns=columns,
                    snapshot=version,
                    where=where,
                    sort=sort,
                    as_of=as_of,
                    versions=versions,
                    registry=self.registry,
                    arbitration=self._arbitration(spec.name),
                    keep=self._keep(spec.name, self._reader(catalog, version), scoped),
                )
            except duckdb.CatalogException as exc:
                if f"Table with name {spec.name} does not exist at version" not in str(exc):
                    raise
                empty_frame = empty(catalog, spec)
                if columns is not None:
                    empty_frame = empty_frame.select(columns)
                frame = empty_frame.lazy()
        except Exception:
            stack.close()
            raise

        def collect() -> pl.DataFrame:
            with pinned_snapshots():
                return frame.collect()

        return Scan(collect, lazy=lambda: frame, close=stack.close)

    def snapshot(self) -> int:
        """The version of the whole lake: the number of its latest snapshot."""
        with self._read_catalog() as catalog:
            return catalog.snapshot()

    def summary(self) -> list[DatasetSummary]:
        """Each declared dataset's size and the span of time it covers."""
        found = []
        with self.catalog() as catalog:
            tables = set(catalog.tables())
            for spec in self.registry:
                stats = catalog.file_stats(spec.name, spec.time) if spec.name in tables else []
                if stats is None:
                    raise CatalogError(f"{spec.name} is not file-complete")
                lows = [item.low for item in stats if item.low is not None]
                highs = [item.high for item in stats if item.high is not None]
                found.append(
                    DatasetSummary(
                        spec.name,
                        sum(item.rows for item in stats),
                        len(stats),
                        min(lows) if lows else None,
                        max(highs) if highs else None,
                        _head(catalog, spec.name),
                    )
                )
        return found

    def revisions(self, dataset: str | None = None) -> list[dict[str, Any]]:
        """The writes that changed *dataset* (every dataset if ``None``), oldest first.

        Each with its ``snapshot`` and the moment it was committed, the
        ``run`` that wrote it, the ``partitions`` it changed, the ``rows`` it
        left there and the rows it ``rejected``, and its ``revision`` number
        and ``revision_id``.
        """
        with self.catalog() as catalog:
            if not catalog.has_table(REVISIONS):
                return []
            lean = "revision_id" not in catalog.column_types(REVISIONS)
            if lean:
                # Not written since the record tables took their present shape.
                sources = [
                    "SELECT dataset, snapshot_id AS snapshot, NULL::VARCHAR AS committed, run, "
                    "to_json(string_split(coalesce(partitions, ''), ','))::VARCHAR AS parts, "
                    "rows, rejected, NULL::BIGINT AS revision, NULL AS revision_id "
                    f"FROM {REVISIONS}"
                ]
            else:
                select = (
                    "SELECT dataset, {snapshot} AS snapshot, committed_at AS committed, "
                    "run_id AS run, changed_partitions AS parts, rows, rejected, revision, "
                    "revision_id FROM {table}"
                )
                sources = [select.format(snapshot="snapshot_id", table=REVISIONS)]
                if catalog.has_table(HISTORY_TABLE):
                    sources.append(
                        select.format(snapshot="snapshot", table=HISTORY_TABLE)
                        + " WHERE revision IS NOT NULL"
                    )
            # A record says when it was committed; its snapshot may have expired
            # since (retention keeps a revision's rows, not its own snapshot).
            # Only a record of the earlier shape takes the time from its snapshot,
            # and one with neither is left out: nothing says when it happened.
            scope = "" if dataset is None else "AND r.dataset = ?"
            cursor = catalog.execute(
                "SELECT * FROM (SELECT r.dataset, r.snapshot, coalesce("
                "TRY_CAST(r.committed AS TIMESTAMPTZ), s.snapshot_time) AT TIME ZONE 'UTC' "
                "AS committed_at, r.run, r.parts, r.rows, r.rejected, r.revision, r.revision_id "
                f"FROM ({' UNION ALL BY NAME '.join(sources)}) r "
                "LEFT JOIN ducklake_snapshots('lake') s ON s.snapshot_id = r.snapshot) r "
                f"WHERE r.committed_at IS NOT NULL {scope} ORDER BY r.snapshot, r.dataset",
                [dataset] if dataset is not None else None,
            )
            names = [column[0] for column in cursor.description]
            found = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        for row in found:
            row["committed_at"] = row["committed_at"].replace(tzinfo=timezone.utc)
            parts = json.loads(row.pop("parts") or "[]")
            # Recorded as ``<dataset>/<label>`` (the dataset alone when it has
            # none); rows written before that hold the bare label.
            prefix = f"{row['dataset']}/"
            labels = ("" if part == row["dataset"] else part.removeprefix(prefix) for part in parts)
            row["partitions"] = tuple(label for label in labels if label)
        return found


class LakeWrite:
    """Rows on their way into a lake; nothing is visible to readers before :meth:`commit`."""

    def __init__(self, lake: Lake, run: str | None = None):
        self.lake = lake
        self.run = run or f"run-{datetime.now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        with ExitStack() as resources:
            resources.enter_context(lake_operation(lake.root))
            self._resources = resources.pop_all()
        self._catalog: Catalog | None = None
        self._pending: dict[str, _Pending] = {}
        self._empty: list[tuple[str, str, str, str]] = []
        self._retired: list[str] = []
        self._rebuilt: list[str] = []
        self._types: dict[str, dict[str, str]] = {}
        self._swaps: dict[str, _MarketSwap] = {}
        self._expected: dict[str, str | None] = {}  # or _CONFLICTING
        self._checks: list[tuple[str, Callable[[Catalog], str | None]]] = []
        self._on_commit: list[Callable[[Write], None]] = []
        # Rows a repair took out, kept until the commit that publishes the replacement.
        self._removed: dict[str, Path] = {}
        self._notes: dict[str, dict[str, object]] = {}
        self._committed = False
        # Files a rehearsal placed in this lake's data folder for a copy of its catalog.
        self._rehearsed: list[Path] = []
        self._staging = (
            lake.root / STAGING_DIR / f"{_UNSAFE.sub('_', self.run)}.{uuid.uuid4().hex[:8]}"
        )

    @property
    def catalog(self) -> Catalog:
        """Read-only catalog for staging ``put``/``replace`` writes, opened on first use."""
        if self._catalog is None:
            self._catalog = self._resources.enter_context(self.lake.catalog())
        return self._catalog

    def __enter__(self) -> LakeWrite:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if not self._committed:
            for path in self._removed.values():
                path.unlink(missing_ok=True)
            self._removed.clear()
        self._drop_rehearsed()
        shutil.rmtree(self._staging, ignore_errors=True)
        self._resources.close()

    def _drop_rehearsed(self) -> None:
        for path in self._rehearsed:
            path.unlink(missing_ok=True)
        self._rehearsed.clear()

    # -- what the write rests on, and what it must pass --------------------------

    def expect(self, dataset: str, revision_id: str | None) -> None:
        """Refuse the commit unless *dataset* is still at *revision_id* (an input it read).

        Two different expectations of one dataset cannot both hold: the commit is refused.
        """
        if dataset in self._expected and self._expected[dataset] != revision_id:
            revision_id = _CONFLICTING
        self._expected[dataset] = revision_id

    def check(self, name: str, check: Callable[[Catalog], str | None]) -> None:
        """Run *check* on the written rows before they commit; a refusal commits nothing."""
        self._checks.append((name, check))

    def on_commit(self, record: Callable[[Write], None]) -> None:
        """Let *record* add records of its own to the write, in its transaction."""
        self._on_commit.append(record)

    # -- partitions the market wrote ----------------------------------------------

    def swap_partitions(
        self,
        dataset: str,
        partitions: Sequence[PartitionFiles],
        *,
        base: str | None,
        files_root: Path,
        partition_column: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        identity: Mapping[str, Any] | None = None,
        unpartition: bool = False,
        name: Callable[[Path], str] | None = None,
        schema_version: int | None = None,
        contract_fingerprint: str | None = None,
        rows_unchanged: bool = False,
    ) -> None:
        """Replace *partitions* of *dataset* with data files the market wrote itself.

        For a market that merges rows by its own rules and lays out each
        partition's files (instead of handing frames to :meth:`put`). *base* is
        the revision the dataset was at when the market read it: the commit is
        refused if another write moved it. A file's rows must all fall inside
        its partition's ``where``. *files_root* is the folder the market wrote
        the files under; the revision's content digest names each file by its
        path there. *partition_column* is the column whose value names a
        partition (keys cannot then span partitions when it is a key column).
        *metadata* is recorded with the revision; *identity* republishes a
        revision another lake made, under its number and id. *unpartition*
        first takes the table out of the catalog's own partitioning (files it
        laid out itself are being replaced). *name* gives a file's name in the
        lake (default: :func:`lake_file_name`, never one the lake already has).
        *schema_version* and *contract_fingerprint* record the shape the rows
        were written with, when it is not the spec's (a revision restored from
        elsewhere). *rows_unchanged* declares that the new files hold exactly
        the rows of the files they replace, only laid out differently (small
        files merged): the commit is refused unless the two sets of files give
        the same row digest, and the revision records no changed partition.
        """
        spec = self.lake.registry[dataset]
        schema_version = spec.schema_version if schema_version is None else schema_version
        if isinstance(schema_version, bool) or schema_version < 1:
            raise ValueError("schema_version must be a positive integer")
        if contract_fingerprint is None:
            contract_fingerprint = spec.contract_fingerprint
        if not contract_fingerprint:
            raise ValueError("contract_fingerprint must not be empty")
        if dataset in self._pending:
            raise ValueError(f"{dataset}: one write either takes rows or swaps partitions")
        self._swaps[dataset] = _MarketSwap(
            tuple(partitions),
            base,
            Path(files_root),
            partition_column,
            dict(metadata or {}),
            identity,
            unpartition,
            name or lake_file_name,
            int(schema_version),
            contract_fingerprint,
            rows_unchanged,
        )

    # -- taking rows -------------------------------------------------------------

    def put(self, dataset: str, frame) -> int:
        """Add *frame*'s rows to *dataset*; a row whose key is stored replaces the stored row.

        Returns the rows accepted. *frame* is a Polars frame or an Arrow table.
        """
        return self._take(dataset, frame, replace=False)

    def replace(self, dataset: str, frame) -> int:
        """Make *frame*'s rows all of *dataset*: stored rows it does not hold are removed."""
        return self._take(dataset, frame, replace=True)

    def keep_removed(self, dataset: str, before, after) -> tuple[Path | None, int]:
        """Keep the rows of *before* that *after* drops or changes, for this write's revision.

        The archive is written now and named in the revision metadata. A write
        that does not commit takes the archive with it.
        """
        previous = self._removed.pop(dataset, None)
        if previous is not None:
            previous.unlink(missing_ok=True)
        path, rows = repairs.keep_removed(self.lake.root, dataset, self.run, before, after)
        self._notes.pop(dataset, None)
        if path is None:
            return None, 0
        self._removed[dataset] = path
        self._notes[dataset] = {
            "removed_rows": rows,
            "removed_rows_archive": path.relative_to(self.lake.root).as_posix(),
        }
        return path, rows

    def empty(self, dataset: str, cells: Iterable[str | tuple[str, str] | Cell]) -> None:
        """Record that *cells* of *dataset* were asked for and there was nothing to store.

        A cell is a period label, or a period and an entity. For a dataset
        covered by write, any one period says the refresh found nothing new.
        """
        self._answer(dataset, cells, "empty")

    def partial(self, dataset: str, cells: Iterable[str | tuple[str, str] | Cell]) -> None:
        """Record that *cells* were answered only in part: they stay owed though they hold rows."""
        self._answer(dataset, cells, "partial")

    def complete(self, dataset: str, cells: Iterable[str | tuple[str, str] | Cell]) -> None:
        """Record that *cells* were answered whole, settling an earlier :meth:`partial`."""
        self._answer(dataset, cells, "complete")

    def retire(self, dataset: str) -> None:
        """Remove *dataset*, which the market no longer declares, from the lake in this commit.

        Earlier snapshots still hold its rows until retention removes them.
        """
        if dataset in self.lake.registry:
            raise ValueError(f"{dataset} is declared: only a dataset the market dropped is retired")
        if not _NAME.match(dataset):
            raise ValueError(f"{dataset!r} is not a dataset name")
        self._retired.append(dataset)

    def rebuild(self, dataset: str) -> None:
        """Make *dataset*'s table again from its spec in this commit, from the rows it replaces.

        For a spec that dropped or retyped a column, which a write cannot
        change in place. The commit must replace the dataset's rows. Earlier
        snapshots still hold the old table until retention removes it.
        """
        self.lake.registry[dataset]  # an unknown dataset is a programming error
        self._rebuilt.append(dataset)

    def _answer(self, dataset: str, cells, outcome: str) -> None:
        self.lake.registry[dataset]  # an unknown dataset is a programming error
        self._empty.extend(
            (dataset, period, entity, outcome) for period, entity in cell_keys(dataset, cells)
        )

    def _spec_types(self, spec: DatasetSpec) -> dict[str, str]:
        if spec.name not in self._types:
            self._types[spec.name] = {
                name: self.catalog.canonical_type(kind) for name, kind in spec.columns.items()
            }
        return self._types[spec.name]

    def _take(self, dataset: str, frame, *, replace: bool) -> int:
        if dataset in self._swaps:
            raise ValueError(f"{dataset}: one write either takes rows or swaps partitions")
        spec = self.lake.registry[dataset]
        arrow = frame.to_arrow() if hasattr(frame, "to_arrow") else frame
        present = set(arrow.column_names)
        unknown = sorted(present - set(spec.columns))
        if unknown:
            raise ValueError(f"{dataset}: the frame has undeclared column(s) {', '.join(unknown)}")
        missing = [column for column in spec.key if column not in present]
        if missing:
            raise ValueError(f"{dataset}: the frame lacks key column(s) {', '.join(missing)}")
        con, q = self.catalog.con, quote_identifier
        pending = self._pending.get(dataset)
        if pending is None or replace:
            pending = _Pending(f'temp.main."_el_pending_{dataset}"', replace)
            first = True
        else:
            first = False
        # A row taken with ``fetchone`` leaves its result open, and the connection
        # refuses to register or unregister anything until that result is dropped.
        con.abort()
        con.register("_el_incoming", arrow)
        try:
            self._conform(spec, present)
            columns = ", ".join(q(column) for column in spec.columns)
            con.execute(
                'CREATE OR REPLACE TEMP TABLE temp.main."_el_good" AS '
                f'SELECT DISTINCT {columns} FROM temp.main."_el_conformed" WHERE _reason IS NULL'
            )
            keys = ", ".join(q(column) for column in spec.key)
            same_key = " AND ".join(f"g.{q(column)} = d.{q(column)}" for column in spec.key)
            con.execute(
                'CREATE OR REPLACE TEMP TABLE temp.main."_el_dups" AS '
                f'SELECT {keys} FROM temp.main."_el_good" GROUP BY {keys} HAVING count(*) > 1'
            )
            self._note_rejects(spec, pending, same_key)
            con.execute(
                f'DELETE FROM temp.main."_el_good" g USING temp.main."_el_dups" d WHERE {same_key}'
            )
            accepted = con.execute('SELECT count(*) FROM temp.main."_el_good"').fetchone()[0]
            if first:
                con.execute(
                    f'CREATE OR REPLACE TEMP TABLE {pending.table} AS SELECT * FROM temp.main."_el_good"'
                )
            else:
                con.execute(
                    f'DELETE FROM {pending.table} g USING temp.main."_el_good" d WHERE {same_key}'
                )
                con.execute(f'INSERT INTO {pending.table} SELECT * FROM temp.main."_el_good"')
        finally:
            con.abort()
            con.unregister("_el_incoming")
            for name in ("_el_conformed", "_el_good", "_el_dups"):
                con.execute(f'DROP TABLE IF EXISTS temp.main."{name}"')
        self._pending[dataset] = pending
        return int(accepted)

    def _conform(self, spec: DatasetSpec, present: set[str]) -> None:
        """Cast the incoming rows to the declared types and give each refused row its reason."""
        q = quote_identifier
        types = self._spec_types(spec)
        casts, bad = [], []
        for name, kind in spec.columns.items():
            if name in present:
                cast = f"TRY_CAST({q(name)} AS {kind})"
                casts.append(f"{cast} AS {q(name)}")
                refused = f"{cast} IS NULL"
                if types[name] in _INTEGERS:
                    # A cast to an integer rounds: 1.5 would be stored as 2.
                    refused += f" OR {cast}::DOUBLE <> TRY_CAST({q(name)} AS DOUBLE)"
                bad.append(
                    f"WHEN {q(name)} IS NOT NULL AND ({refused}) "
                    f"THEN {quote_literal('bad_type:' + name)}"
                )
            else:
                casts.append(f"CAST(NULL AS {kind}) AS {q(name)}")
        reasons = ["WHEN _bad IS NOT NULL THEN _bad"]
        reasons.append(
            "WHEN " + " OR ".join(f"{q(column)} IS NULL" for column in spec.required_key) + " "
            "THEN 'missing_key'"
        )
        for name in spec.columns:
            if types[name] in _FLOATS:
                reasons.append(
                    f"WHEN isnan({q(name)}) OR isinf({q(name)}) "
                    f"THEN {quote_literal('not_finite:' + name)}"
                )
        for rule in spec.rules:
            reasons.append(f"WHEN ({rule.ok}) IS FALSE THEN {quote_literal('rule:' + rule.name)}")
        self.catalog.con.execute(
            'CREATE OR REPLACE TEMP TABLE temp.main."_el_conformed" AS '
            f"SELECT * EXCLUDE (_bad), CASE {' '.join(reasons)} END AS _reason FROM ("
            f"SELECT {', '.join(casts)}, CASE {' '.join(bad)} END AS _bad FROM _el_incoming)"
        )

    def _note_rejects(self, spec: DatasetSpec, pending: _Pending, same_key: str) -> None:
        con = self.catalog.con
        columns = ", ".join(quote_identifier(column) for column in spec.columns)
        found = con.execute(
            'SELECT _reason, count(*) FROM temp.main."_el_conformed" '
            "WHERE _reason IS NOT NULL GROUP BY 1 ORDER BY 1"
        ).fetchall()
        sources = {
            reason: f'SELECT {columns} FROM temp.main."_el_conformed" WHERE _reason = '
            f"{quote_literal(reason)}"
            for reason, _ in found
        }
        counts = dict(found)
        duplicated = con.execute(
            'SELECT count(*) FROM temp.main."_el_good" g '
            f'WHERE EXISTS (SELECT 1 FROM temp.main."_el_dups" d WHERE {same_key})'
        ).fetchone()[0]
        if duplicated:
            counts["duplicate_key"] = duplicated
            sources["duplicate_key"] = (
                f'SELECT {columns} FROM temp.main."_el_good" g '
                f'WHERE EXISTS (SELECT 1 FROM temp.main."_el_dups" d WHERE {same_key})'
            )
        for reason, rows in counts.items():
            entry = pending.rejects.setdefault(reason, [0, []])
            entry[0] += int(rows)
            room = _SAMPLE_ROWS - len(entry[1])
            if room > 0:
                entry[1].extend(
                    row[0]
                    for row in con.execute(
                        f"SELECT to_json(r)::VARCHAR FROM ({sources[reason]} LIMIT {room}) r"
                    ).fetchall()
                )

    # -- committing --------------------------------------------------------------

    def _existing(self, spec: DatasetSpec) -> dict[str, list[str]]:
        """The dataset's data files by partition label, read off their directories."""
        if not self.catalog.has_table(spec.name):
            return {}
        paths = self.catalog.data_files(spec.name)
        if paths is None:
            raise CatalogError(f"{spec.name} is not file-complete; it cannot be written by files")
        home = self.catalog.table_dir(spec.name)
        found: dict[str, list[str]] = {}
        for path in paths:
            parent = Path(path).parent
            label = "" if parent == home else parent.name
            laid_out = parent == home or parent.parent == home
            if spec.partition == "none":
                laid_out = laid_out and label == ""
            else:
                laid_out = laid_out and spec.period(label) is not None
            if not laid_out:
                raise CatalogError(
                    f"{spec.name}: {path} is not laid out as a partition file of the dataset"
                )
            found.setdefault(label, []).append(path)
        return found

    def _stored(self, spec: DatasetSpec, files: Sequence[str]) -> str:
        """SQL: the rows of *files* with the declared columns and types."""
        q = quote_identifier
        listed = ", ".join(quote_literal(path) for path in files)
        scan = f"read_parquet([{listed}], union_by_name => true, hive_partitioning => false)"
        present = {
            row[0] for row in self.catalog.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
        }
        select = ", ".join(
            f"CAST({q(name) if name in present else 'NULL'} AS {kind}) AS {q(name)}"
            for name, kind in spec.columns.items()
        )
        return f"(SELECT {select} FROM {scan})"

    def _stage(self, spec: DatasetSpec, pending: _Pending) -> list[_Change]:
        """Write the new file of every partition the pending rows change."""
        con, q = self.catalog.con, quote_identifier
        existing = {} if spec.name in self._rebuilt else self._existing(spec)
        columns = ", ".join(q(column) for column in spec.columns)
        labels = {
            row[0]
            for row in con.execute(
                f"SELECT DISTINCT {spec.label_sql()} FROM {pending.table}"
            ).fetchall()
        }
        if pending.replace:
            labels |= set(existing)
        same_key = " AND ".join(
            f"s.{q(column)} = i.{q(column)}"
            if column in spec.required_key
            else f"s.{q(column)} IS NOT DISTINCT FROM i.{q(column)}"
            for column in spec.key
        )
        order = ", ".join(q(column) for column in spec.sort)
        changes = []
        for label in sorted(labels):
            old = existing.get(label, [])
            incoming = (
                f"(SELECT {columns} FROM {pending.table} "
                f"WHERE {spec.label_sql()} = {quote_literal(label)})"
            )
            merged = incoming
            if old:
                stored = self._stored(spec, old)
                adds = con.execute(
                    f"SELECT 1 FROM (SELECT * FROM {incoming} EXCEPT SELECT * FROM {stored}) LIMIT 1"
                ).fetchone()
                drops = (
                    pending.replace
                    and con.execute(
                        f"SELECT 1 FROM (SELECT * FROM {stored} EXCEPT SELECT * FROM {incoming}) LIMIT 1"
                    ).fetchone()
                )
                if not adds and not drops:
                    continue
                if not pending.replace:
                    merged = (
                        f"(SELECT * FROM {stored} s WHERE NOT EXISTS "
                        f"(SELECT 1 FROM {incoming} i WHERE {same_key}) "
                        f"UNION ALL SELECT * FROM {incoming})"
                    )
            rows = con.execute(f"SELECT count(*) FROM {merged}").fetchone()[0]
            add: tuple[Path, ...] = ()
            if rows:
                target = self._staging / spec.name / (label or "_") / "part.parquet"
                target.parent.mkdir(parents=True, exist_ok=True)
                con.execute(
                    f"COPY (SELECT * FROM {merged} ORDER BY {order}) TO "
                    f"{quote_literal(target.as_posix())} (FORMAT parquet, COMPRESSION zstd)"
                )
                add = (target,)
            elif not old:
                continue
            changes.append(_Change(label, add, tuple(old)))
        return changes

    def _check_columns(self, catalog: Catalog, spec: DatasetSpec) -> None:
        """Refuse a spec whose type for a stored column is not the stored one.

        A column the spec gained is added by the write; a changed type needs
        the stored rows rewritten, which is a migration, not a write.
        """
        if not catalog.has_table(spec.name):
            return
        have = catalog.column_types(spec.name)
        for name, kind in self._spec_types(spec).items():
            if name in have and have[name] != kind:
                raise WriteRejected(
                    f"{spec.name}: column {name} is {have[name]} in the lake and {kind} in the spec"
                )

    @staticmethod
    def _key_check(spec: DatasetSpec):
        keys = ", ".join(quote_identifier(column) for column in spec.key)

        def check(catalog: Catalog) -> str | None:
            repeated = catalog.execute(
                f"SELECT count(*) FROM (SELECT {keys} FROM {quote_identifier(spec.name)} "
                f"GROUP BY {keys} HAVING count(*) > 1)"
            ).fetchone()[0]
            return (
                f"{repeated} key(s) would be stored in more than one partition"
                if repeated
                else None
            )

        return check

    @staticmethod
    def _interval_check(spec: DatasetSpec):
        span = spec.interval
        assert span is not None

        def check(catalog: Catalog) -> str | None:
            pairs = span.overlaps(catalog, spec.name)
            over = ", ".join(span.over)
            return f"{pairs} pair(s) of rows with one {over} would overlap" if pairs else None

        return check

    def commit(self, *, message: str | None = None, into: Lake | None = None) -> Commit | None:
        """Publish everything taken so far as one snapshot; ``None`` if it changes nothing.

        *into* rehearses the write instead: it commits into that lake (a copy
        of this one, borrowing its data files) and this lake is left as it is.
        Expected inputs are checked against the copy.
        """
        if into is not None and self._pending:
            raise ValueError("only swapped partitions can be rehearsed")
        registry = self.lake.registry
        try:
            bases: dict[str, int | None] = {}
            plans: dict[str, list[_Change]] = {}
            if self._pending:
                catalog = self.catalog
                with lake_read(self.lake.root):
                    bases = {dataset: _head(catalog, dataset) for dataset in self._pending}
                    plans = {
                        dataset: changes
                        for dataset, pending in self._pending.items()
                        if (changes := self._stage(registry[dataset], pending))
                    }
            rejected = {
                dataset: {reason: entry[0] for reason, entry in pending.rejects.items()}
                for dataset, pending in self._pending.items()
                if pending.rejects
            }
            retired = (
                [name for name in dict.fromkeys(self._retired) if self.catalog.has_table(name)]
                if self._retired
                else []
            )
            for dataset in dict.fromkeys(self._rebuilt):
                pending = self._pending.get(dataset)
                if pending is None or not pending.replace:
                    raise ValueError(f"{dataset}: a rebuild must replace the dataset's rows")
                if dataset not in plans:
                    plans[dataset] = []
            swaps = {name: found for name, found in self._swaps.items() if found.partitions}
            if not plans and not rejected and not self._empty and not retired and not swaps:
                return None
            rows: dict[str, int] = {}
            revisions: dict[str, dict[str, Any]] = {}
            target = into or self.lake
            with target.catalog(read_only=False) as catalog:
                _prepare_records(catalog)
                prepared = self._prepare_swaps(catalog, swaps)
                self._drop_rehearsed()
                with Write(catalog) as write:
                    for dataset, (found, receipt) in prepared.items():
                        self._swap(
                            write, catalog, registry[dataset], found, receipt, rows, revisions
                        )
                    for dataset in plans:
                        if _head(catalog, dataset) != bases[dataset]:
                            raise WriteRejected(
                                f"{dataset} was published to by another writer; run this write again"
                            )
                    for dataset in plans:
                        if dataset not in self._rebuilt:
                            self._check_columns(catalog, registry[dataset])
                    for dataset in [*retired, *dict.fromkeys(self._rebuilt)]:
                        write.drop(dataset)
                    for dataset, changes in plans.items():
                        spec = registry[dataset]
                        write.create(dataset, spec.columns)
                        add = []
                        written = []
                        home = catalog.table_dir(dataset)
                        for change in changes:
                            for source in change.add:
                                target = (
                                    home / change.label if change.label else home
                                ) / f"part.{uuid.uuid4().hex[:8]}.parquet"
                                written.append(_file_entry(dataset, source, target, home))
                                write.place(source, target)
                                add.append(target)
                        remove = [path for change in changes for path in change.remove]
                        write.swap(dataset, add=add, remove=remove)
                        if spec.key_spans_partitions:
                            write.check(f"{dataset} key", self._key_check(spec))
                        if spec.interval is not None and spec.interval.over:
                            write.check(f"{dataset} intervals", self._interval_check(spec))
                        write.record(
                            REVISIONS,
                            self._revision(
                                spec, changes, add, written, rejected.get(dataset, {}), rows
                            ),
                        )
                    for dataset, reasons in rejected.items():
                        for reason, count in reasons.items():
                            samples = self._pending[dataset].rejects[reason][1]
                            write.record(
                                REJECTS,
                                {
                                    "dataset": dataset,
                                    "run": self.run,
                                    "reason": reason,
                                    "rows": count,
                                    "sample": "[" + ", ".join(samples) + "]",
                                },
                            )
                    moment = datetime.now(timezone.utc)
                    for dataset, period, entity, outcome in dict.fromkeys(self._empty):
                        write.record(
                            ATTEMPTS,
                            {
                                "dataset": dataset,
                                "period": period,
                                "entity": entity,
                                "run": self.run,
                                "asked_at": moment,
                                "outcome": outcome,
                            },
                        )
                    files_of = {
                        dataset: [path for change in changes for path in change.add]
                        for dataset, changes in plans.items()
                    }
                    files_of.update(
                        {
                            dataset: [path for part in found.partitions for path in part.add]
                            for dataset, found in swaps.items()
                        }
                    )
                    arrivals.attach(
                        write, self.run, arrivals.published_days(registry, files_of), moment
                    )
                    for name, check in self._checks:
                        write.check(name, check)
                    for record in self._on_commit:
                        record(write)
                    result = write.commit(message=message or self.run)
                if into is not None and catalog.borrows_data:
                    # Placed in this lake's data folder for a copy of its catalog:
                    # they belong to no snapshot here, and go before the next commit.
                    self._rehearsed.extend(write.placed)
        finally:
            for pending in self._pending.values():
                self.catalog.con.execute(f"DROP TABLE IF EXISTS {pending.table}")
            self._pending.clear()
            self._empty.clear()
            self._retired.clear()
            self._rebuilt.clear()
            self._swaps.clear()
            self._expected.clear()
            self._checks.clear()
            self._on_commit.clear()
            shutil.rmtree(self._staging, ignore_errors=True)
        self._committed = True
        return Commit(
            result.snapshot,
            rows,
            {
                **{
                    dataset: tuple(change.label for change in changes)
                    for dataset, changes in plans.items()
                },
                **{
                    dataset: tuple(part.label for part in found.partitions)
                    for dataset, found in swaps.items()
                },
            },
            rejected,
            revisions,
        )

    # -- committing partitions the market wrote ---------------------------------

    def _prepare_swaps(
        self, catalog: Catalog, swaps: dict[str, _MarketSwap]
    ) -> dict[str, tuple[_MarketSwap, dict[str, Any]]]:
        """Check what the swaps rest on, and number their revisions; under the lake lock."""
        current = current_revision_ids(catalog)
        for dataset, found in swaps.items():
            if current.get(dataset) != found.base:
                raise InputChanged(dataset, "checkout")
        for dataset, revision_id in self._expected.items():
            if current.get(dataset) != revision_id:
                raise InputChanged(dataset)
        prepared = {}
        for dataset, found in swaps.items():
            schema_version, fingerprint = found.schema_version, found.contract_fingerprint
            files = [
                {
                    "path": f"{dataset}/{source.relative_to(found.files_root).as_posix()}",
                    "size_bytes": source.stat().st_size,
                    "sha256": _sha256(source),
                }
                for part in found.partitions
                for source in part.add
            ]
            newest = next_revision(catalog, dataset) - 1
            receipt: dict[str, Any] = {
                "revision": newest + 1,
                "revision_id": uuid.uuid4().hex,
                "committed_at": datetime.now(timezone.utc).isoformat(),
                "run_id": self.run,
                "schema_version": schema_version,
                "contract_fingerprint": fingerprint,
                "content_digest": content_digest(dataset, schema_version, fingerprint, files),
                "files": files,
            }
            if found.identity is not None:
                revision = int(found.identity["revision"])
                revision_id = str(found.identity["revision_id"])
                if (
                    revision < 0
                    or (newest and revision <= newest)
                    or _recorded(catalog, dataset, revision_id)
                ):
                    raise WriteRejected(
                        f"{dataset}: revision {revision} is not newer than this lake's {newest}"
                    )
                receipt.update(revision=revision, revision_id=revision_id)
                for field_name in ("committed_at", "run_id", "content_digest"):
                    if found.identity.get(field_name):
                        receipt[field_name] = str(found.identity[field_name])
            removed = changed_partitions(
                dataset, [part.label for part in found.partitions if not part.add and not part.keep]
            )
            metadata = {**found.metadata, "base_revision_id": current.get(dataset)}
            if removed:
                metadata["removed_partitions"] = removed
            metadata.update(self._notes.get(dataset, {}))
            receipt["metadata"] = metadata
            prepared[dataset] = (found, receipt)
        return prepared

    def _swap(
        self,
        write: Write,
        catalog: Catalog,
        spec: DatasetSpec,
        found: _MarketSwap,
        receipt: dict[str, Any],
        rows: dict[str, int],
        revisions: dict[str, dict[str, Any]],
    ) -> None:
        """Place the market's files in *catalog*'s lake and record the revision they make."""
        dataset = spec.name
        link = self.lake.root / DATA_LINK
        ours = (
            Path(link.read_text(encoding="utf-8").strip())
            if link.is_file()
            else self.lake.root / DATA_DIR
        )
        theirs = catalog.data_root
        if found.unpartition and catalog.has_table(dataset):
            # Registered files are refused by a table the catalog partitions itself.
            catalog.unpartition(dataset)
        # Each file column is registered with the table's type where the table
        # has the column, else the declared one, and must have exactly that type:
        # readers take one type per column. A file that differs is written again.
        types = {name: catalog.canonical_type(kind) for name, kind in spec.columns.items()}
        if catalog.has_table(dataset):
            types.update(catalog.column_types(dataset))

        def fits(source: Path) -> bool:
            kinds = catalog.file_types([source])
            return all(kind == types[name] for name, kind in kinds.items() if name in types)

        add: list[Path] = []
        remove: list[str] = []
        holding: list[str] = []
        for part in found.partitions:
            if part.where and part.add:
                listed = ", ".join(quote_literal(path.as_posix()) for path in part.add)
                counted = catalog.execute(
                    f"SELECT count(*) FROM read_parquet([{listed}], union_by_name => true, "
                    f"hive_partitioning => false) WHERE ({part.where}) IS NOT TRUE"
                ).fetchone()
                outside = int(counted[0]) if counted else 0
                if outside:
                    raise WriteRejected(
                        f"{dataset}: {outside} row(s) written to {part.label} do not belong to it"
                    )
            home = catalog.table_dir(dataset)
            directory = home / part.folder if part.folder else home
            for source in part.add:
                target = directory / found.name(source)
                write.place(
                    source, target, conform_to=None if fits(source) else dataset, types=types
                )
                add.append(target)
                holding.append(target.as_posix())
            # A copy of the lake's catalog reads the same files at the same place.
            remove.extend(
                (theirs / Path(path).relative_to(ours)).as_posix() for path in part.remove
            )
            holding.extend((theirs / Path(path).relative_to(ours)).as_posix() for path in part.keep)
        moved = files_digest(catalog, dataset, remove) if found.rows_unchanged else None
        write.swap(dataset, add=add, remove=remove, columns=spec.columns)
        where = " OR ".join(f"({part.where})" for part in found.partitions if part.where)
        column = found.partition_column
        placed_digest: list[Any] = [None]

        def sync(catalog: Catalog) -> str | None:
            # Which revision the table now holds, and whether its keys are unique.
            if moved is not None:
                placed = files_digest(catalog, dataset, add)
                placed_digest[0] = placed
                if placed.digest != moved.digest:
                    return (
                        f"{dataset}: the merged files hold {placed.rows} row(s) "
                        f"({placed.digest}), not the {moved.rows} they replace ({moved.digest})"
                    )
                # The same rows: whether their keys are unique has not changed.
                set_current(catalog, dataset, receipt["revision_id"], keys_unique(catalog, dataset))
                return None
            if not spec.unique:
                unique = False
            elif keys_unique(catalog, dataset) and (
                not where or _date_key_column(catalog, spec, column)
            ):
                # Other partitions cannot hold these keys: check the changed ones only.
                unique = not _files_have_duplicate_keys(catalog, spec, holding)
            else:
                unique = _table_keys_unique(catalog, spec, column)
            set_current(catalog, dataset, receipt["revision_id"], unique)
            return None

        write.check(f"{dataset} sync state", sync)

        def row(catalog: Catalog) -> dict[str, object]:
            if found.rows_unchanged and placed_digest[0] is not None and len(holding) == len(add):
                digest = placed_digest[0]
            else:
                digest = files_digest(catalog, dataset, holding)
            rows[dataset] = digest.rows
            recorded = {
                "dataset": dataset,
                "revision_id": receipt["revision_id"],
                "revision": receipt["revision"],
                "run_id": receipt["run_id"],
                "committed_at": receipt["committed_at"],
                "schema_version": receipt["schema_version"],
                "contract_fingerprint": receipt["contract_fingerprint"],
                "content_digest": receipt["content_digest"],
                "changed_partitions": json.dumps(
                    []
                    if found.rows_unchanged
                    else changed_partitions(dataset, [part.label for part in found.partitions])
                ),
                "metadata": json.dumps(receipt["metadata"], sort_keys=True, default=str),
                # Set by the sync check earlier in the same transaction.
                "unique_keys": bool(keys_unique(catalog, dataset)),
                "rows": digest.rows,
                "rows_digest": digest.digest,
                "digest_algorithm": digest.algorithm,
                "digest_where": where,
            }
            revisions[dataset] = {**recorded, "files": receipt["files"]}
            return recorded

        write.record(REVISIONS, row)

    def _revision(
        self,
        spec: DatasetSpec,
        changes: list[_Change],
        files: list[Path],
        written: list[dict[str, object]],
        rejected: dict[str, int],
        rows: dict[str, int],
    ):
        """The ``_revisions`` row of this write for *spec*, built inside the transaction."""
        dataset = spec.name
        labels = [change.label for change in changes]
        where = " OR ".join(
            f"({spec.label_sql()} = {quote_literal(label)})" for label in labels if label
        )
        removed = changed_partitions(dataset, [c.label for c in changes if not c.add])

        def row(catalog: Catalog) -> dict[str, object]:
            digest = files_digest(catalog, dataset, files)
            rows[dataset] = digest.rows
            base = current_revision_ids(catalog).get(dataset)
            revision_id = uuid.uuid4().hex
            # A write merges by key and refuses a frame with two rows for one,
            # so the table holds one row per key.
            set_current(catalog, dataset, revision_id, True)
            fingerprint = spec.contract_fingerprint
            metadata: dict[str, object] = {"base_revision_id": base}
            if removed:
                metadata["removed_partitions"] = removed
            metadata.update(self._notes.get(dataset, {}))
            return {
                "dataset": dataset,
                "revision_id": revision_id,
                "unique_keys": True,
                "revision": next_revision(catalog, dataset),
                "run_id": self.run,
                "committed_at": datetime.now(timezone.utc).isoformat(),
                "schema_version": spec.schema_version,
                "contract_fingerprint": fingerprint,
                "content_digest": content_digest(
                    dataset, spec.schema_version, fingerprint, written
                ),
                "changed_partitions": json.dumps(changed_partitions(dataset, labels)),
                "metadata": json.dumps(metadata, sort_keys=True),
                "rows": digest.rows,
                "rows_digest": digest.digest,
                "digest_algorithm": digest.algorithm,
                "digest_where": where,
                "rejected": sum(rejected.values()),
            }

        return row
