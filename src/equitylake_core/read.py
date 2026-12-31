"""Reading a dataset: the catalog names the files, Polars scans them.

A read never goes through the catalog for data. The catalog says which files
make up the table at a snapshot; the directory a file sits in says which
partition it is, so a date range drops whole files before any is opened; the
rest is a Parquet scan with the filter pushed down. The result comes back in
the dataset's declared order, which is total, so two reads of one snapshot
return the same rows in the same positions.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from pathlib import Path

import polars as pl

from equitylake_core.catalog import Catalog, pinned_snapshots, quote_identifier
from equitylake_core.market import Arbitration
from equitylake_core.spec import DatasetSpec, Lookup, Registry

__all__ = [
    "as_of_moment",
    "empty",
    "known_by",
    "latest",
    "load",
    "rows",
    "scan",
]

#: The column a read adds while it needs a looked-up availability.
_AVAILABLE = "__available"


def _day(value: date | str | None) -> date | None:
    if value is None or (isinstance(value, date) and not isinstance(value, datetime)):
        return value
    if isinstance(value, datetime):
        return value.date()
    return date.fromisoformat(value)


def empty(catalog: Catalog, spec: DatasetSpec) -> pl.DataFrame:
    """A frame with the dataset's columns and no rows."""
    select = ", ".join(
        f"CAST(NULL AS {kind}) AS {quote_identifier(name)}" for name, kind in spec.columns.items()
    )
    return catalog.relation(f"SELECT {select} WHERE false").pl()


def _in_range(spec: DatasetSpec, path: str, home: Path, start: date | None, end: date | None):
    """Whether the partition file *path* can hold a row dated within the range."""
    parent = Path(path).parent
    period = None if parent == home else spec.period(parent.name)
    if period is None:
        return True  # not a partition directory: only its rows can say
    first, last = period
    return (start is None or last >= start) and (end is None or first <= end)


def _stat_date(value: str | None) -> date | None:
    if not value or len(value) < 10:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def _prune_by_stats(
    catalog: Catalog,
    table: str,
    files: list[str],
    column: str,
    *,
    first: date | None = None,
    last: date | None = None,
    snapshot: int | None = None,
) -> list[str]:
    """Drop files whose catalog min/max statistics on *column* lie outside [first, last]."""
    if not files or (first is None and last is None):
        return files
    stats = catalog.file_stats(table, column, snapshot)
    if not stats:
        return files
    bounds = {item.path: (_stat_date(item.low), _stat_date(item.high)) for item in stats}
    kept = []
    for path in files:
        found = bounds.get(path)
        if found is None:
            kept.append(path)
            continue
        low, high = found
        if first is not None and high is not None and high < first:
            continue
        if last is not None and low is not None and low > last:
            continue
        kept.append(path)
    return kept


def load(
    catalog: Catalog,
    spec: DatasetSpec,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
    columns: Sequence[str] | None = None,
    snapshot: int | None = None,
    where: pl.Expr | None = None,
    sort: bool = True,
    as_of: date | datetime | str | None = None,
    versions: bool = False,
    registry: Registry | None = None,
    arbitration: Arbitration | None = None,
    keep: Callable[[pl.LazyFrame], pl.LazyFrame] | None = None,
) -> pl.DataFrame:
    """The rows of *spec*'s dataset, in its declared order.

    *start* and *end* bound the time column, both inclusive, as dates.
    *where* keeps the rows a Polars expression over the dataset's columns
    is true for; it is pushed into the scan, so a filter on the leading
    sort column skips most of each file.
    *columns* picks and orders the columns returned. *snapshot* reads the
    lake as it was at that version; it stays readable until its files are
    cleaned up.

    *as_of* keeps the rows known by then (see :func:`known_by`): a day, or a
    timestamp with a time zone offset. A dataset that declares its ``fact``
    returns one row per fact, its latest version, unless *versions* asks
    for all of them. Both need the market's *registry*: it gives the time zone a day is
    in and the datasets a :class:`~equitylake_core.spec.Lookup` reads.

    *arbitration* is the market's rule for rows several sources answered
    (:class:`~equitylake_core.market.Arbitration`), and *keep* its default
    scope. Without them the stored rows are read as they are.
    """
    with pinned_snapshots():
        return rows(
            catalog,
            spec,
            start=start,
            end=end,
            columns=columns,
            snapshot=snapshot,
            where=where,
            sort=sort,
            as_of=as_of,
            versions=versions,
            registry=registry,
            arbitration=arbitration,
            keep=keep,
        ).collect()


def rows(
    catalog: Catalog,
    spec: DatasetSpec,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
    columns: Sequence[str] | None = None,
    snapshot: int | None = None,
    where: pl.Expr | None = None,
    sort: bool = True,
    as_of: date | datetime | str | None = None,
    versions: bool = False,
    registry: Registry | None = None,
    arbitration: Arbitration | None = None,
    keep: Callable[[pl.LazyFrame], pl.LazyFrame] | None = None,
) -> pl.LazyFrame:
    """The lazy form of :func:`load`: the same rows, collected by the caller.

    The catalog names the files while this runs. The caller keeps them in
    place until the frame is collected.
    """
    moment = None if as_of is None else as_of_moment(as_of)
    if moment is not None and spec.available is None:
        raise ValueError(
            f"{spec.name} declares no availability, so it cannot be read as of a moment"
        )
    collapse = bool(spec.fact) and not versions
    available_last: date | None = None
    if moment is not None and isinstance(spec.available, str) and registry is not None:
        available_last = (
            moment.astimezone(registry.zone).date() if isinstance(moment, datetime) else moment
        )
    stored, after_end, after_where = spec, None, None
    if arbitration is not None:
        # The rule must see whole groups: what would cut into one waits for its answer.
        if where is not None and not _reads_only(where, arbitration.group):
            where, after_where = None, where
        if end is not None and spec.time not in arbitration.group:
            end, after_end = None, end
        present = catalog.column_types(spec.name, snapshot) if catalog.has_table(spec.name) else {}
        extra = {k: v for k, v in arbitration.columns.items() if k in present}
        if extra:
            stored = replace(spec, columns={**spec.columns, **extra})
    frame = _scan_table(
        catalog,
        stored,
        start=start,
        end=end,
        snapshot=snapshot,
        where=where,
        available_last=available_last,
    )
    if keep is not None:
        frame = keep(frame)
    if arbitration is not None and moment is None:
        frame = arbitration.settle(frame, None, versions)
    if moment is not None or collapse:
        if registry is None:
            raise ValueError(f"{spec.name}: a read as of a moment needs the market's registry")
        frame, available, kind = _with_available(catalog, registry, spec, frame, snapshot)
        if moment is not None:
            frame = frame.filter(known_by(pl.col(available), kind, moment, registry.zone))
            if arbitration is not None:
                frame = arbitration.settle(frame, moment, versions)
        if collapse:
            if spec.version:  # equal availability: the greatest version wins
                frame = frame.sort(list(spec.version), maintain_order=True)
            frame = latest(frame, spec, available)
    if after_end is not None:
        frame = _within(frame, spec, None, _day(after_end))
    if after_where is not None:
        frame = frame.filter(after_where)
    if sort:
        frame = frame.sort(list(spec.order), maintain_order=True)
    wanted = list(columns) if columns is not None else list(spec.columns)
    unknown = [column for column in wanted if column not in spec.columns]
    if unknown:
        raise ValueError(f"{spec.name} has no column(s) {', '.join(unknown)}")
    return frame.select(wanted)


def as_of_moment(value: date | datetime | str) -> date | datetime:
    """*value* as a day or an aware timestamp; a timestamp without an offset is refused."""
    if isinstance(value, str):
        try:
            value = date.fromisoformat(value)
        except ValueError:
            value = datetime.fromisoformat(value)
    if isinstance(value, datetime) and value.utcoffset() is None:
        raise ValueError("an as-of timestamp needs a time zone offset")
    return value


def known_by(
    available: pl.Expr,
    kind: pl.DataType | type[pl.DataType],
    as_of: date | datetime,
    zone: tzinfo,
) -> pl.Expr:
    """Whether a row whose availability is *available* (of type *kind*) is known by *as_of*.

    A day means the end of that day in the market's *zone*. A row available
    on a day (a date, not a moment) is known by a timestamp only once that
    day has ended: when in the day it came out is not stored. A row with no
    availability is never known. A timestamp column without a zone is UTC.
    """
    if not isinstance(as_of, datetime):
        if kind == pl.Date:
            return available <= pl.lit(as_of)
        ends = datetime.combine(as_of + timedelta(days=1), time.min, zone)
        return available < _instant(ends, kind)
    if kind == pl.Date:
        return available < pl.lit(as_of.astimezone(zone).date())
    return available <= _instant(as_of, kind)


def _instant(moment: datetime, kind: pl.DataType | type[pl.DataType]) -> pl.Expr:
    """*moment* as a literal comparable with a column of type *kind*."""
    utc = moment.astimezone(timezone.utc).replace(tzinfo=None)
    unit = getattr(kind, "time_unit", None) or "us"
    zone = getattr(kind, "time_zone", None)
    literal = pl.lit(utc, dtype=pl.Datetime(unit))
    if zone is None:
        return literal
    return literal.dt.replace_time_zone("UTC").dt.convert_time_zone(zone)


def latest(frame: pl.LazyFrame, spec: DatasetSpec, available: str) -> pl.LazyFrame:
    """Per ``spec.fact``, the version with the greatest *available* (a missing one is least).

    Versions known at the same moment keep the last of them in *frame*'s
    order, so a caller that orders its frame first decides a tie.
    """
    return frame.sort(available, nulls_last=False, maintain_order=True).unique(
        subset=list(spec.fact), keep="last", maintain_order=True
    )


def _with_available(
    catalog: Catalog,
    registry: Registry,
    spec: DatasetSpec,
    frame: pl.LazyFrame,
    snapshot: int | None,
) -> tuple[pl.LazyFrame, str, pl.DataType]:
    """*frame* with a column saying when each row became known, its name and its type."""
    available = spec.available
    if isinstance(available, str):
        return frame, available, frame.collect_schema()[available]
    assert isinstance(available, Lookup)
    rows = frame.collect()
    # Read only the other dataset's rows these can match: a filter on its
    # leading match column skips most of its files' row groups.
    first = available.on[0]
    other = (
        scan(catalog, registry[available.dataset], snapshot=snapshot)
        .filter(pl.col(first).is_in(rows.get_column(first).unique().implode()))
        .select(*available.on, pl.col(available.column).alias(_AVAILABLE))
    )
    kind = other.collect_schema()[_AVAILABLE]
    joined = rows.lazy().join(other, on=list(available.on), how="left", maintain_order="left")
    return joined, _AVAILABLE, kind


def scan(
    catalog: Catalog,
    spec: DatasetSpec,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
    snapshot: int | None = None,
    where: pl.Expr | None = None,
    table: str | None = None,
) -> pl.LazyFrame:
    """A lazy scan of the rows :func:`load` returns, unsorted, with every declared column.

    The catalog is asked only while this runs: the frame reads the files it
    named, so the caller keeps them in place (``lake_read``) until it collects.
    *table* reads another table holding this dataset's rows (a kept copy of
    an old version, say) instead of the one named after it.
    """
    return _scan_table(
        catalog,
        spec,
        start=start,
        end=end,
        snapshot=snapshot,
        where=where,
        table=table,
    )


def _scan_table(
    catalog: Catalog,
    spec: DatasetSpec,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
    snapshot: int | None = None,
    where: pl.Expr | None = None,
    table: str | None = None,
    available_last: date | None = None,
) -> pl.LazyFrame:
    first, last = _day(start), _day(end)
    if (first is not None or last is not None) and spec.time is None:
        raise ValueError(f"{spec.name} has no time column to take a date range on")
    if last == date.max:
        last = None  # the end of the calendar bounds nothing
    name = table or spec.name
    schema = empty(catalog, spec)
    if not catalog.has_table(name):
        return schema.lazy()
    if snapshot is not None:
        # A file's columns are read by name: a key column the table did not
        # have then (renamed since, say) would read as all NULL.
        stored = catalog.column_types(name, snapshot)
        lacking = [column for column in spec.key if column not in stored]
        if lacking:
            raise ValueError(
                f"{name} at snapshot {snapshot} has no {', '.join(lacking)}: "
                "it predates the dataset's current columns"
            )
    files = catalog.data_files(name, snapshot)
    if files is None:
        frame = _through_catalog(catalog, spec, name, snapshot)
    else:
        home = catalog.table_dir(name)
        files = [path for path in files if _in_range(spec, path, home, first, last)]
        if spec.time is not None and (first is not None or last is not None):
            # Prune non-partitioned or compacted (e.g. merged/) files via catalog column stats.
            needs_stats = any(
                Path(path).parent == home or spec.period(Path(path).parent.name) is None
                for path in files
            )
            if needs_stats:
                files = _prune_by_stats(
                    catalog, name, files, spec.time, first=first, last=last, snapshot=snapshot
                )
        if available_last is not None and isinstance(spec.available, str):
            # Files whose minimum availability is strictly after the as_of date
            # cannot contain any row known by that moment.
            files = _prune_by_stats(
                catalog, name, files, spec.available, last=available_last, snapshot=snapshot
            )
        if not files:
            return schema.lazy()
        frame = pl.scan_parquet(
            files,
            schema=schema.schema,
            hive_partitioning=False,
            missing_columns="insert",
            extra_columns="ignore",
            # A file written before its column was widened to the declared
            # type (UInt32 counts, now BIGINT) reads widened; the catalog's
            # ALTER changes no file, and widening loses nothing.
            cast_options=pl.ScanCastOptions(integer_cast="upcast", float_cast="upcast"),
        )
    frame = _within(frame, spec, first, last, schema.schema)
    if where is not None:
        frame = frame.filter(where)
    return frame


def _within(
    frame: pl.LazyFrame,
    spec: DatasetSpec,
    first: date | None,
    last: date | None,
    schema: Mapping[str, pl.DataType] | None = None,
) -> pl.LazyFrame:
    """The rows of *frame* dated *first* to *last*, both included."""
    if last == date.max:
        last = None
    if spec.time is None or (first is None and last is None):
        return frame
    kind = (frame.collect_schema() if schema is None else schema)[spec.time]
    moment = pl.col(spec.time)
    if kind == pl.Date:
        low, high = first, None if last is None else last + timedelta(days=1)
    else:
        tzinfo = timezone.utc if getattr(kind, "time_zone", None) else None
        low = None if first is None else datetime.combine(first, time.min, tzinfo)
        high = (
            None if last is None else datetime.combine(last + timedelta(days=1), time.min, tzinfo)
        )
    if low is not None:
        frame = frame.filter(moment >= low)
    if high is not None:
        frame = frame.filter(moment < high)
    return frame


def _reads_only(where: pl.Expr, columns: Sequence[str]) -> bool:
    """Whether *where* names its columns, and only some of *columns*."""
    names = where.meta.root_names()
    return bool(names) and not where.meta.has_multiple_outputs() and set(names) <= set(columns)


def _through_catalog(
    catalog: Catalog, spec: DatasetSpec, table: str, snapshot: int | None
) -> pl.LazyFrame:
    """The table as the catalog serves it, for one whose files alone do not hold its rows."""
    at = "" if snapshot is None else f" AT (VERSION => {int(snapshot)})"
    select = ", ".join(quote_identifier(column) for column in spec.columns)
    return catalog.relation(f"SELECT {select} FROM {quote_identifier(table)}{at}").pl().lazy()
