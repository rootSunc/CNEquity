"""What a market declares about a dataset: the one seam the core reads a market through.

A :class:`DatasetSpec` says what a table holds and how it is kept: its
columns and their SQL types, the key that makes a row unique, the column that
places a row in time, how finely the table is split into partition files, and
the rules a row must meet to be stored at all. The core never names a dataset
or a vendor; it works on whatever the :class:`Registry` it is handed declares.
"""

from __future__ import annotations

import re
from calendar import monthrange
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, time, timezone, tzinfo
from types import MappingProxyType
from typing import Literal

import polars as pl

from equitylake_core.coverage import Coverage
from equitylake_core.intervals import Interval

__all__ = [
    "CarriedEvidence",
    "DatasetSpec",
    "EvidenceRule",
    "ExtraView",
    "Lookup",
    "Partition",
    "ReadAlso",
    "Registry",
    "Rule",
    "SpecError",
]

Partition = Literal["none", "year", "quarter", "month", "day"]

PARTITIONS: tuple[Partition, ...] = ("none", "year", "quarter", "month", "day")

_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
#: ``strftime`` format of a partition's label, by granularity.
_LABEL_FORMAT = {"year": "%Y", "month": "%Y-%m", "day": "%Y-%m-%d"}


class SpecError(ValueError):
    """A dataset declaration contradicts itself."""


@dataclass(frozen=True)
class Rule:
    """A hard error: a row for which *ok* is false is refused, the rest of its batch is kept.

    *ok* is a SQL boolean expression over the row's columns. A row it cannot
    decide (a NULL operand) passes: a missing value is not an error.
    """

    name: str
    ok: str


@dataclass(frozen=True)
class Lookup:
    """A column of another dataset, found by equal values of ``on``.

    Declares a row's availability when it is stored once, with the row it is
    about, rather than on every row that depends on it: a fact reported in a
    filing became known when the filing did.
    """

    dataset: str
    on: tuple[str, ...]
    column: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "on", tuple(self.on))
        if not self.on:
            raise SpecError(f"a lookup into {self.dataset} needs columns to match on")


#: The rule every interval dataset gets: a row ends on or after the day it starts.
INTERVAL_ORDER = "interval_ends_after_it_starts"

_MOMENT_TYPES = ("DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")


@dataclass(frozen=True)
class DatasetSpec:
    """One dataset of a market.

    ``columns``
        Column name to SQL type, in the table's column order.
    ``key``
        The columns that identify a row. Writing a row whose key is already
        stored replaces the stored row.
    ``time``
        The date or timestamp column that places a row in time: partitions and
        date-range reads go by it. A timestamp's date is its UTC date.
    ``partition``
        How much time one partition file covers. ``none`` keeps the table in
        one file; pick the coarsest period that keeps a daily write small.
    ``sort``
        Row order inside a partition file (default: ``key``). Lead with the
        column most reads filter on, so a scan can skip row groups.
    ``order``
        Row order of a read (default: ``time`` first, then the rest of
        ``key``), so appending a later period never moves an earlier row.
    ``rules``
        Hard errors, checked on write.
    ``coverage``
        How the dataset's time is cut into cells that are owed; without it
        the planner leaves the dataset alone.
    ``available``
        When a row could first be known: a date or timestamp column of this
        dataset, or a :class:`Lookup` into another. A read *as of* a moment
        keeps only the rows known by then. Without it the dataset makes no
        point-in-time claim and a read as of a moment is refused.
    ``fact``
        For a dataset that keeps several versions of one fact (a figure as
        first reported and as restated), the key columns that name the fact
        whatever its version. A read keeps one row per fact: the version
        known latest by its moment. Needs ``available``.
    ``prices``
        The per-share price columns an adjusted read restates (see
        :mod:`equitylake_core.adjust`); without them the dataset is not
        adjustable.
    ``interval``
        For a dataset whose rows hold over a span of days (see
        :mod:`equitylake_core.intervals`): a row that ends before it starts is
        refused, and so is a write that makes two rows equal on its ``over``
        columns overlap. A read can keep the rows that hold on one day. The
        start may be empty even when it is a key column.
    ``ready_at``
        The earliest clock time, in the market's zone, at which the lake
        should ask for a day's data. ``None`` means the planner does not
        wait on the clock. Not part of the contract fingerprint: changing
        it does not change the rows' shape or meaning.
    """

    name: str
    columns: Mapping[str, str]
    key: tuple[str, ...]
    time: str | None = None
    partition: Partition = "none"
    sort: tuple[str, ...] = ()
    order: tuple[str, ...] = ()
    rules: tuple[Rule, ...] = ()
    description: str = ""
    coverage: Coverage | None = None
    available: str | Lookup | None = None
    fact: tuple[str, ...] = ()
    prices: tuple[str, ...] = ()
    interval: Interval | None = None
    #: The key names one row. False for a dataset that keeps a row per fetch
    #: of the same fact (its revisions then never claim unique keys, and no
    #: write scans for duplicates).
    unique: bool = True
    #: Raised by the market when the stored rows change shape or meaning.
    schema_version: int = 1
    #: The market's fingerprint of the rows' shape and meaning; empty for
    #: :attr:`contract_fingerprint` to take the core's, of what the spec says.
    fingerprint: str = ""
    #: Earliest clock time in the market's zone to ask for a day's data.
    ready_at: time | None = None

    @property
    def contract_fingerprint(self) -> str:
        """What each revision records as the shape its rows have."""
        if self.fingerprint:
            return self.fingerprint
        import hashlib
        import json

        shape = {
            "name": self.name,
            "columns": dict(self.columns),
            "key": list(self.key),
            "time": self.time,
            "partition": self.partition,
            "schema_version": self.schema_version,
        }
        encoded = json.dumps(shape, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    def __post_init__(self) -> None:
        if not _NAME.match(self.name):
            raise SpecError(
                f"{self.name!r}: a dataset name is lower-case letters, digits and "
                "underscores, starting with a letter"
            )
        columns = MappingProxyType({name: kind.strip() for name, kind in self.columns.items()})
        if not columns:
            raise SpecError(f"{self.name}: no columns")
        object.__setattr__(self, "columns", columns)
        key = tuple(self.key)
        if not key:
            raise SpecError(f"{self.name}: no key")
        object.__setattr__(self, "key", key)
        if isinstance(self.schema_version, bool) or int(self.schema_version) < 1:
            raise SpecError(f"{self.name}: schema_version must be a positive integer")
        if self.partition not in PARTITIONS:
            raise SpecError(f"{self.name}: unknown partition {self.partition!r}")
        if self.partition != "none" and self.time is None:
            raise SpecError(f"{self.name}: a partitioned dataset needs a time column")
        sort = tuple(self.sort) or key
        order = tuple(self.order) or (
            (self.time, *(column for column in key if column != self.time)) if self.time else key
        )
        object.__setattr__(self, "sort", sort)
        object.__setattr__(self, "order", order)
        object.__setattr__(self, "rules", tuple(self.rules))
        object.__setattr__(self, "prices", tuple(self.prices))
        span = self.interval
        if span is not None:
            for column in (span.start, span.end):
                kind = columns.get(column)
                if kind is None:
                    raise SpecError(f"{self.name}: interval column {column!r} is not a column")
                if kind.upper() != "DATE":
                    raise SpecError(f"{self.name}: interval column {column!r} is {kind}, not DATE")
            if not any(rule.name == INTERVAL_ORDER for rule in self.rules):
                order_rule = Rule(INTERVAL_ORDER, f'"{span.end}" >= "{span.start}"')
                object.__setattr__(self, "rules", (*self.rules, order_rule))
        used = {
            "key": key,
            "time": (self.time,) if self.time else (),
            "sort": sort,
            "order": order,
            "price": self.prices,
            "interval": span.over if span is not None else (),
        }
        for role, names in used.items():
            for column in names:
                if column not in columns:
                    raise SpecError(f"{self.name}: {role} column {column!r} is not a column")
        if len(set(key)) != len(key):
            raise SpecError(f"{self.name}: a key column is named twice")
        names = [rule.name for rule in self.rules]
        if len(set(names)) != len(names):
            raise SpecError(f"{self.name}: two rules share a name")
        if self.coverage is not None:
            self._check_coverage(self.coverage)
        self._check_ready_at()
        self._check_availability()

    def _check_ready_at(self) -> None:
        ready = self.ready_at
        if ready is None:
            return
        if not isinstance(ready, time) or ready.tzinfo is not None:
            raise SpecError(f"{self.name}: ready_at must be a clock time without a time zone")

    def _check_availability(self) -> None:
        fact = tuple(self.fact)
        object.__setattr__(self, "fact", fact)
        available = self.available
        if isinstance(available, str):
            kind = self.columns.get(available)
            if kind is None:
                raise SpecError(f"{self.name}: available column {available!r} is not a column")
            if kind.upper() not in _MOMENT_TYPES:
                raise SpecError(
                    f"{self.name}: available column {available!r} is {kind}, not a date or timestamp"
                )
        elif isinstance(available, Lookup):
            for column in available.on:
                if column not in self.columns:
                    raise SpecError(f"{self.name}: lookup column {column!r} is not a column")
        elif available is not None:
            raise SpecError(f"{self.name}: available is a column name or a Lookup")
        if not fact:
            return
        if available is None:
            raise SpecError(f"{self.name}: versions of a fact need an available declaration")
        for column in fact:
            if column not in self.key:
                raise SpecError(f"{self.name}: fact column {column!r} is not a key column")
        if len(set(fact)) != len(fact):
            raise SpecError(f"{self.name}: a fact column is named twice")

    @property
    def required_key(self) -> tuple[str, ...]:
        """The key columns a row must fill: all of them but an interval's start, which may be
        empty (held since before anything says)."""
        start = self.interval.start if self.interval is not None else None
        return tuple(column for column in self.key if column != start)

    @property
    def version(self) -> tuple[str, ...]:
        """The key columns that tell versions of one fact apart (none when the key is the fact)."""
        return tuple(column for column in self.key if column not in self.fact)

    def _check_coverage(self, coverage: Coverage) -> None:
        if coverage.by == "write":
            return
        placed_by = coverage.column or self.time
        if placed_by is None:
            raise SpecError(f"{self.name}: coverage needs a column that places a row in a cell")
        for role, column in (("coverage", placed_by), ("coverage entity", coverage.entity)):
            if column is not None and column not in self.columns:
                raise SpecError(f"{self.name}: {role} column {column!r} is not a column")

    @property
    def key_spans_partitions(self) -> bool:
        """Whether one key could be stored in two partitions (the key does not fix the time)."""
        return self.partition != "none" and self.time not in self.key

    def label(self, day: date) -> str:
        """The partition a row dated *day* belongs to; ``""`` for an unpartitioned dataset."""
        if self.partition == "none":
            return ""
        if self.partition == "quarter":
            return f"{day.year}Q{(day.month - 1) // 3 + 1}"
        return day.strftime(_LABEL_FORMAT[self.partition])

    def label_sql(self) -> str:
        """SQL: the partition label of a row, from its time column."""
        if self.partition == "none":
            return "''"
        if self.partition == "quarter":
            return f'concat(year("{self.time}"), \'Q\', quarter("{self.time}"))'
        return f"strftime(\"{self.time}\", '{_LABEL_FORMAT[self.partition]}')"

    def period(self, label: str) -> tuple[date, date] | None:
        """The first and last day partition *label* covers, or ``None`` if it is not a label."""
        if self.partition == "none":
            return None
        value = label.rsplit("=", 1)[-1] if "=" in label else label
        try:
            if self.partition == "quarter" and "Q" in value:
                year_str, q_str = value.split("Q", 1)
                year, quarter = int(year_str), int(q_str)
                if 1 <= quarter <= 4:
                    first_month = (quarter - 1) * 3 + 1
                    last_month = first_month + 2
                    return (
                        date(year, first_month, 1),
                        date(year, last_month, monthrange(year, last_month)[1]),
                    )
                return None
            parts = [int(part) for part in value.split("-")]
            if self.partition == "year" and len(parts) == 1:
                return date(parts[0], 1, 1), date(parts[0], 12, 31)
            if self.partition == "month" and len(parts) == 2:
                year, month = parts
                return date(year, month, 1), date(year, month, monthrange(year, month)[1])
            if self.partition == "day" and len(parts) == 3:
                day = date(*parts)
                return day, day
        except ValueError:
            return None
        return None


class Registry:
    """The datasets of one market, by name.

    *zone* is where the market trades: a date it is asked about (a read as of
    a day, say) ends at that zone's midnight.
    """

    def __init__(self, specs: Iterable[DatasetSpec], *, zone: tzinfo = timezone.utc):
        self.zone = zone
        self._specs: dict[str, DatasetSpec] = {}
        for spec in specs:
            if spec.name in self._specs:
                raise SpecError(f"dataset {spec.name} is declared twice")
            self._specs[spec.name] = spec
        for spec in self._specs.values():
            if isinstance(spec.available, Lookup):
                self._check_lookup(spec, spec.available)

    def _check_lookup(self, spec: DatasetSpec, lookup: Lookup) -> None:
        other = self._specs.get(lookup.dataset)
        if other is None:
            raise SpecError(f"{spec.name}: available looks into {lookup.dataset}, not declared")
        if other.available is not None and not isinstance(other.available, str):
            raise SpecError(f"{spec.name}: {lookup.dataset}'s availability is itself a lookup")
        missing = [c for c in (*lookup.on, lookup.column) if c not in other.columns]
        if missing:
            raise SpecError(f"{spec.name}: {lookup.dataset} has no column(s) {', '.join(missing)}")
        if other.columns[lookup.column].upper() not in _MOMENT_TYPES:
            raise SpecError(
                f"{spec.name}: {lookup.dataset}.{lookup.column} is not a date or timestamp"
            )
        if set(other.key) - set(lookup.on):
            raise SpecError(
                f"{spec.name}: {lookup.on} is not {lookup.dataset}'s key, so one row could "
                "find several moments"
            )

    def __getitem__(self, name: str) -> DatasetSpec:
        try:
            return self._specs[name]
        except KeyError:
            raise KeyError(f"no dataset named {name!r}") from None

    def __contains__(self, name: object) -> bool:
        return name in self._specs

    def __iter__(self) -> Iterator[DatasetSpec]:
        return iter(self._specs.values())

    def __len__(self) -> int:
        return len(self._specs)

    def names(self) -> list[str]:
        return list(self._specs)


# --- rules a dataset declares beyond its columns ------------------------------------
#
# The instances are the market's and hang on its own dataset declarations; the
# merge, the reader and the SQL views apply them without naming a dataset.


@dataclass(frozen=True)
class EvidenceRule:
    """One dataset's authority ordering, written once for both read paths.

    ``polars`` receives the frame schema and ``sql`` the column names (or the
    DuckDB ``DESCRIBE`` mapping); each returns ``None`` when the columns it
    needs are absent, and the caller then falls back to recency. A higher
    value wins in both forms. Keeping the pair side by side lets one set of
    fixtures hold them to the same answer: the frame read and the SQL views
    must never pick different rows.
    """

    polars: Callable[[pl.Schema], pl.Expr | None]
    sql: Callable[[Iterable[str] | Mapping[str, str]], str | None]


@dataclass(frozen=True)
class CarriedEvidence:
    """Evidence a later observation of the same terms must not erase.

    Within one primary key and identical ``terms``, the nearest earlier row
    whose evidence is valid lends ``columns`` to a row whose first column is
    empty. A row's own value is never rewritten.
    """

    #: The evidence columns, carried together; the first one says whether a
    #: row has its own.
    columns: tuple[str, ...]
    #: Columns beside the key that must be equal for evidence to carry.
    terms: tuple[str, ...]
    #: Which rows' evidence counts, as a Polars expression and as SQL.
    valid: Callable[[], pl.Expr]
    valid_sql: str


@dataclass(frozen=True)
class ReadAlso:
    """Another dataset whose rows a read of this one includes.

    ``load`` reads both over the same window, reshapes the other's rows with
    ``rows`` and keeps one row per primary key. The DuckDB view does the same
    with ``view_sql``, a full ``SELECT`` over the two views; this dataset's own
    rows are then under ``<name>_legacy``.
    """

    dataset: str
    rows: Callable[[pl.DataFrame], pl.DataFrame]
    view_sql: str


@dataclass(frozen=True)
class ExtraView:
    """A DuckDB view that is not one dataset's: a join or a selection of several.

    ``sql`` receives a function giving a defined view's column names (an older
    lake may lack a later column) and returns the view's ``SELECT``.
    """

    name: str
    inputs: tuple[str, ...]
    sql: Callable[[Callable[[str], set[str]]], str]
