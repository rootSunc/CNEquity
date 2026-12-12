"""Interval tables: rows that hold from one day to another, and identity read through them.

A dataset declares an :class:`Interval` when each row is true over a span of
days: ``start`` and ``end`` are DATE columns, both days included. An empty
``start`` means the row held since before anything says, an empty ``end``
that it still holds. Rows that share the ``over`` columns never overlap: the
write that would make them overlap is refused.

An :class:`Identity` names the interval dataset that says which security a
market's symbol meant on each day. With it the core reads by security: facts
stored under the symbol of their day are found through every symbol a
security had, and each row is told whose it is.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

import polars as pl

from equitylake_core.catalog import Catalog, quote_identifier

__all__ = [
    "Identity",
    "Interval",
]

_NEVER = date(9999, 12, 31)


@dataclass(frozen=True)
class Interval:
    """The span of days a row holds: ``start`` to ``end``, both included, both may be empty."""

    start: str = "start_date"
    end: str = "end_date"
    #: Rows equal on these columns may not overlap; none: any rows may.
    over: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "over", tuple(self.over))

    def covers(self, day: date) -> pl.Expr:
        """Whether a row holds on *day*."""
        start, end = pl.col(self.start), pl.col(self.end)
        return (start.is_null() | (start <= day)) & (end.is_null() | (end >= day))

    def covers_column(self, time: str) -> pl.Expr:
        """Whether a row holds on the day in column *time* of the same frame."""
        start, end, at = pl.col(self.start), pl.col(self.end), pl.col(time)
        return (start.is_null() | (at >= start)) & (end.is_null() | (at <= end))

    def overlaps(self, catalog: Catalog, table: str) -> int:
        """How many pairs of rows of *table* share ``over`` and overlap."""
        if not self.over:
            return 0
        q = quote_identifier
        start, end = q(self.start), q(self.end)
        same = " AND ".join(
            f"a.{q(column)} IS NOT DISTINCT FROM b.{q(column)}" for column in self.over
        )
        rows = f"(SELECT *, row_number() OVER () AS _el_row FROM {q(table)})"
        found = catalog.execute(
            f"SELECT count(*) FROM {rows} a JOIN {rows} b ON {same} AND a._el_row < b._el_row "
            f"AND coalesce(a.{start}, DATE '0001-01-01') <= coalesce(b.{end}, DATE '9999-12-31') "
            f"AND coalesce(b.{start}, DATE '0001-01-01') <= coalesce(a.{end}, DATE '9999-12-31')"
        ).fetchone()
        return int(found[0]) if found else 0


@dataclass(frozen=True)
class Identity:
    """Where a market says which security a symbol meant on a day.

    ``dataset`` is an interval dataset with a ``symbol`` and a ``security``
    column. A dataset is read by security when its key holds ``symbol`` and it
    has a time column.
    """

    dataset: str
    symbol: str = "symbol"
    security: str = "security_id"
    #: (column, value): intervals whose column holds the value belong to their security
    #: but do not identify rows, e.g. a line that trades beside the security's own.
    skip: tuple[str, str] | None = None

    def counting(self, intervals: pl.DataFrame) -> pl.DataFrame:
        """The intervals that identify rows (all but the ``skip`` ones)."""
        if self.skip is None or self.skip[0] not in intervals.columns:
            return intervals
        column, value = self.skip
        return intervals.filter(pl.col(column).is_null() | (pl.col(column) != value))

    def named(
        self, intervals: pl.DataFrame, span: Interval, symbols: Sequence[str], day: date | None
    ) -> pl.DataFrame:
        """``symbol``, ``start``, ``end`` of every interval of the securities *symbols* name.

        A symbol names the security that held it on *day*; without a day, the
        one that holds it now or held it last. A symbol no interval knows
        names itself, for all time.
        """
        symbol, security = self.symbol, self.security
        intervals = self.counting(intervals)
        end = pl.col(span.end).fill_null(_NEVER)
        held = intervals.filter(pl.col(symbol).is_in(list(dict.fromkeys(symbols))))
        if day is not None:
            chosen = held.filter(span.covers(day))
        else:
            chosen = (
                held.sort(end, pl.col(span.start), nulls_last=False)
                .group_by(symbol, maintain_order=True)
                .last()
            )
        unknown = [s for s in dict.fromkeys(symbols) if s not in set(held[symbol].to_list())]
        spans = intervals.filter(pl.col(security).is_in(chosen[security].to_list())).select(
            symbol, span.start, span.end
        )
        if unknown:
            spans = pl.concat(
                [
                    spans,
                    pl.DataFrame(
                        {symbol: unknown, span.start: None, span.end: None}, schema=spans.schema
                    ),
                ]
            )
        return spans

    def within(
        self, frame: pl.DataFrame, spans: pl.DataFrame, span: Interval, time: str
    ) -> pl.DataFrame:
        """The rows of *frame* whose symbol and day fall in one of *spans*."""
        kept = frame.join(spans.unique(), on=self.symbol, how="inner").filter(
            span.covers_column(time)
        )
        return kept.select(frame.columns).unique(maintain_order=True)

    def attach(
        self, frame: pl.DataFrame, intervals: pl.DataFrame, span: Interval, time: str
    ) -> pl.DataFrame:
        """*frame* with the ``security`` column: empty where no interval covers the row."""
        symbol, security = self.symbol, self.security
        intervals = self.counting(intervals)
        indexed = frame.drop(security, strict=False).with_row_index("_el_row")
        matched = (
            indexed.select("_el_row", symbol, time)
            .join(intervals.select(symbol, span.start, span.end, security), on=symbol)
            .filter(span.covers_column(time))
            .unique("_el_row", keep="first", maintain_order=True)
            .select("_el_row", security)
        )
        return indexed.join(matched, on="_el_row", how="left").drop("_el_row")
