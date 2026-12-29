"""Read complete per-symbol point-in-time histories in bounded batches."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timezone
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import duckdb
import polars as pl

from cnequity.domain.pit import normalize_pit_storage_columns, retain_pit_vintages
from cnequity.domain.schemas import PRIMARY_KEYS, validate_dataframe
from cnequity.query.catalog_read import files_sql, published_table
from cnequity.query.reader import (
    _apply_pit_filters,
    _requested_symbols,
    load,
    read_scope,
    resolve_config,
)
from cnequity.storage.read_context import ReadContext
from cnequity.storage.research_inputs import validate_research_policies
from equitylake_core.catalog import pinned_snapshots

_PIT_DATES = (
    "announce_date",
    "available_at",
    "source_published_at",
    "observed_at",
    "fetched_at",
)


@lru_cache(maxsize=32)
def _last_event(files: tuple[str, ...], columns: tuple[tuple[str, str], ...]) -> date | None:
    """Upper bound on every change to PIT visibility and quality on immutable files."""
    from cnequity.query.catalog_read import PublishedTable

    schema = dict(columns)
    fields = [name for name in _PIT_DATES if name in schema]
    if "announce_date" not in fields or any(
        schema[name] not in {"DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"}
        for name in fields
    ):
        return None
    with duckdb.connect(config={"threads": 1, "memory_limit": "96MB"}) as con:
        select = ", ".join(f"max({name})" for name in fields)
        table = PublishedTable(list(files), schema, False)
        result = con.execute(f"SELECT {select} FROM {files_sql(table, con)}").fetchone()
    days = []
    for value in result or ():
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            value = value.astimezone(ZoneInfo("Asia/Shanghai")).date()
        if isinstance(value, date):
            days.append(value)
    return max(days, default=None)


def history_cache_date(dataset: str, *, data_root: str | Path, revision: str, as_of: date) -> date:
    """Share a cache key only after the last possible change on the pinned revision."""
    if dataset not in (
        "financial_statement_items",
        "top_holders",
        "shareholder_counts",
    ):
        return as_of
    cfg = resolve_config(data_root=data_root)
    with pinned_snapshots(), read_scope(config=cfg):
        selected = ReadContext.capture(cfg, [dataset], {dataset: revision}).revisions[dataset]
        validate_research_policies(cfg, {dataset}, None)
        table = published_table(cfg, dataset, selected) if selected else None
        if table is None:
            return as_of
        try:
            last = _last_event(tuple(table.files), tuple(table.columns.items()))
        except (duckdb.Error, OverflowError, ValueError):
            return as_of
        return min(as_of, last) if last else as_of


def _stage(
    table,
    directory: Path,
    *,
    symbols,
    items,
    publication_context,
    holder_scope,
    buckets,
):
    # A primary key, all its corrections and all of a security's quarters must
    # reach the same worker. Preserve file order for exact source ties.
    with duckdb.connect(config={"threads": 1, "memory_limit": "256MB"}) as con:
        con.execute("SET temp_directory = ?", [str(directory / "spill")])
        con.execute("SET partitioned_write_flush_threshold = 8192")
        con.execute("SET partitioned_write_max_open_files = 32")
        con.execute(f"CREATE VIEW facts AS SELECT * FROM {files_sql(table, con)}")
        tests = []
        params = []
        if symbols:
            tests.append("symbol IN (SELECT unnest(?))")
            params.append(symbols)
        if holder_scope:
            tests.append("holder_scope = ?")
            params.append(holder_scope)
        if items:
            predicate = "item_code IN (SELECT unnest(?))"
            params.append(items)
            if publication_context and "source_published_at" in table.columns:
                # An unselected item may carry the publication time of the
                # entire release. Include same-day periods with no timestamp:
                # they can coincide with an older quarter's restatement.
                predicate += """ OR (symbol,announce_date) IN
                    (SELECT DISTINCT symbol,announce_date
                     FROM facts WHERE source_published_at IS NOT NULL)"""
            tests.append(f"({predicate})")
        where = " AND ".join(tests) or "true"
        target = str(directory / "parts").replace("'", "''")
        con.execute(
            f"""COPY (SELECT *, hash(symbol) % {buckets} AS bucket FROM
                    (SELECT *, row_number() OVER () AS __ordinal FROM facts)
                    WHERE {where})
                TO '{target}' (FORMAT parquet, PARTITION_BY (bucket), ROW_GROUP_SIZE 8192)""",
            params,
        )


def iter_pit_history(
    dataset: str,
    *,
    data_root: str | Path,
    as_of: date,
    revision: str,
    items: list[str] | None = None,
    symbols: list[str] | None = None,
    publication_context: bool = False,
    holder_scope: str | None = None,
    buckets: int = 96,
) -> Iterator[pl.DataFrame]:
    """Yield disjoint symbol histories equivalent to a best-effort vintage read.

    With publication_context=True include complete announcement groups with
    publication metadata even if only an unselected item supplied it. The
    caller can compute the release timestamp before selecting item values.
    """
    if dataset not in (
        "financial_statement_items",
        "top_holders",
        "shareholder_counts",
    ):
        raise ValueError(f"{dataset}: unsupported history dataset")
    if not isinstance(buckets, int) or isinstance(buckets, bool) or not 1 <= buckets <= 512:
        raise ValueError("buckets must be an integer in [1,512]")
    if not isinstance(revision, str) or not revision or not isinstance(as_of, date):
        raise ValueError("a committed revision and as_of date are required")
    if dataset != "financial_statement_items" and (items or publication_context):
        raise ValueError("item selection requires financial_statement_items")
    if holder_scope is not None and dataset != "top_holders":
        raise ValueError("holder_scope requires top_holders")
    cfg = resolve_config(data_root=data_root)
    symbols = _requested_symbols(dataset, symbols)
    with TemporaryDirectory(prefix="pit-") as tmp:
        directory = Path(tmp)
        with pinned_snapshots(), read_scope(config=cfg):
            selected = ReadContext.capture(cfg, [dataset], {dataset: revision}).revisions[dataset]
            validate_research_policies(cfg, {dataset}, None)
            table = published_table(cfg, dataset, selected) if selected else None
            if table is None:
                # Inlined rows and position deletes require the catalog reader.
                frame = load(
                    dataset,
                    config=cfg,
                    revision=revision,
                    as_of=as_of,
                    all_vintages=True,
                    pit_mode="best_effort",
                    symbols=symbols,
                    items=None if publication_context else items,
                )
                if holder_scope:
                    frame = frame.filter(pl.col("holder_scope") == holder_scope)
                if not frame.is_empty():
                    yield frame
                return
            _stage(
                table,
                directory,
                symbols=symbols,
                items=items,
                publication_context=publication_context,
                holder_scope=holder_scope,
                buckets=buckets,
            )
        leading = ("announce_date", "symbol", "report_period", "item_code")
        tie = [c for c in (*PRIMARY_KEYS[dataset], "revision_id") if c not in leading]
        for part in sorted((directory / "parts").glob("bucket=*")):
            raw = pl.read_parquet(sorted(part.glob("*.parquet")), hive_partitioning=False)
            raw = raw.sort("__ordinal").drop("__ordinal")
            normalized = normalize_pit_storage_columns(raw, dataset)
            validated = validate_dataframe(normalized, dataset)
            history = retain_pit_vintages(validated, dataset)
            del raw, normalized, validated
            frame = _apply_pit_filters(
                history,
                dataset,
                as_of=as_of,
                all_vintages=True,
                items=None if publication_context else items,
                pit_mode="best_effort",
            )
            del history
            if not frame.is_empty():
                yield frame.sort([c for c in (*leading, *tie) if c in frame.columns])
