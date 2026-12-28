"""Atomic, versioned interval decisions, independent of expiring lake snapshots.

One catalog record per changed session holds a compressed parquet of the exact
before/after structs. This avoids flattening millions of prices to JSON and
keeps original timestamp precision and nulls on undo.
"""

from __future__ import annotations

import io
from datetime import date, datetime, timezone

import polars as pl

from cnequity.domain.schemas import MINUTE_BARS_SCHEMA
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core.catalog import CATALOG_FILE, quote_literal
from equitylake_core.catalog_cache import reading

TABLE = "_minute_decisions"
VERSION = 1
ONE = "minute_bars"
FIVE = "minute_bars_5m"
INPUTS = (ONE, FIVE)
BAR = ["symbol", "trade_date", "bar_time"]
COLUMNS = list(MINUTE_BARS_SCHEMA)
SCHEMA = {
    "batch": pl.String,
    "dataset": pl.String,
    "trade_date": pl.Date,
    "decided_at": pl.Datetime("us", "UTC"),
    "rule_version": pl.Int64,
    "reverts": pl.String,
    "changes": pl.Int64,
    "payload": pl.Binary,
}


class Journal:
    def __init__(self, batch: str, *, reverts: str | None = None):
        self.batch = batch
        self.reverts = reverts
        self.at = datetime.now(timezone.utc)
        self.records: list[dict] = []

    def add(self, dataset: str, day: date, delta: pl.DataFrame):
        if delta.is_empty():
            return
        buffer = io.BytesIO()
        delta.write_parquet(buffer)
        self.records.append(
            dict(
                batch=self.batch,
                dataset=dataset,
                trade_date=day,
                decided_at=self.at,
                rule_version=VERSION,
                reverts=self.reverts,
                changes=delta.height,
                payload=buffer.getvalue(),
            )
        )

    def attach(self, write):
        if not self.records:
            return
        write.catalog.execute(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
            batch VARCHAR, dataset VARCHAR, trade_date DATE, decided_at TIMESTAMPTZ,
            rule_version BIGINT, reverts VARCHAR, changes BIGINT, payload BLOB)""")
        write.record_frame(TABLE, pl.DataFrame(self.records, schema=SCHEMA))


def events(
    config,
    *,
    start: date | None = None,
    end: date | None = None,
    batch: str | None = None,
    summary: bool = False,
) -> pl.DataFrame:
    columns = [k for k in SCHEMA if not summary or k != "payload"]
    empty = pl.DataFrame(schema=SCHEMA).select(columns)
    root = lake_root(config)
    if not (root / CATALOG_FILE).exists():
        return empty
    predicates = ["TRUE"]
    if start:
        predicates.append(f"trade_date >= DATE '{start.isoformat()}'")
    if end:
        predicates.append(f"trade_date <= DATE '{end.isoformat()}'")
    if batch:
        predicates.append(f"(batch={quote_literal(batch)} OR reverts={quote_literal(batch)})")
    with reading(root) as catalog:
        if not catalog.has_table(TABLE):
            return empty
        return catalog.relation(
            f"SELECT {','.join(columns)} FROM {TABLE} WHERE {' AND '.join(predicates)} ORDER BY decided_at,trade_date,dataset"
        ).pl()


def decode(payload: bytes) -> pl.DataFrame:
    return pl.read_parquet(io.BytesIO(payload))


def reverse(current: pl.DataFrame, delta: pl.DataFrame) -> pl.DataFrame:
    """Fail on drift, including a change with the same price but a new provenance."""
    pinned = current.join(delta.select(BAR), on=BAR, how="semi").select(COLUMNS).sort(BAR)
    expected = (
        delta.filter(pl.col("result").is_not_null()).select("result").unnest("result").sort(BAR)
    )
    if not pinned.equals(expected):
        raise ValueError("minute rows changed since the requested batch")
    prior = delta.filter(pl.col("prior").is_not_null()).select("prior").unnest("prior")
    return pl.concat(
        [current.join(delta.select(BAR), on=BAR, how="anti").select(COLUMNS), prior]
    ).sort(BAR)


def retain_decisions(
    incoming: pl.DataFrame, published: pl.DataFrame, history: pl.DataFrame
) -> pl.DataFrame:
    """A refetch of the same wire values cannot erase an accepted decision.

    Both sides must match: the old vendor values (except observation time) and
    the exact row still published. A different feed or a later edit wins.
    """
    if history.is_empty() or published.is_empty():
        return incoming
    current = history.filter((pl.col("rule_version") == VERSION) & pl.col("reverts").is_null())
    if current.is_empty():
        return incoming
    delta = pl.concat([decode(blob) for blob in current["payload"]]).unique(BAR, keep="last")
    tested = delta.filter(pl.col("prior").is_not_null() & pl.col("result").is_not_null())
    same = [c for c in COLUMNS if c != "fetched_at"]
    prior = tested.select("prior").unnest("prior").join(incoming, on=same, how="semi")
    keep = (
        tested.select("result")
        .unnest("result")
        .join(published, on=COLUMNS, how="semi")
        .join(prior.select(BAR), on=BAR, how="semi")
    )
    if keep.is_empty():
        return incoming
    return pl.concat([incoming.join(keep.select(BAR), on=BAR, how="anti"), keep]).sort(BAR)
