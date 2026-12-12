"""Canonical row helpers shared by storage, query, and quality consumers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping

import polars as pl

from cnequity.domain.datasets import DATASETS
from cnequity.domain.schemas import PRIMARY_KEYS
from equitylake_core.spec import CarriedEvidence, EvidenceRule

_SOURCE_RANK = "__canonical_source_rank"
_EVIDENCE_RANK = "__canonical_evidence_rank"
_HELPER_COLUMNS = (_SOURCE_RANK, _EVIDENCE_RANK)


def canonical_policy(dataset: str) -> str:
    """Versioned conflict-resolution rule recorded with normal compaction.

    Sources are provenance, not permanent ownership. A configured ingestion
    may correct existing keys; the spec's rules decide which observation wins.
    """
    spec = DATASETS.get(dataset)
    return spec.canonical.policy if spec is not None else "observation_recency_v1"


def evidence_rule(dataset: str) -> EvidenceRule | None:
    """The authority ordering *dataset* declares, if any."""
    spec = DATASETS.get(dataset)
    return spec.canonical.evidence_rule if spec is not None else None


def carried_evidence(dataset: str) -> CarriedEvidence | None:
    """The evidence *dataset* carries between observations of the same terms, if any."""
    spec = DATASETS.get(dataset)
    return spec.canonical.carried_evidence if spec is not None else None


def merge_group(dataset: str) -> list[str]:
    """Columns whose equal values are judged together: the spec's group, else the key."""
    spec = DATASETS.get(dataset)
    if spec is not None and spec.canonical.merge_group:
        return list(spec.canonical.merge_group)
    return list(PRIMARY_KEYS.get(dataset, []))


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _source_rank_expr(dataset: str, columns: set[str]) -> pl.Expr | None:
    """Rank primary/backup sources for deterministic same-timestamp ties."""
    if "source" not in columns:
        return None
    spec = DATASETS.get(dataset)
    if spec is None:
        return pl.lit(0)
    rank = pl.lit(0)
    if spec.sources.backup_source:
        rank = pl.when(pl.col("source") == spec.sources.backup_source).then(1).otherwise(rank)
    if spec.sources.primary_source:
        rank = pl.when(pl.col("source") == spec.sources.primary_source).then(2).otherwise(rank)
    return rank


def source_rank_sql(dataset: str, columns: Iterable[str]) -> str | None:
    """SQL form of :func:`_source_rank_expr` (higher wins), or ``None`` if it adds nothing."""
    if "source" not in set(columns):
        return None
    spec = DATASETS.get(dataset)
    cases: list[str] = []
    if spec and spec.sources.backup_source:
        cases.append(f"WHEN source = {_sql_literal(spec.sources.backup_source)} THEN 1")
    if spec and spec.sources.primary_source:
        cases.append(f"WHEN source = {_sql_literal(spec.sources.primary_source)} THEN 2")
    return "CASE " + " ".join(cases) + " ELSE 0 END" if cases else None


def evidence_rank_sql(dataset: str, columns: Iterable[str] | Mapping[str, str]) -> str | None:
    """SQL authority ordering for *dataset* (higher wins), or ``None``."""
    rule = evidence_rule(dataset)
    return rule.sql(columns) if rule is not None else None


def _evidence_rank_expr(dataset: str, schema) -> pl.Expr | None:
    """Authority ordering that outranks recency, for datasets that need one.

    Recency is the right default: a later fetch of the same key is normally a
    correction. Where a fresher row can be a *worse* answer, the dataset
    declares an ``evidence_rule`` (``domain/evidence_rules``).
    """
    rule = evidence_rule(dataset)
    if rule is None:
        return None
    if not isinstance(schema, pl.Schema):
        schema = pl.Schema(schema)
    return rule.polars(schema)


def _sort_for_canonical(frame, dataset: str):
    """Order by evidence class, then recency and source priority, before PK collapse."""
    schema = frame.collect_schema() if isinstance(frame, pl.LazyFrame) else frame.schema
    columns = set(schema.names())
    sort_cols: list[str] = []
    descending: list[bool] = []
    evidence = _evidence_rank_expr(dataset, schema)
    if evidence is not None:
        # Most significant key: a restated current-state snapshot must not win
        # a collision just because it was fetched later.
        frame = frame.with_columns(evidence.alias(_EVIDENCE_RANK))
        sort_cols.append(_EVIDENCE_RANK)
        descending.append(False)
    if "fetched_at" in columns:
        sort_cols.append("fetched_at")
        descending.append(False)
    rank = _source_rank_expr(dataset, columns)
    if rank is not None:
        frame = frame.with_columns(rank.alias(_SOURCE_RANK))
        sort_cols.extend([_SOURCE_RANK, "source"])
        # ``unique(..., keep="last")`` selects the last row after sorting.
        # Primary therefore needs the greatest rank at the end of the sort.
        descending.extend([False, False])
    if "data_version" in columns:
        sort_cols.append("data_version")
        descending.append(False)
    if not sort_cols:
        return frame
    # ``keep="last"`` below selects the final row.  Put legacy rows without a
    # fetch timestamp first so they cannot override a timestamped observation;
    # this mirrors DuckDB's ``fetched_at DESC NULLS LAST`` ordering.
    return frame.sort(sort_cols, descending=descending, nulls_last=False, maintain_order=True)


def pit_canonical_rows(frame: pl.DataFrame, dataset: str, *, history: bool) -> pl.DataFrame:
    """One row per primary key of a PIT dataset, chosen as the storage merge chooses.

    A PIT dataset stores every observation it was given, so one announced
    version (its primary key) can hold several sources' copies of it. The
    copies are not vintages: the declared evidence class wins first, then the
    later observation, then source priority, as in the merge and the views.
    With *history*, every row of the winning source and evidence class stays,
    so a same-day correction from that source is still part of the history.
    """
    keys = PRIMARY_KEYS.get(dataset, [])
    if frame.is_empty() or not keys or not set(keys) <= set(frame.columns):
        return frame
    ordered = _sort_for_canonical(frame, dataset)
    if not history:
        out = ordered.unique(subset=keys, keep="last", maintain_order=True)
        return out.drop(*_HELPER_COLUMNS, strict=False)
    winner = []
    if "source" in ordered.columns:
        winner.append(pl.col("source").eq_missing(pl.col("source").last().over(keys)))
    if _EVIDENCE_RANK in ordered.columns:
        winner.append(pl.col(_EVIDENCE_RANK).eq_missing(pl.col(_EVIDENCE_RANK).last().over(keys)))
    if winner:
        ordered = ordered.filter(pl.all_horizontal(winner))
    return ordered.drop(*_HELPER_COLUMNS, strict=False)


def _retain_carried_evidence(frame, dataset):
    """A later observation of the same terms cannot erase evidence an earlier one had.

    Only within identical key and ``terms``; evidence the rule does not count
    as valid is never carried, and a row's own stored value is never rewritten
    here: reads return what is stored.
    """
    rule = carried_evidence(dataset)
    if rule is None:
        return frame
    schema = frame.collect_schema() if isinstance(frame, pl.LazyFrame) else frame.schema
    columns = set(schema.names())
    evidence = list(rule.columns)
    keys = PRIMARY_KEYS.get(dataset, []) + list(rule.terms)
    if not set(keys + evidence) <= columns:
        return frame
    stamp = (
        pl.when(rule.valid()).then(pl.struct(evidence)).otherwise(None).forward_fill().over(keys)
    )
    own = pl.col(evidence[0]).is_not_null()
    return (
        frame.with_columns(stamp.alias("__carried_evidence"))
        .with_columns(
            [
                pl.when(own)
                .then(pl.col(c))
                .otherwise(pl.col("__carried_evidence").struct.field(c))
                .alias(c)
                for c in evidence
            ]
        )
        .drop("__carried_evidence")
    )


def _retain_pre_close(frame, dataset):
    """A K-line refresh of a session cannot erase the exchange's previous close.

    ``pre_close`` comes only from tip quotes; the history sweep that later
    reconciles the same session does not carry it. Within one primary key the
    latest published value is carried to a row that has none; a row's own
    value is never rewritten.
    """
    schema = frame.collect_schema() if isinstance(frame, pl.LazyFrame) else frame.schema
    keys = PRIMARY_KEYS.get(dataset, [])
    if "pre_close" not in schema.names() or not keys:
        return frame
    return frame.with_columns(
        pl.col("pre_close").fill_null(pl.col("pre_close").forward_fill().over(keys))
    )


def authoritative_rows_only(frame, dataset: str):
    """Keep only the authoritative sources' rows in a group that has any.

    ``index_constituents`` is keyed per member, so two sources for the same
    index and day would otherwise read back as the union of both books: on
    2026-10-26 EastMoney still listed three ST stocks the SSE Composite had
    dropped, and none of its 40 B shares. A vendor row stays only where no
    official row exists for that index and day.
    """
    spec = DATASETS.get(dataset)
    if spec is None or not spec.canonical.authoritative_sources:
        return frame
    group = merge_group(dataset)
    columns = frame.collect_schema().names() if isinstance(frame, pl.LazyFrame) else frame.columns
    if not {"source", *group} <= set(columns):
        return frame
    official = pl.col("source").is_in(spec.canonical.authoritative_sources)
    return frame.filter(official | ~official.any().over(group))


def one_share_distribution_per_event(frame, dataset: str):
    """Drop a combined 送转 row where another source splits the same distribution.

    A source the spec names in ``combined_share_sources`` (TDX) records 送股
    and 转增 as one ``bonus`` ratio, so a 转增 reaches the lake as its
    ``bonus`` and another source's ``transfer``. The key carries
    ``action_type``, so the two never collapse and anything adding
    ``bonus_ratio`` to ``transfer_ratio`` counts the dilution twice (603596.SH
    on 2026-11-10: TDX healed the day while EastMoney was down, EastMoney's
    row came later). Wherever another source's 送 and 转 add up to the
    combined ratio for the same symbol and ex-date, the combined row goes,
    whichever run wrote either side.
    """
    spec = DATASETS.get(dataset)
    sources = spec.canonical.combined_share_sources if spec is not None else ()
    if not sources:
        return frame
    columns = frame.collect_schema().names() if isinstance(frame, pl.LazyFrame) else frame.columns
    if not {"source", "symbol", "ex_date", "action_type", "bonus_ratio", "transfer_ratio"} <= set(
        columns
    ):
        return frame
    event = merge_group(dataset)
    combined = pl.col("source").is_in(sources) & (pl.col("action_type") == "bonus")
    split = ~pl.col("source").is_in(sources) & pl.col("action_type").is_in(["bonus", "transfer"])
    shares = pl.col("bonus_ratio").fill_null(0.0) + pl.col("transfer_ratio").fill_null(0.0)
    # Judged on every source's own rows, before the key keeps one of two
    # ``bonus`` rows; one row per source and key, so a refetch counts once.
    # Each splitting source on its own: two that file the same split must
    # not add up to twice the combined ratio.
    totals = (
        frame.filter(split)
        .unique(subset=[*event, "action_type", "source"], keep="last", maintain_order=True)
        .group_by([*event, "source"])
        .agg(shares.sum().alias("_split_total"))
    )
    ratios = frame.filter(combined).group_by(event).agg(pl.col("bonus_ratio").max().alias("_ratio"))
    # TDX ratios carry five decimals (0.51471 against 0.5147058).
    agreed = (
        totals.join(ratios, on=event)
        .filter(
            (pl.col("_split_total") > 0)
            & ((pl.col("_split_total") - pl.col("_ratio")).abs() <= 1e-4)
        )
        .select(event)
        .unique()
        .with_columns(pl.lit(True).alias("_restated"))
    )
    return (
        # The key's dedupe that follows keeps the last row: order must hold.
        frame.join(agreed, on=event, how="left", maintain_order="left")
        .filter(~(combined & pl.col("_restated").fill_null(False)))
        .drop("_restated")
    )


def dedupe_by_primary_key(df: pl.DataFrame, dataset: str) -> pl.DataFrame:
    """Keep one row per registered PK, preferring the freshest provenance.

    Validated lake rows always carry ``fetched_at``. The no-provenance fallback
    still collapses duplicate keys and, when available, applies source/version
    precedence so a malformed legacy fragment cannot multiply a quality join or
    let filesystem order decide between a primary and backup row; schema checks
    remain responsible for reporting that the fragment is incomplete.
    """
    primary_key = PRIMARY_KEYS.get(dataset, [])
    if df.is_empty() or not primary_key or any(k not in df.columns for k in primary_key):
        return df
    if any(column in df.columns for column in ("fetched_at", "source", "data_version")):
        df = _sort_for_canonical(df, dataset)
    df = _retain_pre_close(_retain_carried_evidence(df, dataset), dataset)
    df = one_share_distribution_per_event(df, dataset)
    out = df.unique(subset=primary_key, keep="last", maintain_order=True)
    return authoritative_rows_only(out.drop(*_HELPER_COLUMNS, strict=False), dataset)


def dedupe_lazy_by_primary_key(lf: pl.LazyFrame, dataset: str) -> pl.LazyFrame:
    """Lazy equivalent of :func:`dedupe_by_primary_key`."""
    primary_key = PRIMARY_KEYS.get(dataset, [])
    columns = set(lf.collect_schema().names())
    if not primary_key or any(k not in columns for k in primary_key):
        return lf
    if any(column in columns for column in ("fetched_at", "source", "data_version")):
        lf = _sort_for_canonical(lf, dataset)
    lf = _retain_pre_close(_retain_carried_evidence(lf, dataset), dataset)
    lf = one_share_distribution_per_event(lf, dataset)
    return authoritative_rows_only(
        lf.unique(subset=primary_key, keep="last", maintain_order=True).drop(
            *_HELPER_COLUMNS, strict=False
        ),
        dataset,
    )


def canonical_lazy(lf: pl.LazyFrame, dataset: str, *, unique_keys: bool) -> pl.LazyFrame:
    """The canonical rows of *lf*, skipping the key collapse when keys are already unique.

    With one row per key, sorting and collapsing change nothing but row order,
    and the sort holds the whole scan in memory. The filters that compare
    rows across keys still apply.
    """
    if not unique_keys:
        return dedupe_lazy_by_primary_key(lf, dataset)
    return authoritative_rows_only(one_share_distribution_per_event(lf, dataset), dataset)
