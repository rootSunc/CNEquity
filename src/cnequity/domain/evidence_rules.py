"""This market's rules for which observation of a key wins.

Each is attached to its dataset in ``domain/datasets``; see
``equitylake_core.spec`` for what the shapes mean.
"""

from __future__ import annotations

import polars as pl

from cnequity.domain.action_evidence import evidence_level_expr as _action_evidence_level
from cnequity.domain.action_evidence import evidence_level_sql as _action_evidence_level_sql
from cnequity.domain.action_evidence import valid_payment_expr
from cnequity.domain.market_time import SHANGHAI_ZONE
from cnequity.domain.trading_status import evidence_rank_expr as _trading_status_evidence_rank
from cnequity.domain.trading_status import evidence_rank_sql as _trading_status_evidence_sql
from equitylake_core.spec import CarriedEvidence, EvidenceRule

#: A copy observed this many days after its announcement still counts as seen
#: at the time: the daily lanes of the PIT datasets re-read a 30-day window, so
#: a correction read inside it replaces the first read. Measured 2026-12-12: a
#: 7-day window instead let a first read outrank 4,565 corrections the
#: reconciliation re-read, in financial statements alone.
CONTEMPORANEOUS_DAYS = 30


def _shanghai_date(schema: pl.Schema, column: str) -> pl.Expr:
    expr = pl.col(column)
    dtype = schema[column]
    if isinstance(dtype, pl.Datetime):
        if dtype.time_zone is None:
            expr = expr.dt.replace_time_zone("UTC")
        return expr.dt.convert_time_zone(SHANGHAI_ZONE).dt.date()
    if dtype == pl.String:
        # An in-memory frame not yet validated; a day of slack is immaterial
        # against a 30-day window.
        return expr.str.slice(0, 10).str.to_date(strict=False)
    return expr.cast(pl.Date, strict=False)


def _contemporaneous_polars(original_sources: tuple[str, ...]):
    def rule(schema: pl.Schema) -> pl.Expr | None:
        names = set(schema.names())
        seen = [c for c in ("observed_at", "fetched_at") if c in names]
        level = pl.lit(1)
        if "announce_date" in names and seen:
            observed = pl.coalesce([_shanghai_date(schema, c) for c in seen])
            timely = observed <= pl.col("announce_date").cast(pl.Date) + pl.duration(
                days=CONTEMPORANEOUS_DAYS
            )
            level = pl.when(timely.fill_null(False)).then(pl.lit(2)).otherwise(pl.lit(1))
        if original_sources and "source" in names:
            original = pl.col("source").is_in(original_sources).fill_null(False)
            level = pl.when(original).then(pl.lit(3)).otherwise(level)
        if "evidence" in names:
            level = pl.coalesce(pl.col("evidence").cast(pl.Int32, strict=False), level)
        shape = pl.lit(0)
        if "data_version" in names:
            shape = (
                pl.col("data_version").str.extract(r"^v(\d+)$", 1).cast(pl.Int32, strict=False)
            ).fill_null(0)
        return (shape * 10 + level).cast(pl.Int32)

    return rule


def _contemporaneous_sql(original_sources: tuple[str, ...]):
    def rule(columns) -> str | None:
        names = set(columns)
        seen = [c for c in ("observed_at", "fetched_at") if c in names]
        level = "1"
        if "announce_date" in names and seen:
            dates = ", ".join(f"({c} AT TIME ZONE '{SHANGHAI_ZONE}')::DATE" for c in seen)
            timely = f"coalesce({dates}) <= CAST(announce_date AS DATE) + {CONTEMPORANEOUS_DAYS}"
            level = f"CASE WHEN coalesce({timely}, FALSE) THEN 2 ELSE 1 END"
        if original_sources and "source" in names:
            listed = ", ".join(f"'{s}'" for s in original_sources)
            level = f"CASE WHEN source IN ({listed}) THEN 3 ELSE {level} END"
        if "evidence" in names:
            level = f"coalesce(TRY_CAST(evidence AS INTEGER), {level})"
        shape = "0"
        if "data_version" in names:
            shape = "coalesce(TRY_CAST(regexp_extract(data_version, '^v(\\d+)$', 1) AS INTEGER), 0)"
        return f"({shape} * 10 + {level})"

    return rule


def contemporaneous_evidence(*original_sources: str) -> EvidenceRule:
    """Which copy of one announced PIT version a read keeps.

    A PIT dataset stores every source's copy of a version, and most copies
    are not observations of the announcement: a vendor backfill or a keyed
    API swept years later serves the figure as it stands today under the
    original date. Measured 2026-12-12 on financial statements: where CNINFO's
    original filing exists, a ranking by source name (backfill last) matched
    it 22.9% of the time; ranking by when a copy was observed, 60.5%.

    Highest first: a copy in the dataset's current data shape (a row written
    before ``data_version`` changed lacks what changed, such as
    ``share_structure``'s ``float_a_shares`` before v2); then a row's stated
    ``evidence``, else the issuer's original filing (3), else a copy observed
    within :data:`CONTEMPORANEOUS_DAYS` of its ``announce_date`` (2), else a
    later capture (1). Recency and source priority then decide.
    """
    return EvidenceRule(
        _contemporaneous_polars(original_sources), _contemporaneous_sql(original_sources)
    )


def _index_weight_polars(schema: pl.Schema) -> pl.Expr | None:
    # A later membership-only observation cannot erase a real weight for this
    # exact date. No weight is ever carried between snapshot dates.
    return pl.col("weight").is_not_null().cast(pl.Int8) if "weight" in schema else None


def _index_weight_sql(columns) -> str | None:
    return "(weight IS NOT NULL)" if "weight" in set(columns) else None


def _bar_quantity_polars(schema: pl.Schema) -> pl.Expr | None:
    # A later whole-lot history refresh must not resurrect a rounded zero
    # quantity after an independently published share count repaired it.
    # Preserve unresolved rows when no better observation exists; zero
    # amount/no-print rows and missing amounts keep normal recency rules.
    if not {"volume", "amount"} <= set(schema.names()):
        return None
    return pl.when((pl.col("volume") == 0) & (pl.col("amount") > 0)).then(0).otherwise(1)


def _bar_quantity_sql(columns) -> str | None:
    if not {"volume", "amount"} <= set(columns):
        return None
    return "CASE WHEN volume = 0 AND amount > 0 THEN 0 ELSE 1 END"


#: Two of the status feeds report current state rather than what happened in a
#: given session, so a fresher row can be a worse answer (``domain/trading_status``).
TRADING_STATUS_EVIDENCE = EvidenceRule(_trading_status_evidence_rank, _trading_status_evidence_sql)
#: A vendor sweep must not displace a row an issuer notice or a reported
#: payment date already settled (``domain/action_evidence``).
CORPORATE_ACTION_EVIDENCE = EvidenceRule(
    lambda schema: _action_evidence_level(set(schema.names())),
    lambda columns: _action_evidence_level_sql(set(columns)),
)
ISSUER_ORIGINAL_EVIDENCE = contemporaneous_evidence("cninfo_original")
OBSERVATION_TIME_EVIDENCE = contemporaneous_evidence()
INDEX_WEIGHT_EVIDENCE = EvidenceRule(_index_weight_polars, _index_weight_sql)
BAR_QUANTITY_EVIDENCE = EvidenceRule(_bar_quantity_polars, _bar_quantity_sql)

#: A date-less vendor refresh cannot erase independently sourced payment
#: evidence. Only within identical economic amounts: changed cash amounts
#: require new evidence. A date before the ex-date is never carried.
PAYMENT_EVIDENCE = CarriedEvidence(
    columns=("payment_date", "payment_source"),
    terms=("cash_dividend", "bonus_ratio", "transfer_ratio"),
    valid=valid_payment_expr,
    valid_sql="payment_date IS NOT NULL AND payment_date >= ex_date",
)

#: Index publishers' own books: CSI files (stored as ``exchange``) and CNI.
OFFICIAL_INDEX_SOURCES = ("exchange", "cni", "cni_weights")
