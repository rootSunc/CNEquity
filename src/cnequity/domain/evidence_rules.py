"""This market's rules for which observation of a key wins.

Each is attached to its dataset in ``domain/datasets``; see
``domain/row_rules`` for what the shapes mean.
"""

from __future__ import annotations

import polars as pl

from cnequity.domain.action_evidence import evidence_level_expr as _action_evidence_level
from cnequity.domain.action_evidence import evidence_level_sql as _action_evidence_level_sql
from cnequity.domain.action_evidence import valid_payment_expr
from cnequity.domain.row_rules import CarriedEvidence, EvidenceRule
from cnequity.domain.trading_status import evidence_rank_expr as _trading_status_evidence_rank
from cnequity.domain.trading_status import evidence_rank_sql as _trading_status_evidence_sql


def _fsi_polars(schema: pl.Schema) -> pl.Expr | None:
    # The original filing (3) beats a daily observation (2), which beats a
    # vendor backfill (1): a row's stated `evidence`, or for a row written
    # before schema v2 the level its source implies, as it always did. The
    # levels are domain/financial_statements.EVIDENCE_*.
    names = set(schema.names())
    from_source = None
    if "source" in names:
        source = pl.col("source").fill_null("")
        from_source = (
            pl.when(source == "cninfo_original")
            .then(pl.lit(3, dtype=pl.Int8))
            .when(source.str.contains("backfill|reconstruct|snapshot"))
            .then(pl.lit(1, dtype=pl.Int8))
            .otherwise(pl.lit(2, dtype=pl.Int8))
        )
    if "evidence" not in names:
        return from_source
    stated = pl.col("evidence").cast(pl.Int8, strict=False)
    return stated if from_source is None else pl.coalesce(stated, from_source)


def _fsi_sql(columns) -> str | None:
    names = set(columns)
    from_source = None
    if "source" in names:
        from_source = (
            "CASE WHEN source = 'cninfo_original' THEN 3 "
            "WHEN regexp_matches(coalesce(source, ''), 'backfill|reconstruct|snapshot') "
            "THEN 1 ELSE 2 END"
        )
    if "evidence" not in names:
        return from_source
    stated = "CAST(evidence AS TINYINT)"
    return stated if from_source is None else f"coalesce({stated}, {from_source})"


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
ISSUER_ORIGINAL_EVIDENCE = EvidenceRule(_fsi_polars, _fsi_sql)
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
