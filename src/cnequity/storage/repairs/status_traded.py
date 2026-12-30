"""Reconstruct trading from prints, and ST only from dated evidence.

That is a dated name, or the same reading in the sessions on both sides.
"""

from __future__ import annotations

from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import polars as pl

from cnequity.config import Config
from cnequity.domain.bse_codes import legacy_symbol_map
from cnequity.domain.canonical import dedupe_lazy_by_primary_key
from cnequity.domain.schemas import with_provenance
from cnequity.domain.security_identifiers import IDENTIFIER_CHANGES
from cnequity.domain.trading_status import (
    CARRY_SESSIONS,
    DERIVED_TRADED_SOURCE,
    STATUS_NORMAL,
    risk_warning_value_expr,
    trusted_evidence_expr,
)
from cnequity.quality.trading_status_coverage import KEY, traded_status_evidence
from cnequity.query.calendar import list_trading_dates
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext
from cnequity.storage.repairs.publish import publish_staged
from cnequity.storage.revisions import RevisionStore


def _dated_labels(stocks: pl.DataFrame, names: pl.DataFrame) -> pl.DataFrame:
    """Only unambiguous, already announced names within the observed interval.

    Some providers file the entire name history under the successor code.
    Only borrow that history before a documented one-to-one code change,
    and only when the predecessor has no name history of its own.
    """
    aliases = []
    known = set(names["symbol"])
    # Beijing's published renumbering identifies the same security throughout
    # its history. Use the actual pair, never a shared three-digit suffix.
    previous = {new: old for old, new in legacy_symbol_map().items() if old not in known}
    if previous:
        aliases.append(
            names.filter(pl.col("symbol").is_in(list(previous))).with_columns(
                pl.col("symbol").replace_strict(previous)
            )
        )
    for change in IDENTIFIER_CHANGES:
        if change.share_ratio != 1 or change.predecessor in known:
            continue
        last = pl.lit(change.effective_date) - pl.duration(days=1)
        aliases.append(
            names.filter(
                (pl.col("symbol") == change.successor)
                & (pl.col("start_date") < change.effective_date)
            ).with_columns(
                pl.lit(change.predecessor).alias("symbol"),
                pl.min_horizontal("end_date", last).alias("end_date"),
            )
        )
    history = (
        pl.concat([names, *aliases])
        .drop_nulls(["symbol", "start_date"])
        .with_columns(
            pl.col("fetched_at").dt.convert_time_zone("Asia/Shanghai").dt.date().alias("observed")
        )
        .group_by("symbol", "start_date")
        .agg(
            pl.col("risk_warning").first(),
            (pl.col("risk_warning").n_unique() == 1).alias("agreed"),
            pl.col("announce_date").max(),
            pl.col("end_date").min(),
            pl.col("observed").min(),
        )
        .sort("start_date")
    )
    day = pl.col("trade_date")
    return (
        stocks.sort("trade_date")
        .join_asof(
            history,
            left_on="trade_date",
            right_on="start_date",
            by="symbol",
            check_sortedness=False,
        )
        .filter(
            pl.col("agreed")
            & pl.col("risk_warning").is_not_null()
            & (day <= pl.col("observed"))
            & (pl.col("end_date").is_null() | (day <= pl.col("end_date")))
            & (pl.col("announce_date").is_null() | (day >= pl.col("announce_date")))
        )
        .select(*KEY, "risk_warning")
    )


def _bracketed_labels(config: Config, stocks: pl.DataFrame, context: ReadContext) -> pl.DataFrame:
    """Labels read first-hand alike within ``CARRY_SESSIONS`` before and after a session.

    A session nobody read has no board to ask again. The designation changes by
    announcement, not back and forth within days, so two equal readings around the
    session also hold on it; two that differ leave it unknown.
    """
    if stocks.is_empty() or not has_dataset(config, "trading_status", context=context):
        return stocks.select(*KEY).head(0).with_columns(risk_warning=pl.lit(None, pl.Boolean))
    days = sorted(stocks["trade_date"].unique().to_list())
    span = timedelta(days=30)  # longer than any closure
    first, last = days[0] - span, days[-1] + span
    sessions = list_trading_dates(config, first, last)
    at = {day: n for n, day in enumerate(sessions)}
    around = {
        day
        for n in (at[day] for day in days if day in at)
        for day in sessions[max(0, n - CARRY_SESSIONS) : n + CARRY_SESSIONS + 1]
    }
    status = scan_dataset(
        config,
        "trading_status",
        context=context,
        partition_col="trade_date",
        start=first,
        end=last,
    ).filter(
        pl.col("trade_date").is_in(sorted(around))
        & pl.col("symbol").is_in(stocks["symbol"].unique().to_list())
    )
    schema = status.collect_schema()
    readings = (
        dedupe_lazy_by_primary_key(status, "trading_status")
        .filter(trusted_evidence_expr(schema))
        .select(*KEY, risk_warning_value_expr(schema.names()).alias("label"))
        .drop_nulls("label")
        .collect()
        .with_columns(n=pl.col("trade_date").replace_strict(at, return_dtype=pl.Int64))
        .select("symbol", "n", "label")
        .sort("n")
    )
    wanted = (
        stocks.filter(pl.col("trade_date").is_in(list(at)))
        .select(*KEY, n=pl.col("trade_date").replace_strict(at, return_dtype=pl.Int64))
        .sort("n")
    )
    before = wanted.join_asof(
        readings.rename({"label": "before"}),
        on="n",
        by="symbol",
        strategy="backward",
        tolerance=CARRY_SESSIONS,
        check_sortedness=False,
    )
    both = before.join_asof(
        readings.rename({"label": "after"}),
        on="n",
        by="symbol",
        strategy="forward",
        tolerance=CARRY_SESSIONS,
        check_sortedness=False,
    )
    return both.filter(pl.col("before") == pl.col("after")).select(
        *KEY, risk_warning=pl.col("before")
    )


def repair_status_traded(config: Config, *, start: date, end: date, apply: bool = False) -> dict:
    """Preview without writes, or publish additive rows under the mutation lock.

    Apply recomputes the candidates against the then-current inputs. Only unknown
    labels of derived prints can change. Contradictions stay open. Old revisions
    stay readable. An ingestion still writing staging cannot change these
    committed inputs while this function holds the publication lock.
    """
    if end < start:
        raise ValueError("end must not be before start")
    with planned_on(config) if apply else nullcontext():
        store = RevisionStore(
            config.meta_root, config.curated_root, config.derived_root, create=apply
        )
        context = ReadContext.capture(
            config, ("daily_bars", "instruments", "trading_status", "name_history"), {}
        )
        evidence = traded_status_evidence(config, start=start, end=end, read_context=context)
        candidates = (
            evidence.filter(
                pl.col("exclusion").is_null()
                & (
                    ~pl.col("has_status")
                    | (
                        pl.col("derived_traded")
                        & ~pl.col("risk_warning_known")
                        & ~pl.col("contradiction")
                    )
                )
            )
            .select(*KEY, "asset_class", "has_status")
            .sort(KEY)
            .collect(engine="streaming")
        )
        pairs = candidates.filter(~pl.col("has_status")).drop("has_status")
        funds = candidates.filter(pl.col("has_status") & (pl.col("asset_class") == "etf"))
        stocks = candidates.filter(pl.col("asset_class") != "etf")
        labels = (
            stocks.select(*KEY)
            .head(0)
            .with_columns(pl.lit(None, dtype=pl.Boolean).alias("risk_warning"))
        )
        if not stocks.is_empty() and has_dataset(config, "name_history", context=context):
            names = scan_dataset(
                config, "name_history", context=context, hive=False, canonical="name_history"
            ).collect()
            labels = _dated_labels(stocks, names)
        named = labels.height, labels["risk_warning"].sum()
        around = _bracketed_labels(config, stocks.join(labels, on=KEY, how="anti"), context)
        labels = pl.concat([labels, around])
        updates = candidates.join(labels, on=KEY, how="left").filter(
            ~pl.col("has_status")
            | (pl.col("asset_class") == "etf")
            | pl.col("risk_warning").is_not_null()
        )
        counts = {
            "stock_rows_from_names": named[0],
            "st_rows_from_names": named[1],
            "stock_rows_from_neighbours": around.height,
            "st_rows_from_neighbours": around["risk_warning"].sum(),
        }
        excluded = evidence.filter(pl.col("exclusion").is_not_null()).group_by("exclusion")
        exclusions = dict(excluded.len().sort("exclusion").collect().iter_rows())
        report = {
            "applied": False,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "rows": pairs.height,
            "symbols": pairs["symbol"].n_unique(),
            "source": DERIVED_TRADED_SOURCE,
            "risk_warning": {"etf": False, "other": None},
            "fund_rows_marked_not_st": funds.height,
            **counts,
            "by_class": dict(pairs.group_by("asset_class").len().sort("asset_class").iter_rows()),
            "by_date": {
                str(day): count
                for day, count in pairs.group_by("trade_date").len().sort("trade_date").iter_rows()
            },
            "exclusions": exclusions,
            "sample": pairs.head(20).with_columns(pl.col("trade_date").cast(pl.String)).to_dicts(),
            "input_revisions": dict(context.revisions),
        }
        if not apply or updates.is_empty():
            return report
        rows = with_provenance(
            updates.select(
                *KEY,
                pl.lit(True).alias("is_trading"),
                pl.lit(STATUS_NORMAL).alias("status"),
                pl.when(pl.col("asset_class") == "etf")
                .then(pl.lit(False))
                .otherwise(pl.col("risk_warning"))
                .alias("risk_warning"),
            ),
            source=DERIVED_TRADED_SOURCE,
            data_version="v1",
        )
        run_id = f"status-traded-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
        published = publish_staged(
            config,
            store,
            "trading_status",
            rows,
            run_id=run_id,
            metadata={
                "reason": "status_traded",
                "rows_added": pairs.height,
                "fund_rows_marked_not_st": funds.height,
                **counts,
                "input_revisions": report["input_revisions"],
            },
        )
        if published is None:
            raise RuntimeError("status_traded produced no revision")
        report.update(
            applied=True,
            revision=published["revision"],
            publication_audit=published["publication_audit"],
        )
        return report
