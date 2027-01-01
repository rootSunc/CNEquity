"""This market's read scope: universe filtering and the NEEQ quote cut for the reader."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date
from functools import partial
from typing import cast

import polars as pl

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_by_primary_key
from cnequity.domain.datasets import DATASETS
from cnequity.domain.market_profile import (
    OTC_SCOPED_DATASETS,
    exchange_start,
    otc_candidate_expr,
    otc_quote_expr,
    otc_quote_sql,
)
from cnequity.domain.security_identifiers import drop_former_code_twins
from cnequity.domain.symbols import (
    CDR_PREFIXES,
    ETF_PREFIXES,
    EXCLUDED_PREFIXES,
    PREFIX_WHITELIST,
)
from cnequity.domain.trading_status import risk_warning_expr
from cnequity.domain.universe_profiles import (
    UniverseProfile,
    UniverseProfileError,
    resolve_universe_profile,
)
from cnequity.query.market import LakeRead
from cnequity.query.parquet_scan import (
    scan_dataset,
)
from cnequity.query.reader import DATE_COLUMNS, ReaderError
from cnequity.storage.read_context import ReadContext
from equitylake_core.market import Read, Scope, ScopedViews

logger = logging.getLogger(__name__)

# Statuses a tradable-universe query drops. ST no longer lives in `status`, so
# the risk-warning test is a separate predicate (`_excluded_status_expr`) that
# also understands the legacy encoding.
EXCLUDED_STATUSES = frozenset({"suspended", "delisted", "st", "*st"})


def _excluded_status_expr(columns) -> pl.Expr:
    """Rows a tradable universe must drop: halted, delisted or risk-warned."""
    return pl.col("status").is_in(list(EXCLUDED_STATUSES)) | risk_warning_expr(columns)


SUPPORTED_UNIVERSES = frozenset({"all_a", "all_a_sh_sz"})


class UniverseCoverageError(ValueError):
    """Raised when a strict universe query lacks required coverage."""


def _all_a_symbol_expr(symbol_col: str = "symbol", *, universe: str = "all_a") -> pl.Expr:
    if universe not in SUPPORTED_UNIVERSES:
        raise ValueError(
            f"unsupported universe: {universe!r} "
            f"(supported: {', '.join(sorted(SUPPORTED_UNIVERSES))})"
        )
    code = pl.col(symbol_col).str.split(".").list.first()
    exchange = pl.col(symbol_col).str.split(".").list.last()
    excluded = pl.lit(False)
    # 81–89 is a SH/SZ reservation; do not apply it to BJ (legacy 83xxxx).
    for prefix in EXCLUDED_PREFIXES:
        excluded = excluded | (exchange.is_in(["SH", "SZ"]) & code.str.starts_with(prefix))
    # CDRs (SH 689xxx) are depositary receipts, not common stock; they stay in
    # the lake but are not part of the all_a selection universe.
    for prefix in CDR_PREFIXES:
        excluded = excluded | ((exchange == "SH") & code.str.starts_with(prefix))
    # ETFs/LOFs stay in instruments + daily_bars for UI/quotes, but never enter
    # the all_a research universe (PREFIX_WHITELIST also omits them).
    for exch, prefixes in ETF_PREFIXES.items():
        for prefix in prefixes:
            excluded = excluded | ((exchange == exch) & code.str.starts_with(prefix))
    allowed = pl.lit(False)
    for exch, prefixes in PREFIX_WHITELIST.items():
        for prefix in prefixes:
            allowed = allowed | ((exchange == exch) & code.str.starts_with(prefix))
    if universe == "all_a_sh_sz":
        allowed = allowed & exchange.is_in(["SH", "SZ"])
    return (~excluded) & allowed


def _load_instruments(config: Config, read_context: ReadContext | None = None) -> pl.DataFrame:
    try:
        return dedupe_by_primary_key(
            scan_dataset(config, "instruments", context=read_context, hive=False).collect(),
            "instruments",
        )
    except FileNotFoundError:
        return pl.DataFrame()


def _date_bound(
    config: Config,
    dataset: str,
    date_col: str,
    *,
    latest: bool,
    read_context: ReadContext | None = None,
) -> date | None:
    """The earliest (or latest) *date_col* in the published rows of *dataset*.

    Walks the published file groups from the matching end and scans one group's
    window at a time, so the common answer reads one partition, from the catalog
    or a generation alike. A daily bar counts only when traded: an edge partition
    can hold nothing but zero-volume suspension placeholders.
    """
    from cnequity.storage.published import published

    found = published(config, dataset, read_context)
    if not found.groups:
        return None
    traded = (
        DATASETS[dataset].read.coverage_traded_only and date_col == DATASETS[dataset].query_date_col
    )
    pick = pl.col(date_col).max() if latest else pl.col(date_col).min()

    def scan(start: date | None = None, end: date | None = None) -> date | None:
        frame = scan_dataset(
            config,
            dataset,
            context=read_context,
            partition_col=DATASETS[dataset].partition_col,
            start=start,
            end=end,
            traded_only=traded,
        )
        return frame.select(pick).collect().item()

    bounded = DATASETS[dataset].partition_col == date_col and all(
        group.low is not None and group.high is not None for group in found.groups
    )
    if not bounded:
        return scan()
    if found.from_catalog and not traded:
        # Catalog statistics are the stored values themselves, not a period.
        return max(g.high for g in found.groups) if latest else min(g.low for g in found.groups)
    groups = sorted(found.groups, key=lambda group: group.high if latest else group.low)
    for group in reversed(groups) if latest else groups:
        value = scan(group.low, group.high)
        if value is not None:
            return value
    return None


def coverage_start_date(
    config: Config,
    dataset: str,
    *,
    date_col: str = "trade_date",
) -> date | None:
    """Earliest *date_col* present in published *dataset*, if any."""
    return _date_bound(config, dataset, date_col, latest=False)


def coverage_end_date(
    config: Config,
    dataset: str,
    *,
    date_col: str = "trade_date",
    read_context: ReadContext | None = None,
) -> date | None:
    """Latest *date_col* present in published *dataset*, if any.

    A partial current month or year never stands in for its last day: the bound
    is the date stored in the rows.
    """
    return _date_bound(config, dataset, date_col, latest=True, read_context=read_context)


def trading_status_coverage_start(config: Config) -> date | None:
    """First trade_date with curated trading_status rows."""
    return coverage_start_date(config, "trading_status")


def st_coverage_start(config: Config) -> date | None:
    """First trade_date with an ``st``/``*st`` label in trading_status.

    Suspension is reconstructed from bar gaps (whole history). This is only a
    descriptive positive-label boundary; strict historical research must use a
    complete versioned ST evidence receipt instead of this minimum date.
    """
    try:
        status = scan_dataset(
            config, "trading_status", partition_col="trade_date", canonical="trading_status"
        )
        return (
            status.filter(risk_warning_expr(status.collect_schema().names()))
            .select(pl.col("trade_date").min())
            .collect()
            .item()
        )
    except FileNotFoundError:
        return None


def _exchange_listing_expr() -> pl.Expr:
    """Listing date as the universe reads it: a Beijing security's exchange start.

    Its NEEQ over-the-counter quotes before that are not part of any universe.
    """
    return (
        pl.when(pl.col("symbol").str.ends_with(".BJ"))
        .then(exchange_start(pl.col("list_date")))
        .otherwise(pl.col("list_date"))
    )


def apply_universe_filter(
    df: pl.DataFrame,
    config: Config,
    *,
    universe: str,
    date_col: str = "trade_date",
    strict: bool = False,
    read_context: ReadContext | None = None,
) -> pl.DataFrame:
    """Filter bar-like frames to tradable universe rows per *date_col*.

    ``instruments`` list/delist rules always apply. A company held under both
    a former and its current code counts once, under the current one. ST/suspended removal via
    ``trading_status`` only affects dates with status rows; strict historical
    reads also require a complete ST evidence receipt.
    """
    if universe not in SUPPORTED_UNIVERSES:
        raise ValueError(
            f"unsupported universe: {universe!r} "
            f"(supported: {', '.join(sorted(SUPPORTED_UNIVERSES))})"
        )
    if date_col not in df.columns:
        raise ValueError(
            f"apply_universe_filter requires date column {date_col!r} for universe filtering"
        )
    if df.is_empty():
        if strict:
            raise UniverseCoverageError(
                f"{universe} universe cannot prove coverage because the requested daily_bars "
                "scope returned no rows"
            )
        return df

    instruments = _load_instruments(config, read_context)
    if instruments.is_empty():
        if strict:
            raise UniverseCoverageError(f"{universe} universe requires published instruments")
        return df

    # An existing instruments catalog with zero valid all-A symbols is a real
    # empty universe (for example an ETF/CDR-only fixture), so filtering first
    # and inner-joining enforces both membership and list/delist bounds in one pass.
    inst = instruments.filter(_all_a_symbol_expr(universe=universe)).select(
        "symbol", _exchange_listing_expr().alias("list_date"), "delist_date"
    )
    df = df.join(inst, on="symbol", how="inner")
    df = df.filter(
        (pl.col("list_date").is_null() | (pl.col("list_date") <= pl.col(date_col)))
        & (pl.col("delist_date").is_null() | (pl.col("delist_date") >= pl.col(date_col)))
    )
    # Before the status filter: a former code's own status rows are often
    # inferred from its sparser bars, and must not decide for the company.
    df = drop_former_code_twins(df, date_col=date_col)
    if df.is_empty():
        return df.drop(["list_date", "delist_date"], strict=False)

    # Status is partitioned by month but can span the whole research history.
    # The universe decision only needs the dates present in this bar query;
    # leaving the bounds unset would decode the full status lake for every
    # `load(..., universe=...)` call.
    status_start = df.get_column(date_col).min()
    status_end = df.get_column(date_col).max()

    try:
        status = scan_dataset(
            config,
            "trading_status",
            context=read_context,
            partition_col="trade_date",
            start=status_start,
            end=status_end,
            canonical="trading_status",
        )
    except FileNotFoundError:
        if strict:
            raise UniverseCoverageError(
                f"{universe} universe requires published trading_status"
            ) from None
        return df.drop(["list_date", "delist_date"], strict=False)

    if strict and not df.is_empty():
        requested = df.select(["symbol", date_col]).unique()
        covered = (
            status.select(["symbol", pl.col("trade_date").alias(date_col)])
            .unique()
            .collect(engine="streaming")
        )
        missing = requested.join(covered, on=["symbol", date_col], how="anti")
        if not missing.is_empty():
            missing_dates = sorted(missing[date_col].unique().to_list())
            missing_symbols = sorted(missing["symbol"].unique().to_list())
            raise UniverseCoverageError(
                f"{universe} universe trading_status missing {missing.height} "
                f"symbol-date row(s) across {len(missing_dates)} date(s), "
                f"first={missing_symbols[0]}@{missing_dates[0].isoformat()}"
            )

        # Presence of a trading_status row proves that a row was written, not
        # that an historical ST sweep checked the whole requested scope. A
        # strict all-A read must also have a versioned evidence receipt; this
        # is what prevents a backtest from silently treating an unobserved
        # historical symbol as normal. The receipt check is opt-in through
        # ``strict_universe`` because ordinary exploratory loads retain their
        # documented permissive semantics.
        from cnequity.quality.st_coverage import st_evidence_coverage_report

        evidence = st_evidence_coverage_report(
            config,
            start=requested[date_col].min(),
            end=requested[date_col].max(),
            symbols=sorted(requested["symbol"].drop_nulls().unique().to_list()),
            universe=universe,
            read_context=read_context,
        )
        if not evidence["verified"]:
            unsupported = int(evidence.get("unsupported_symbols", 0) or 0)
            if evidence.get("reason") == "unsupported_exchange_symbols":
                exchange_counts = evidence.get("unsupported_exchange_counts") or {}
                detail = ", ".join(
                    f"{exchange}={count}" for exchange, count in sorted(exchange_counts.items())
                )
                raise UniverseCoverageError(
                    f"{universe} universe requires historical ST evidence, but the requested "
                    f"scope contains {unsupported} symbol(s) on unsupported exchange(s) "
                    f"({detail or 'unknown'})"
                )
            raise UniverseCoverageError(
                f"{universe} universe requires a complete historical ST evidence receipt for "
                f"{requested[date_col].min().isoformat()}.."
                f"{requested[date_col].max().isoformat()} "
                f"({evidence.get('reason') or 'no_matching_complete_receipt'}). "
                "Current trading_status does not replace it. "
                "Next: `cne backfill trading_status`"
            )

    bad = (
        status.filter(
            (~pl.col("is_trading")) | _excluded_status_expr(status.collect_schema().names())
        )
        .select(["symbol", pl.col("trade_date").alias(date_col)])
        .collect()
    )
    if bad.is_empty():
        return df.drop(["list_date", "delist_date"], strict=False)

    df = df.join(bad, on=["symbol", date_col], how="anti")
    return df.drop(["list_date", "delist_date"], strict=False)


def _resolve_reader_scope(
    *,
    universe: str | None,
    profile: object | None,
    strict_universe: bool,
) -> tuple[str | None, UniverseProfile | None, bool]:
    """Resolve profile/universe compatibility arguments for one read.

    The old ``universe`` argument remains a permissive compatibility path.  A
    named profile is an explicit research contract and enables its strict
    evidence requirements automatically.
    """

    if universe == "all_a":
        raise ReaderError(
            "universe='all_a' was removed in 0.25.0; pass profile='legacy_all_a' for the "
            "same rows, or choose a versioned profile such as 'cn_a_sh_sz_research_v1' "
            "or 'cn_a_all_experimental_v1'"
        )
    if profile is not None:
        try:
            resolved = resolve_universe_profile(profile)
        except UniverseProfileError as exc:
            raise ReaderError(str(exc)) from exc
        if universe is not None and universe != resolved.legacy_universe:
            raise ReaderError(
                f"universe={universe!r} conflicts with profile={resolved.name!r} "
                f"(profile uses {resolved.legacy_universe!r})"
            )
        return resolved.legacy_universe, resolved, bool(strict_universe or resolved.strict_research)

    return universe, None, strict_universe


def _checks_delisting_coverage(profile: UniverseProfile | None) -> bool:
    return (
        profile is not None
        and profile.strict_research
        and any(
            requirement.startswith("historical_delisting_coverage")
            for requirement in profile.evidence_requirements
        )
    )


def _require_profile_delisting_evidence(
    config: Config,
    frame: pl.DataFrame,
    profile: UniverseProfile,
    read_context: ReadContext | None = None,
) -> None:
    """Fail closed when a strict profile cannot prove survivorship coverage."""
    if not _checks_delisting_coverage(profile) or frame.is_empty():
        return
    if "trade_date" not in frame.columns:
        return
    from cnequity.quality.delisted_coverage import delisted_coverage_report

    start = frame["trade_date"].min()
    end = frame["trade_date"].max()
    report = delisted_coverage_report(
        config,
        start,
        end,
        universe=profile.legacy_universe,
        read_context=read_context,
    )
    if not report.get("verified"):
        counts = report.get("counts") or {}
        unresolved = sum(
            int(counts.get(key, 0) or 0)
            for key in (
                "pending_probe",
                "missing_bars",
                "unknown_overlap",
                "terminal_mismatch",
                "missing_instrument",
                "invalid_delist_date",
                "recent_quarantined",
                "formal_unresolved",
            )
        )
        raise ReaderError(
            f"profile={profile.name!r} requires complete historical delisting evidence for "
            f"{start.isoformat()}..{end.isoformat()} (unresolved={unresolved})"
        )


def has_listing_dates(config: Config) -> bool:
    """Whether a committed ``instruments`` exists for the NEEQ cut to read.

    Without one the cut falls back to the select tier's opening date alone,
    and the read depends on nothing more than the dataset itself.
    """
    from cnequity.storage.read_context import revision_store

    return revision_store(config).revision_id("instruments") is not None


def _listing_dates(instruments: pl.DataFrame) -> pl.DataFrame:
    """``symbol`` and ``_list_date``, one row per symbol; empty without listing dates."""
    if instruments.is_empty() or "list_date" not in instruments.columns:
        return pl.DataFrame(schema={"symbol": pl.Utf8, "_list_date": pl.Date})
    return instruments.select("symbol", _list_date="list_date").unique("symbol")


def _without_otc(date_col: str, rows: pl.LazyFrame, read: Read) -> pl.LazyFrame:
    """The lazy form of :func:`_drop_otc_quotes`, for a read through the core."""
    listing = _listing_dates(read("instruments", missing_ok=True)).filter(otc_candidate_expr())
    early = otc_quote_expr(day=date_col, list_date="_list_date").fill_null(False)
    return (
        rows.join(listing.lazy(), on="symbol", how="left", maintain_order="left")
        .filter(~early)
        .drop("_list_date")
    )


def _drop_otc_quotes(
    df: pl.DataFrame, config: Config, read_context: ReadContext | None, date_col: str
) -> pl.DataFrame:
    """Leave out Beijing rows from before the security's exchange start."""
    # A pinned read carries instruments when the lake has a committed one;
    # otherwise the listing dates come from what the lake holds now.
    pinned = read_context if read_context and "instruments" in read_context.revisions else None
    listing = _listing_dates(_load_instruments(config, pinned))
    early = otc_quote_expr(day=date_col, list_date="_list_date").fill_null(False)
    # Only Beijing rows can be early, and most reads hold none: look at those
    # few rows first and leave the frame untouched when nothing is dropped.
    candidates = df.lazy().filter(otc_candidate_expr())
    drop = (
        candidates.join(listing.lazy(), on="symbol", how="left")
        .filter(early)
        .select("symbol", date_col)
        .collect()
    )
    if drop.is_empty():
        return df
    return df.join(drop, on=["symbol", date_col], how="anti", maintain_order="left")


class ExchangeReadScope:
    """This market's ``equitylake_core.market.ReadScope``.

    ``universe=`` and ``profile=`` select the A-share research universes
    (``domain.universe_profiles``); ``include_otc=False``, the default, leaves
    out Beijing securities' NEEQ quotes from before their exchange start.
    """

    def resolve(self, universe: str | None, profile: object | None, strict: bool) -> Scope | None:
        legacy, resolved, strict = _resolve_reader_scope(
            universe=universe, profile=profile, strict_universe=strict
        )
        if resolved is not None:
            return Scope(resolved.name, strict, (legacy, resolved))
        if legacy:
            return Scope(f"legacy_{legacy}", strict, (legacy, None))
        return None

    def inputs(
        self, dataset: str, scope: Scope | None, include_otc: bool, lake: LakeRead
    ) -> tuple[str, ...]:
        needed: list[str] = []
        if scope is not None:
            needed += ["instruments", "trading_status", "trading_calendar"]
            detail = cast("tuple[str | None, UniverseProfile | None]", scope.detail)
            if _checks_delisting_coverage(detail[1]):
                # The survivorship gate: its catalogue and the bars it checks.
                needed += ["daily_bars", "delisting_evidence"]
        if dataset in OTC_SCOPED_DATASETS and not include_otc and has_listing_dates(lake.config):
            # Which Beijing rows are NEEQ quotes is read from listing dates.
            needed.append("instruments")
        return tuple(dict.fromkeys(needed))

    def apply(
        self,
        rows: pl.DataFrame,
        dataset: str,
        scope: Scope | None,
        include_otc: bool,
        lake: LakeRead,
    ) -> pl.DataFrame:
        config, read_context = lake
        df = rows
        universe = scope.detail[0] if scope is not None else None
        strict_universe = scope.strict if scope is not None else False
        if not include_otc and dataset in OTC_SCOPED_DATASETS and not df.is_empty():
            df = _drop_otc_quotes(df, config, read_context, DATE_COLUMNS.get(dataset, "trade_date"))
        # Apply semantic scope before strict schema validation.  Live snapshots
        # legitimately contain retired, future-listed, and unavailable quote
        # rows; those rows are outside an ``all_a`` query and must not make a
        # scoped research read fail before the scope can remove them.
        if universe and DATASETS[dataset].read.universe_filter:
            df = apply_universe_filter(
                df,
                config,
                universe=universe,
                date_col=DATE_COLUMNS[dataset],
                strict=strict_universe,
                read_context=read_context,
            )
            price_cols = [col for col in ("open", "high", "low", "close") if col in df.columns]
            if price_cols and not df.is_empty():
                usable = pl.all_horizontal(pl.col(col) > 0 for col in price_cols)
                dropped = df.filter(~usable).height
                if dropped:
                    logger.warning(
                        "%s: dropped %d non-positive-price placeholder row(s) from universe=%s",
                        dataset,
                        dropped,
                        universe,
                    )
                    df = df.filter(usable)
        return df

    def verify(self, rows: pl.DataFrame, dataset: str, scope: Scope, lake: LakeRead) -> None:
        profile = scope.detail[1]
        if profile is not None:
            _require_profile_delisting_evidence(lake.config, rows, profile, lake.read_context)

    def default(self, dataset: str) -> Callable[[pl.LazyFrame, Read], pl.LazyFrame] | None:
        if dataset not in OTC_SCOPED_DATASETS:
            return None
        return partial(_without_otc, DATE_COLUMNS.get(dataset, "trade_date"))

    def views(self, dataset: str) -> ScopedViews | None:
        if dataset not in OTC_SCOPED_DATASETS:
            return None
        # The public view leaves out Beijing NEEQ quotes, as load() does.
        return ScopedViews(
            f"{dataset}_including_otc",
            ("instruments",),
            lambda columns: (_otc_view_sql(dataset, columns("instruments")),),
        )


def _otc_view_sql(name: str, instrument_columns: set[str]) -> str:
    # Without listing dates the cut is the select tier's opening alone, as in load().
    listing = (
        "SELECT symbol, MIN(list_date) AS list_date FROM instruments GROUP BY symbol"
        if {"symbol", "list_date"} <= instrument_columns
        else "SELECT NULL::VARCHAR AS symbol, NULL::DATE AS list_date WHERE FALSE"
    )
    date_col = DATASETS[name].date_col or DATASETS[name].partition_col or "trade_date"
    return f"""
            CREATE OR REPLACE VIEW {name} AS
            SELECT b.*
            FROM {name}_including_otc b
            LEFT JOIN ({listing}) i ON b.symbol = i.symbol
            WHERE NOT COALESCE({otc_quote_sql("b.symbol", f"b.{date_col}", "i.list_date")}, FALSE)
            """
