from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.config.resources import resources_for
from cnequity.datasets.trading_calendar.exchange_calendar import (
    CALENDAR_FORWARD_COVERAGE_WARN_DAYS,
    calendar_coverage_end,
    calendar_forward_coverage_days,
)
from cnequity.domain.datasets import PARTITION_COLS, curated_dataset_names, is_dataset_enabled
from cnequity.domain.holidays_cn import session_expr
from cnequity.i18n import N_
from cnequity.progress import step_scope
from cnequity.quality.adjustment_parity import adjustment_parity_findings
from cnequity.quality.authority_checks import run_authority_checks
from cnequity.quality.bar_finality import daily_bar_finality_findings
from cnequity.quality.cross_checks import (
    ADJ_RECON_LOOKBACK_DAYS,
    adj_factor_arbitration_findings,
    adj_factor_coverage_findings,
    adj_factor_reconciliation_findings,
    balance_sheet_identity_findings,
    corporate_action_classification_findings,
    daily_bars_arbitration_findings,
    daily_bars_calendar_findings,
    daily_bars_close_crosscheck_findings,
    financial_statement_peer_findings,
    index_constituents_peer_findings,
    instrument_listing_order_findings,
    share_structure_vendor_findings,
    st_label_crosscheck_findings,
    trading_calendar_horizon_findings,
    trading_calendar_official_findings,
    trading_status_bars_findings,
    undeclared_source_findings,
    universe_survivorship_findings,
    unrecorded_ex_event_findings,
    unstepped_corporate_action_findings,
    untraded_instrument_findings,
    valuation_bars_coverage_findings,
)
from cnequity.quality.dataset_checks import (
    FooterLedger,
    audit_curated_dataset,
    check_mixed_partition_granularity,
    check_partition_fragmentation,
)
from cnequity.quality.derived_checks import industry_index_findings, market_breadth_findings
from cnequity.quality.intraday_checks import minute_bars_findings
from cnequity.quality.macro_checks import macro_staleness_findings
from cnequity.quality.pit_checks import pit_announce_date_findings
from cnequity.quality.raw_replay import raw_replay_findings
from cnequity.quality.run_health import degraded_job_findings
from cnequity.quality.source_diff import run_source_diffs
from cnequity.quality.st_coverage import st_evidence_coverage_report
from cnequity.quality.tick_checks import trade_ticks_findings
from cnequity.quality.trading_status_coverage import trading_state_coverage_findings
from cnequity.quality.unit_checks import (
    daily_bars_turnover_defect_findings,
    daily_bars_unit_findings,
    valuation_ratio_unit_findings,
)
from cnequity.query.calendar import last_trading_day
from cnequity.query.parquet_scan import (
    has_dataset,
    scan_dataset,
)
from cnequity.query.universe import (
    coverage_end_date,
    coverage_start_date,
    st_coverage_start,
    trading_status_coverage_start,
)
from cnequity.storage.locator import logical_root
from equitylake_core.files import write_json_atomic
from equitylake_core.findings import checked_findings

logger = logging.getLogger(__name__)

# Sample missing/orphan dates surfaced in a coverage finding.
_INDEX_COVERAGE_SAMPLE = 8

# THS and TDX were both checked for these 399001.SZ dates; neither source
# publishes a bar. Keep the dates explicit so a newly missing session cannot
# be mistaken for the documented source limitation. The finding stays visible
# as ``info`` when every missing date is in this allow-list.
_KNOWN_INDEX_SOURCE_GAPS: dict[str, frozenset[date]] = {
    "399001.SZ": frozenset(
        date.fromisoformat(value)
        for value in (
            "1991-09-30",
            "1991-11-11",
            "1992-02-03",
            "1992-02-07",
            "1993-01-20",
            "1993-01-21",
            "1993-01-22",
            "1993-01-27",
            "1993-01-28",
            "1993-01-29",
            "1993-09-17",
            "1995-02-06",
            "1995-02-07",
            "1995-02-08",
            "1995-02-09",
            "1995-02-10",
            "1995-08-04",
            "1995-09-01",
        )
    ),
}


def _index_bars_coverage_findings(config: Config, trade_date: date) -> list[dict]:
    """index_bars vs trading_calendar within each symbol's covered span."""
    findings: list[dict] = []
    if not has_dataset(config, "trading_calendar") or not has_dataset(config, "index_bars"):
        return findings

    cal = (
        scan_dataset(
            config,
            "trading_calendar",
            partition_col="trade_date",
            end=trade_date,
            canonical="trading_calendar",
        )
        .filter(session_expr())
        .select("trade_date")
        .unique()
        .collect(engine="streaming")
    )
    trading_days = set(cal["trade_date"].to_list())
    if not trading_days:
        return findings

    ib = (
        scan_dataset(config, "index_bars", partition_col="trade_date", end=trade_date)
        .select("symbol", "trade_date")
        .unique()
        .collect(engine="streaming")
    )
    if ib.is_empty():
        return findings

    for sym in sorted(ib["symbol"].unique().to_list()):
        days = sorted(ib.filter(pl.col("symbol") == sym)["trade_date"].to_list())
        first, last = days[0], days[-1]
        have = set(days)
        expected = {d for d in trading_days if first <= d <= last}
        missing = sorted(expected - have)
        orphan = sorted(d for d in days if d not in trading_days)
        if not missing and not orphan:
            continue
        known_source_gaps = _KNOWN_INDEX_SOURCE_GAPS.get(sym, frozenset())
        known_missing = sorted(set(missing) & known_source_gaps)
        unexpected_missing = sorted(set(missing) - known_source_gaps)
        parts = []
        if unexpected_missing:
            parts.append(f"{len(unexpected_missing)} calendar trading day(s) with no bar")
        if known_missing:
            parts.append(f"{len(known_missing)} known source-limited trading day(s) with no bar")
        if orphan:
            parts.append(f"{len(orphan)} bar(s) on non-trading days")
        source_limited = bool(known_missing) and not unexpected_missing and not orphan
        findings.append(
            {
                "dataset": "index_bars",
                "symbol": sym,
                "severity": "info" if source_limited else "warning",
                "check": "index_bars_calendar_coverage",
                "message": (
                    f"{sym}: " + "; ".join(parts) + f" over {first.isoformat()}..{last.isoformat()}"
                ),
                "covered_days": len(have),
                "expected_days": len(expected),
                "missing_count": len(missing),
                "known_source_gap_count": len(known_missing),
                "unexpected_missing_count": len(unexpected_missing),
                "source_limited": source_limited,
                "orphan_count": len(orphan),
                "missing_sample": [d.isoformat() for d in missing[:_INDEX_COVERAGE_SAMPLE]],
                "orphan_sample": [d.isoformat() for d in orphan[:_INDEX_COVERAGE_SAMPLE]],
            }
        )
    return findings


def _unregistered_curated_dirs(config: Config) -> list[dict]:
    """Directories under ``curated/`` that no dataset in the registry owns.

    Manual surgery leaves things like ``corporate_actions.bak.20260709T122646Z``
    sitting next to the real dataset. Every engine path is keyed by dataset name
    so nothing reads them — which is exactly the problem: they are invisible to
    audit, they double the layer's apparent size, and a downstream consumer
    scanning ``curated/**/*.parquet`` rather than one dataset at a time silently
    reads a stale copy alongside the live one. Backups belong in ``backups/``.
    """
    root = config.curated_root
    if not root.exists():
        return []
    known = curated_dataset_names()
    stray = sorted(d.name for d in root.iterdir() if d.is_dir() and d.name not in known)
    if not stray:
        return []
    return [
        {
            "dataset": "curated",
            "severity": "warning",
            "check": "unregistered_curated_dir",
            "message": (
                f"{len(stray)} directory(ies) under curated/ belong to no registered "
                f"dataset ({', '.join(stray[:5])}"
                + (f", +{len(stray) - 5} more" if len(stray) > 5 else "")
                + ") — leftover backups or renamed datasets; move them out of "
                "curated/ so whole-layer scans cannot pick them up"
            ),
            "stray_count": len(stray),
            "stray_dirs": stray[:20],
        }
    ]


def _stale_dataset_names(config: Config, trade_date: date) -> set[str]:
    """Datasets already behind, judged exactly as `cne status --datasets` judges.

    A dataset the config took out of its schedule counts too: its last
    partition stops part-way through a period for good, which is not a shrink
    (2026-10-31: sector_fund_flow, removed on 09-21, warned on its September).

    Only the watermarked, enabled, owed datasets with published rows are
    looked at, and only for the one date their freshness is judged by; the
    full ``list_datasets`` inventory cost the audit 18 s for this.

    Best effort: a dataset too young or too damaged to answer must not stop
    the audit, so an unreadable one is "not known to be stale" rather than an
    exception.
    """
    from cnequity.domain.datasets import DATASETS, is_dataset_enabled, removed_from_schedule
    from cnequity.quality.freshness import freshness_owed, is_stale
    from cnequity.quality.planned_coverage import last_answered_days
    from cnequity.query.reader import freshness_date

    anchor = last_trading_day(config, trade_date)
    try:
        answered = last_answered_days(config)
    except (OSError, ValueError):
        answered = {}
    out: set[str] = set()
    for name, spec in DATASETS.items():
        if not spec.watermark or not is_dataset_enabled(name, config):
            continue
        try:
            if not has_dataset(config, name):
                continue
            if removed_from_schedule(config, name):
                out.add(name)
                continue
            # Not owed a daily update: never stale, whatever its date says.
            if not freshness_owed(config, name):
                continue
            mark = freshness_date(config, name)
            if mark is not None and is_stale(name, mark, anchor, config, answered=answered):
                out.add(name)
        except Exception:  # noqa: BLE001 — freshness is an input here, not the subject
            logger.debug("freshness of %s unavailable to the audit", name, exc_info=True)
    return out


def _collect_lake_findings(
    config: Config,
    trade_date: date,
    context: dict | None = None,
    *,
    full: bool = False,
    offline: bool = False,
    scope: Mapping[str, frozenset[str] | None] | None = None,
) -> list[dict]:
    """All quality findings for the current curated lake (run-independent).

    ``full`` is reserved for the explicit lake-health path. It makes the
    per-dataset structural/schema checks cover every historical Parquet file;
    ordinary run findings continue to inspect only the active partition.

    ``scope`` limits the per-dataset structural checks to the named datasets,
    each optionally to a set of partitions (``None`` = the whole dataset).
    A publication candidate leaves every other dataset byte-identical, so
    their structural findings could only cancel out. Cross-dataset checks
    always run.
    """
    from equitylake_core.catalog import pinned_snapshots

    # Every check asks the catalog for its latest snapshot, thousands of times
    # per audit, only to confirm nothing moved (about 2.5 ms each). Pinned, the
    # whole audit also judges one consistent snapshot.
    with pinned_snapshots():
        return _lake_findings(config, trade_date, context, full=full, offline=offline, scope=scope)


def _lake_findings(
    config: Config,
    trade_date: date,
    context: dict | None,
    *,
    full: bool,
    offline: bool,
    scope: Mapping[str, frozenset[str] | None] | None,
) -> list[dict]:
    findings: list[dict] = []
    context = context or {}

    for skip in context.get("compact_skipped_datasets") or []:
        incomplete = skip.get(
            "incomplete_batches",
            skip.get("failed_batches", 0),
        )
        findings.append(
            {
                "dataset": skip["dataset"],
                "severity": "warning",
                "check": "compact_skipped",
                "message": (
                    f"{incomplete} incomplete batch(es) in run; "
                    "staging not merged and watermark not advanced"
                ),
                "incomplete_batches": incomplete,
            }
        )

    for extra in context.get("audit_findings") or []:
        findings.append(extra)

    # Structural checks must run before any cross-dataset scan. A corrupt
    # Parquet file otherwise fails during the first lazy collect and prevents
    # the audit from identifying the file that caused the failure. Once a
    # dataset has an unreadable file, skip scans that could consume it and say
    # so explicitly in the report.
    invalid_datasets: set[str] = set()
    stale_datasets = _stale_dataset_names(config, trade_date)
    # A demo lake is a handful of symbols and two or three datasets by
    # construction. Auditing it against the whole registry produced 32 errors
    # for a lake that had done exactly what it promised, so a new user's first
    # health check read as a broken install. Judge what this lake holds.
    demo_lake = getattr(config, "lake_profile", None) in {"demo", "sample"}
    # The full audit reads every footer anyway; a per-run audit reads only the
    # footers that changed since one last read cleanly.
    footers = (
        None if full else FooterLedger(config.meta_root / "quality" / "readable-footers.parquet")
    )
    for ds, pcol in PARTITION_COLS.items():
        if scope is not None and ds not in scope:
            continue
        # A folder still on disk counts: its rows are what the audit reports on.
        present = logical_root(config, ds).exists() or has_dataset(config, ds)
        if demo_lake and not present:
            continue
        # An opt-in capture that was never switched on has nothing to audit;
        # "no curated data" is its configured state, not a finding. One that
        # was switched off later still has history on disk, and that is audited.
        if not present and not is_dataset_enabled(ds, config):
            continue
        with step_scope(f"audit {ds}"):
            logger.debug("auditing dataset %s", ds)
            dataset_findings = audit_curated_dataset(
                config,
                ds,
                pcol,
                trade_date,
                full=full,
                stale=ds in stale_datasets,
                partitions=None if scope is None else scope[ds],
                resources=resources_for(config, "audit"),
                footers=footers,
            )
        findings.extend(dataset_findings)
        if any(
            f.get("check") == "schema_contract" and f.get("unreadable_files", 0) > 0
            for f in dataset_findings
        ):
            invalid_datasets.add(ds)
        elif full:
            # Layout checks, not data checks: both walk the dataset's entire
            # directory tree, and neither can change between two daily runs
            # unless someone deliberately repartitions. Running them on every
            # trading day made the daily health gate open all 17k curated
            # Parquet files — the single largest cost in the pipeline — to
            # re-confirm a layout nobody touched. They belong to the weekly
            # whole-lake sweep, which is also when a repartition would be
            # reviewed.
            mixed = check_mixed_partition_granularity(config, ds, pcol)
            if mixed is not None:
                findings.append(mixed)
            # A demo or sample lake holds a handful of symbols, so near-empty
            # day partitions are by construction, not a layout problem.
            fragmented = None if demo_lake else check_partition_fragmentation(config, ds, pcol)
            if fragmented is not None:
                findings.append(fragmented)

    if footers is not None:
        try:
            footers.save()
        except OSError:
            # Losing the ledger costs the next audit its footer reads, nothing else.
            logger.warning("could not save the footer ledger", exc_info=True)
    findings.extend(_unregistered_curated_dirs(config))
    # Derived checks are independent of the curated cross-dataset scans. Keep
    # them visible even when a corrupt curated file forces those broader scans
    # to stop early.
    findings.extend(market_breadth_findings(config, trade_date, full=full))
    findings.extend(industry_index_findings(config, trade_date, full=full))
    if full:
        findings.extend(pit_announce_date_findings(config))
    if invalid_datasets:
        names = ", ".join(sorted(invalid_datasets))
        findings.append(
            {
                "dataset": "curated",
                "severity": "warning",
                "check": "quality_checks_skipped",
                "message": (
                    "Cross-dataset quality scans were skipped because these published "
                    f"datasets contain unreadable Parquet: {names}. "
                    "Repair or remove the reported files, then rerun the audit."
                ),
                "datasets": sorted(invalid_datasets),
            }
        )
        return findings

    audit = _Audit(config, trade_date, context, full, scope, findings)
    for check in _CHECKS:
        if check.online and offline:
            continue
        if check.whole_lake and not (full and scope is None):
            continue
        if scope is not None and check.reads and check.reads.isdisjoint(scope):
            continue
        findings.extend(check.run(audit))
    return findings


def _calendar_forward_findings(config: Config, trade_date: date) -> list[dict]:
    """The trading calendar must be confirmed well past the audited day."""
    seed_end = calendar_coverage_end(config.meta_root)
    forward_days = calendar_forward_coverage_days(trade_date, seed_end)
    if forward_days >= CALENDAR_FORWARD_COVERAGE_WARN_DAYS:
        return []
    return [
        {
            "dataset": "trading_calendar",
            "severity": "warning",
            "check": "calendar_forward_coverage",
            "message": (
                f"trading calendar is confirmed through {seed_end.isoformat()}; "
                f"only {forward_days} day(s) forward from {trade_date.isoformat()}; "
                "SZSE has not published the next year yet, so extend holidays_cn.py "
                "with its official schedule before calendar goes stale"
            ),
            "seed_end": seed_end.isoformat(),
            "forward_days": forward_days,
            "warn_threshold_days": CALENDAR_FORWARD_COVERAGE_WARN_DAYS,
        },
    ]


def _st_coverage_findings(config: Config, trade_date: date, context: dict) -> list[dict]:
    """How far back ST and suspension evidence reaches, against the bars it must cover."""
    ts_start = trading_status_coverage_start(config)
    if ts_start is None:
        return []
    bars_start = coverage_start_date(config, "daily_bars")
    bars_end = coverage_end_date(config, "daily_bars") or last_trading_day(config, trade_date)
    observed_st_start = st_coverage_start(config)
    # The audit may run on a weekend or holiday. Evidence must cover the
    # actual bar window, not the wall-clock date when the audit runs;
    # otherwise a receipt through Friday remains falsely incomplete on
    # Saturday even though no Saturday bar can exist.
    evidence = st_evidence_coverage_report(config, bars_start, bars_end)
    if evidence["verified"]:
        message = (
            "trading_status has complete versioned ST/normal evidence for "
            f"{evidence['coverage_start']}..{evidence['coverage_end']}"
        )
    else:
        message = (
            "trading_status rows exist, but no complete current-scope ST evidence "
            f"receipt covers the bar window ({evidence['reason']})"
        )
        checkpoint_completed = evidence.get("checkpoint_completed_symbols")
        checkpoint_expected = evidence.get("checkpoint_expected_symbols")
        if checkpoint_completed is not None and checkpoint_expected is not None:
            message += (
                f"; ST evidence backfill checkpoint is in progress "
                f"({checkpoint_completed}/{checkpoint_expected} symbols)"
            )
        unsupported_symbols = int(evidence.get("unsupported_symbols", 0))
        if unsupported_symbols:
            exchange_counts = evidence.get("unsupported_exchange_counts") or {}
            exchange_detail = ", ".join(
                f"{exchange}={count}" for exchange, count in sorted(exchange_counts.items())
            )
            message += (
                f"; historical ST source does not cover {unsupported_symbols} "
                f"current symbol(s) ({exchange_detail or 'exchange unknown'})"
            )
    optional_for_init = bool(context.get("_init")) and not evidence["verified"]
    if optional_for_init:
        message = (
            "Historical ST evidence is an optional backfill outside init; "
            "use cne backfill trading_status for historical ST research. " + message
        )
    # Every supported symbol is covered and the rest sit on an exchange no
    # free historical ST source serves (359 BSE codes): nothing a run can
    # do, so it is a stated limit rather than a daily warning.
    source_limited_only = evidence.get("reason") == "unsupported_exchange_symbols"
    if source_limited_only and not evidence["verified"]:
        message += "; a Tushare Pro token can fill BSE history (`cne backfill trading_status`)"
    return [
        {
            "dataset": "trading_status",
            "severity": (
                "info"
                if evidence["verified"] or optional_for_init or source_limited_only
                else "warning"
            ),
            "check": "trading_status_coverage_start",
            "message": message,
            "coverage_start": ts_start.isoformat(),
            "st_coverage_start": observed_st_start.isoformat() if observed_st_start else None,
            "st_evidence_coverage_start": evidence.get("coverage_start"),
            "st_evidence_coverage_end": evidence.get("coverage_end"),
            "st_evidence_verified": evidence["verified"],
            "st_evidence_receipt_reason": evidence.get("reason"),
            "st_evidence_checkpoint_status": evidence.get("checkpoint_status"),
            "st_evidence_checkpoint_scope_start": evidence.get("checkpoint_scope_start"),
            "st_evidence_checkpoint_scope_end": evidence.get("checkpoint_scope_end"),
            "st_evidence_checkpoint_completed_symbols": evidence.get(
                "checkpoint_completed_symbols"
            ),
            "st_evidence_checkpoint_expected_symbols": evidence.get("checkpoint_expected_symbols"),
            "st_evidence_checkpoint_unresolved_symbols": evidence.get(
                "checkpoint_unresolved_symbols"
            ),
            "st_evidence_supported_symbols": evidence.get("supported_symbols"),
            "st_evidence_unsupported_symbols": evidence.get("unsupported_symbols", 0),
            "st_evidence_unsupported_exchange_counts": evidence.get(
                "unsupported_exchange_counts", {}
            ),
            "source_limited": bool(evidence.get("unsupported_symbols")),
            "daily_bars_start": bars_start.isoformat() if bars_start else None,
            "daily_bars_end": bars_end.isoformat() if bars_end else None,
        }
    ]


@dataclass(frozen=True)
class _Audit:
    """One audit in progress: what a check may need to know."""

    config: Config
    day: date
    context: dict
    full: bool
    scope: Mapping[str, frozenset[str] | None] | None
    #: What earlier checks found, for the one that must not repeat them.
    findings: list[dict]


@dataclass(frozen=True)
class _Check:
    """A cross-dataset check.

    *reads* names the datasets it judges. An audit scoped to a publication
    skips a check none of whose inputs is a candidate: it returns the same
    findings before and after, which only cancel out. A check that names none
    always runs.
    """

    run: Callable[[_Audit], list[dict]]
    reads: frozenset[str] = frozenset()
    #: Asks a vendor or an authority; skipped by an offline audit.
    online: bool = False
    #: Spans all history for the inventory only: explicit whole-lake audits.
    whole_lake: bool = False


def _check(run: Callable[[_Audit], list[dict]], *reads: str, **when: bool) -> _Check:
    return _Check(run, frozenset(reads), **when)


def _unrecorded_ex_events(a: _Audit) -> list[dict]:
    # The loud days the price-based check already named are not reported a
    # second time by this factor-based one.
    named = {
        (finding.get("symbol"), finding.get("trade_date"))
        for finding in a.findings
        if finding.get("check") == "missing_corporate_action"
    }
    return unrecorded_ex_event_findings(a.config, a.day, exclude=named)


def _tushare_peer(a: _Audit) -> list[dict]:
    # Optional peer: runs only with [sources.tushare] enabled and a token.
    from cnequity.quality.tushare_peer import run_tushare_peer_checks

    return run_tushare_peer_checks(a.config, a.day)


_FACTOR_INPUTS = ("adj_factors", "corporate_actions", "instruments", "trading_calendar")
_EX_EVENT_INPUTS = (*_FACTOR_INPUTS, "daily_bars", "share_structure")

#: The cross-dataset checks, in the order they run and report. A new check is
#: one line here. Online ones are also gated by their own source's switch, so
#: a lake without it (and every unit test) stays off the network.
_CHECKS: tuple[_Check, ...] = (
    _check(lambda a: _calendar_forward_findings(a.config, a.day)),
    _check(lambda a: _st_coverage_findings(a.config, a.day, a.context)),
    _check(lambda a: _index_bars_coverage_findings(a.config, a.day)),
    _check(lambda a: daily_bars_calendar_findings(a.config, a.day), "daily_bars"),
    _check(lambda a: daily_bar_finality_findings(a.config, a.day), "daily_bars"),
    _check(lambda a: trading_calendar_horizon_findings(a.config, a.day)),
    _check(lambda a: trading_calendar_official_findings(a.config)),
    _check(lambda a: daily_bars_unit_findings(a.config, a.day), "daily_bars"),
    _check(
        lambda a: daily_bars_turnover_defect_findings(a.config, a.day, full=a.full), "daily_bars"
    ),
    _check(
        lambda a: _optional_intraday_findings(a.config, a.day),
        "daily_bars",
        "minute_bars",
        "minute_bars_5m",
        "trade_ticks",
        "futures_bars",
        "futures_trading_params",
        "futures_contracts",
        "option_bars",
        "option_contracts",
    ),
    # About 12 quotes from Sina.
    _check(
        lambda a: daily_bars_close_crosscheck_findings(a.config, last_trading_day(a.config, a.day)),
        "daily_bars",
        online=True,
    ),
    _check(
        lambda a: valuation_bars_coverage_findings(a.config, a.day),
        "valuation_metrics",
        "daily_bars",
    ),
    _check(
        lambda a: adj_factor_reconciliation_findings(
            a.config, a.day, lookback_days=None if a.full else ADJ_RECON_LOOKBACK_DAYS
        ),
        *_EX_EVENT_INPUTS,
    ),
    _check(
        lambda a: adj_factor_coverage_findings(a.config, a.day),
        "adj_factors",
        "daily_bars",
        "instruments",
    ),
    _check(
        lambda a: universe_survivorship_findings(a.config, a.day),
        "daily_bars",
        "instruments",
        "delisting_events",
        "trading_status",
    ),
    _check(lambda a: instrument_listing_order_findings(a.config), "instruments"),
    _check(lambda a: untraded_instrument_findings(a.config, a.day), "daily_bars"),
    _check(
        lambda a: undeclared_source_findings(a.config, None if a.scope is None else set(a.scope))
    ),
    _check(lambda a: valuation_ratio_unit_findings(a.config, a.day), "valuation_metrics"),
    _check(lambda a: balance_sheet_identity_findings(a.config), "financial_statement_items"),
    _check(lambda a: share_structure_vendor_findings(a.config, a.day), "share_structure"),
    _check(lambda a: degraded_job_findings(a.config)),
    _check(lambda a: adj_factor_arbitration_findings(a.config), *_FACTOR_INPUTS),
    _check(_unrecorded_ex_events, *_EX_EVENT_INPUTS),
    _check(lambda a: unstepped_corporate_action_findings(a.config, a.day), *_FACTOR_INPUTS),
    _check(lambda a: daily_bars_arbitration_findings(a.config), "daily_bars"),
    _check(lambda a: financial_statement_peer_findings(a.config), "financial_statement_items"),
    _check(lambda a: index_constituents_peer_findings(a.config), "index_constituents"),
    # The SQL adjustment macros against load(), on a sample.
    _check(lambda a: adjustment_parity_findings(a.config, a.day), "daily_bars", "adj_factors"),
    # Re-parses the archived answers of recent days; reads no network.
    _check(
        lambda a: raw_replay_findings(a.config, a.day),
        "announcement_index",
        "margin_trading",
        "sector_members",
        "industry_members",
    ),
    _check(
        lambda a: corporate_action_classification_findings(
            a.config, a.day - timedelta(days=ADJ_RECON_LOOKBACK_DAYS), a.day
        ),
        "corporate_actions",
    ),
    _check(
        lambda a: st_label_crosscheck_findings(a.config, a.day), "trading_status", "instruments"
    ),
    _check(lambda a: trading_status_bars_findings(a.config, a.day), "trading_status", "daily_bars"),
    # Warnings only, while a scoped publication compares errors.
    _check(lambda a: trading_state_coverage_findings(a.config, a.day), whole_lake=True),
    _check(lambda a: macro_staleness_findings(a.config, a.day)),
    _check(lambda a: lost_cell_findings(a.config)),
    # The statistics bureau and the exchanges.
    _check(lambda a: run_authority_checks(a.config, a.day), online=True),
    _check(_tushare_peer, online=True),
)


LOST_CHECK = "planner_lost_cells"


def lost_cell_findings(config: Config) -> list[dict]:
    """One info line per dataset and reason for cells recorded as no longer to be had."""
    from cnequity.quality.planned_coverage import lost_ranges

    try:
        found = lost_ranges(config)
    except Exception:  # noqa: BLE001 — the ledger is an input here, not the subject
        logger.debug("lost cells unavailable to the audit", exc_info=True)
        return []
    findings = []
    for dataset, items in sorted(found.items()):
        for item in items:
            span = (
                item["first"]
                if item["first"] == item["last"]
                else f"{item['first']}..{item['last']}"
            )
            who = f" across {item['entities']} key(s)" if item["entities"] else ""
            findings.append(
                {
                    "dataset": dataset,
                    "severity": "info",
                    "check": LOST_CHECK,
                    "message": (
                        f"{dataset}: {item['cells']} cell(s) in {span}{who} are recorded as lost "
                        f"and not asked again: {item['reason'] or 'no reason recorded'}"
                    ),
                    "first": item["first"],
                    "last": item["last"],
                    "cells": item["cells"],
                    "reason": item["reason"],
                }
            )
    return findings


def _optional_intraday_findings(config: Config, trade_date: date) -> list[dict]:
    """Run quality checks only for optional intraday captures in use.

    Historical Parquet can outlive the configuration that created it. That is
    useful for manual inspection, but a disabled optional capture must not
    produce freshness or comparability findings in the routine lake audit.
    The lower-level check functions remain callable directly for that manual
    inspection path.
    """
    findings: list[dict] = []
    if any(is_dataset_enabled(dataset, config) for dataset in ("minute_bars", "minute_bars_5m")):
        findings.extend(minute_bars_findings(config, trade_date))
    if is_dataset_enabled("trade_ticks", config):
        findings.extend(trade_ticks_findings(config, trade_date))
    from cnequity.quality.derivative_checks import derivative_findings

    findings.extend(derivative_findings(config))
    return findings


def _finding_key(finding: Mapping) -> str:
    """The persisted JSON form, so equality matches what a reload would see."""
    return json.dumps(finding, sort_keys=True, ensure_ascii=False, default=str)


def recorded_step_findings(config: Config, run_id: str) -> list[dict]:
    """Retain run evidence separately from checks recomputed against the lake.

    Legacy reports did not distinguish the two; preserve their evidence on
    the first rewrite rather than silently discard an unclassified finding.
    """
    if not run_id or run_id in {".", ".."} or any(char in run_id for char in ("/", "\\", "\x00")):
        raise ValueError("invalid run_id")
    path = config.meta_root / "quality" / "findings" / f"{run_id}.json"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    findings = payload.get("step_findings", payload.get("findings", []))
    # Some steps used to name the check `code`; carry it under `check` so
    # a rewrite of an old report does not keep the unnamed finding.
    return [
        {**finding, "check": finding["code"]}
        if "check" not in finding and "code" in finding
        else finding
        for finding in findings
    ]


def _unique_findings(findings: list[dict]) -> list[dict]:
    return list({_finding_key(finding): finding for finding in findings}.values())


def persist_step_findings(
    config: Config, run_id: str, trade_date: date, findings: list[dict]
) -> None:
    """Write step findings where the audit file would be, without ``run_audit``.

    A step that raises never reaches ``run_audit``, so everything it learned
    died with the exception message. ``daily_bars`` was the expensive case: its
    interior-gap finding carries the missing symbols and sample keys, but only
    the one-line message survived the raise, leaving the operator to reverse
    engineer the cause out of a log file. A scheduled group that does not run
    ``audit`` at all lost every step finding the same way.

    Appends, skipping findings the file already holds, so a step that persisted
    its own findings and the run that persists them again record them once.

    Best effort by construction — losing the diagnostic must never replace the
    real failure with an I/O error.
    """
    if not findings:
        return
    try:
        out_dir = config.meta_root / "quality" / "findings"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{run_id}.json"
        existing: list[dict] = []
        if out_path.exists():
            with open(out_path, encoding="utf-8") as handle:
                existing = json.load(handle).get("findings", [])
        seen = {_finding_key(finding) for finding in existing}
        added: list[dict] = []
        for finding in findings:
            key = _finding_key(finding)
            if key not in seen:
                seen.add(key)
                added.append(finding)
        previous_steps = recorded_step_findings(config, run_id)
        steps = _unique_findings(previous_steps + findings)
        if not added and steps == previous_steps:
            return
        write_json_atomic(
            out_path,
            {
                "run_id": run_id,
                "trade_date": trade_date.isoformat(),
                "findings": existing + added,
                "step_findings": steps,
            },
            ensure_ascii=False,
            indent=2,
            default=str,
        )
    except Exception:  # noqa: BLE001 — diagnostics must not mask the failure
        logger.warning("could not persist step findings for run %s", run_id, exc_info=True)


def run_audit(config: Config, run_id: str, trade_date: date, context: dict | None = None) -> int:
    steps = _unique_findings(
        recorded_step_findings(config, run_id) + ((context or {}).get("audit_findings") or [])
    )
    related: list[dict] = []
    for other_run in (context or {}).get("related_run_ids") or []:
        if other_run != run_id:
            related.extend(
                {**finding, "origin_run_id": other_run}
                for finding in recorded_step_findings(config, other_run)
            )
    findings = _profile_adjusted_findings(
        config,
        _collect_lake_findings(config, trade_date, context),
    )
    # Keep the dedicated source-diff artifact, but also include its findings in
    # the per-run audit file. Otherwise callers reading one run's findings (and
    # not the second directory) can mistake "audit completed" for "sources
    # agreed".
    findings.extend(run_source_diffs(config, run_id, trade_date))
    findings = checked_findings(
        _unique_findings(findings + _profile_adjusted_findings(config, steps + related))
    )

    out_dir = config.meta_root / "quality" / "findings"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{run_id}.json"
    write_json_atomic(
        out_path,
        {
            "run_id": run_id,
            "trade_date": trade_date.isoformat(),
            "findings": findings,
            "step_findings": steps,
            "related_run_ids": (context or {}).get("related_run_ids") or [],
        },
        ensure_ascii=False,
        indent=2,
        default=str,
    )

    by_severity: dict[str, int] = {}
    for item in findings:
        key = str(item.get("severity", "info"))
        by_severity[key] = by_severity.get(key, 0) + 1
    if context is not None:
        # The step needs severities, not just a count, to decide whether this
        # run should have been allowed to publish. The caller already owns
        # this dict; returning a richer type would break every other caller.
        context["audit_by_severity"] = by_severity
        # The CLI gates on this and has to be able to say *what* failed; a bare
        # count sends the operator back to the findings file.
        context["audit_error_findings"] = [
            item for item in findings if str(item.get("severity")) == "error"
        ]
        context["audit_profile_expected_findings"] = sum(
            bool(item.get("expected_for_profile")) for item in findings
        )

    return len(findings)


def _profile_adjusted_findings(config: Config, findings: list[dict]) -> list[dict]:
    """Keep sample-lake synthetic rows visible without declaring setup broken."""
    from cnequity.quality.factor_policy import advisory_factor_findings

    findings = advisory_factor_findings(findings)
    if getattr(config, "lake_profile", None) != "sample":
        return findings
    adjusted: list[dict] = []
    for finding in findings:
        expected_mock = finding.get("check") == "mock_source"
        if finding.get("check") == "unregistered_source":
            sources = finding.get("sources") or {}
            expected_mock = bool(sources) and set(sources) == {"mock"}
        if not expected_mock:
            adjusted.append(finding)
            continue
        item = dict(finding)
        item["severity"] = "info"
        item["expected_for_profile"] = True
        item["message"] = (
            f"{item.get('message', '')} This is expected for profile=sample and must never "
            "be used for research."
        )
        adjusted.append(item)
    return adjusted


def _all_a_st_evidence_summary(findings: list[dict]) -> dict | None:
    """Extract the all-A ST evidence baseline from the lake audit findings.

    ``lake_health`` may validate a narrower research universe, but the
    operational trading-status audit intentionally remains all-A. Persisting
    this baseline beside the selected research contract prevents a scoped
    READY result from hiding an unresolved BJ source limitation.
    """
    finding = next(
        (item for item in findings if item.get("check") == "trading_status_coverage_start"),
        None,
    )
    if finding is None:
        return None
    return {
        "verified": bool(finding.get("st_evidence_verified")),
        "coverage_start": finding.get("st_evidence_coverage_start"),
        "coverage_end": finding.get("st_evidence_coverage_end"),
        "supported_symbols": finding.get("st_evidence_supported_symbols"),
        "unsupported_symbols": finding.get("st_evidence_unsupported_symbols", 0),
        "unsupported_exchange_counts": finding.get("st_evidence_unsupported_exchange_counts", {}),
        "reason": finding.get("st_evidence_receipt_reason"),
    }


def lake_health(
    config: Config,
    trade_date: date,
    *,
    research_start: date | None = None,
    research_end: date | None = None,
    research_profile: str = "legacy_all_a",
) -> dict:
    """Lake health: findings + freshness → ``meta/quality/health-latest.json``.

    ``research_profile`` names the universe profile whose historical validity
    is judged; the default reproduces the pre-profile ``all_a`` checks.
    """
    from cnequity.domain.datasets import DATASETS, is_dataset_enabled
    from cnequity.quality.freshness import is_stale
    from cnequity.quality.gate import audit_verdict
    from cnequity.quality.historical_validity import historical_universe_validity
    from cnequity.quality.planned_coverage import last_answered_days
    from cnequity.query.reader import list_datasets

    anchor = last_trading_day(config, trade_date)
    # Health can be requested on a weekend/holiday. All data observations
    # (including source snapshots) must use the last actual session; the raw
    # calendar date is retained below for reporting only.
    logger.info(N_("Checking whole-lake quality for %s"), anchor)
    with step_scope("whole-lake quality checks"):
        findings = _profile_adjusted_findings(
            config,
            _collect_lake_findings(config, anchor, None, full=True),
        )
    # source_diff is local-only: it compares curated rows with the latest
    # already-captured backup snapshot. Running it here makes an explicit
    # health check authoritative even when no ingestion run happened today.
    with step_scope("audit source comparisons"):
        findings.extend(run_source_diffs(config, f"health-{anchor.isoformat()}", anchor))
    findings = checked_findings(findings)
    by_severity: dict[str, int] = {}
    for f in findings:
        sev = f.get("severity", "info")
        by_severity[sev] = by_severity.get(sev, 0) + 1

    with step_scope("audit dataset inventory"):
        catalog = list_datasets(config=config)
    stale: list[str] = []
    try:
        answered = last_answered_days(config)
    except (OSError, ValueError):
        answered = {}
    empty: list[str] = []
    expected_empty: list[str] = []
    for row in catalog.iter_rows(named=True):
        if not row["has_data"]:
            spec = DATASETS.get(row["dataset"])
            if spec is not None and spec.empty_severity == "info":
                expected_empty.append(row["dataset"])
            else:
                empty.append(row["dataset"])
            continue
        if (
            getattr(config, "lake_profile", None) == "sample"
            or not row["watermarked"]
            or not is_dataset_enabled(row["dataset"], config)
        ):
            continue
        mark = row["watermark"] or row["coverage_end"]
        if is_stale(row["dataset"], mark, anchor, config, answered=answered):
            stale.append(row["dataset"])

    historical_validity = historical_universe_validity(
        config,
        start=research_start,
        end=research_end,
        profile=research_profile,
    )
    all_a_st_evidence = _all_a_st_evidence_summary(findings)
    health = {
        "trade_date": trade_date.isoformat(),
        "last_trading_day": anchor.isoformat(),
        "findings_by_severity": by_severity,
        "error_findings": [f for f in findings if f.get("severity") == "error"],
        "warning_findings": [f for f in findings if f.get("severity") == "warning"],
        # Keep informational evidence in the persisted full-health snapshot
        # too.  It is intentionally separate from warnings so known source
        # limitations do not make an operationally healthy lake look broken,
        # but dropping the details would make the distinction undiscoverable.
        "info_findings": [f for f in findings if f.get("severity") == "info"],
        "stale_datasets": sorted(stale),
        "empty_datasets": sorted(empty),
        "expected_empty_datasets": sorted(expected_empty),
        # Research readiness is intentionally independent of operational
        # health. A fresh lake can still be unsafe for a long backtest, while a
        # stale optional dataset need not invalidate a closed historical study.
        "historical_universe_validity": historical_validity,
        "historical_universe": historical_validity.get("universe"),
        "historical_universe_profile": historical_validity.get("profile_name", research_profile),
        "historical_all_a_st_evidence": all_a_st_evidence,
        # The same verdict `cne audit` and `cne check` give (see `quality.gate`).
        "healthy": audit_verdict(findings).passed and not stale,
    }

    out_dir = config.meta_root / "quality"
    out_dir.mkdir(parents=True, exist_ok=True)
    write_json_atomic(
        out_dir / "health-latest.json",
        health,
        ensure_ascii=False,
        indent=2,
        default=str,
    )
    write_json_atomic(
        out_dir / "historical-validity-latest.json",
        historical_validity,
        ensure_ascii=False,
        indent=2,
        default=str,
    )
    return health
