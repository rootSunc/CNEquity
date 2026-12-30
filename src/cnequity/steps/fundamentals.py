"""L3 fundamentals steps: valuation metrics, financial statement items."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterable, Iterator
from datetime import date, timedelta
from pathlib import Path

import httpx
import polars as pl

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports
from cnequity.datasets.eastmoney_windows import CHANGE_DATE, NOTICE_DATE
from cnequity.datasets.financial_statement_items.eastmoney_legacy import (
    STATEMENT_TYPES,
    fetch_financial_statement_items,
    valid_backfill_unit,
)
from cnequity.domain.canonical import dedupe_lazy_by_primary_key
from cnequity.domain.source_routes import require_source, source_enabled
from cnequity.domain.symbols import is_all_a_symbol, parse_symbol
from cnequity.orchestrator.outcomes import SourcePayloadError, SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.orchestrator.source_gaps import record_source_gap
from cnequity.progress import sweep_progress
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of, run_flags_of
from cnequity.sources.eastmoney_errors import EastMoneyDatacenterError
from cnequity.steps.common import (
    add_findings,
    instrument_metadata,
    load_bar_universe,
    load_symbols,
)
from cnequity.steps.http_common import run_incremental_fetched, verify_raw_archive, write_fetched
from cnequity.storage import StagingWriter
from equitylake_core.http_policy import SourceCoolingDown

logger = logging.getLogger(__name__)

fetch_share_structure = eastmoney_reports.reader("share_structure")
fetch_shareholder_counts = eastmoney_reports.reader("shareholder_counts")
fetch_valuation_metrics = eastmoney_reports.reader("valuation_metrics")

# EastMoney's valuation clist is a live snapshot only; history comes from baostock.
# Where a backfill starts when no --start is given; baostock itself goes back to
# the 1990s, for delisted names too, and an earlier --start is honoured.
_VALUATION_BACKFILL_START = date(2016, 1, 1)
# Checkpoint every N symbols so a mid-sweep kill still keeps prior chunks in
# curated (resume via ``_symbols_needing_backfill`` / float_mv fill ratio).
_VALUATION_BACKFILL_CHUNK = 50


def _validate_valuation_history_batch(
    df: pl.DataFrame,
    symbols: list[str],
    start: date,
    end: date,
) -> pl.DataFrame:
    """Reject history rows outside the request before they reach staging."""
    if df.is_empty():
        return df
    missing = [column for column in ("symbol", "trade_date") if column not in df.columns]
    if missing:
        raise SourcePayloadError(
            f"valuation_metrics: baostock history response is missing {missing}"
        )

    normalized = df.with_columns(
        pl.col("trade_date").cast(pl.Date, strict=False),
        pl.col("symbol").cast(pl.Utf8, strict=False),
    )
    dates = normalized.get_column("trade_date")
    invalid_dates = (
        dates.is_null() | (dates < start).fill_null(False) | (dates > end).fill_null(False)
    )
    if normalized.filter(invalid_dates).height:
        raise SourcePayloadError(
            f"valuation_metrics: baostock history returned row(s) outside "
            f"requested window {start.isoformat()}..{end.isoformat()}"
        )
    returned_symbols = normalized.get_column("symbol")
    if returned_symbols.null_count():
        raise SourcePayloadError("valuation_metrics: baostock history returned null symbol")
    unexpected = sorted(set(returned_symbols.to_list()) - set(symbols))
    if unexpected:
        raise SourcePayloadError(
            "valuation_metrics: baostock history returned unexpected symbol(s): "
            + ", ".join(unexpected[:5])
        )
    return normalized


def _datacenter_valuation(config: Config, start: date, end: date | None = None) -> pl.DataFrame:
    """The datacenter valuation report, with PB on the book value known that day."""
    return _pb_on_announced_equity(config, fetch_valuation_metrics(start, end, config=config))


def _pb_on_announced_equity(config: Config, df: pl.DataFrame) -> pl.DataFrame:
    """Undo the look-ahead in the datacenter's PB for sessions read back later.

    ``PB_MRQ`` of a past session divides by the newest report *period* that had
    ended by then, filed or not: asked in December, 2026-07-16 stands on the
    June equity published in August. PE and PS move on the filing day, and so
    does baostock's PB. Scaling by the equity used over the equity announced
    keeps the vendor's own definition; against baostock on five sessions
    (2019-2026) it lifts the PBs within 1% from 18-34% to 92-98%. A name with
    no report announced by that session gets no PB.
    """
    if df.is_empty() or not has_dataset(config, "financial_statement_items"):
        return df
    lf = scan_dataset(config, "financial_statement_items")
    schema_names = set(lf.collect_schema().names())
    cond = (
        (pl.col("item_code") == "total_parent_equity")
        & pl.col("announce_date").is_not_null()
        & pl.col("item_value").is_not_null()
        & pl.col("symbol").is_in(df.get_column("symbol").unique().to_list())
    )
    if "consolidation" in schema_names:
        cond = cond & (
            pl.col("consolidation").is_null() | (pl.col("consolidation") == "consolidated")
        )
    select_cols: list[str | pl.Expr] = [
        "symbol",
        pl.col("report_period").cast(pl.Utf8).alias("period"),
        pl.col("announce_date").cast(pl.Date),
        pl.col("item_value").alias("equity"),
    ]
    sort_by = ["announce_date"]
    sort_desc = [False]
    if "evidence" in schema_names:
        select_cols.append(pl.col("evidence").fill_null(0).alias("_evidence"))
        sort_by.append("_evidence")
        sort_desc.append(True)
    if "source" in schema_names:
        select_cols.append(pl.col("source").fill_null("").alias("_source"))
        sort_by.append("_source")
        sort_desc.append(False)
    equity = (
        lf.filter(cond)
        .select(select_cols)
        .collect()
        .sort(sort_by, descending=sort_desc)
        # A restated report keeps the day it first became public.
        .unique(["symbol", "period"], keep="first", maintain_order=True)
        .select("symbol", "period", "announce_date", "equity")
        .with_columns(
            pl.date(
                pl.col("period").str.slice(0, 4).cast(pl.Int32),
                pl.col("period").str.slice(5, 1).cast(pl.Int32) * 3,
                1,
            )
            .dt.month_end()
            .alias("ended")
        )
    )
    used = equity.sort("ended").select(
        "symbol", "ended", pl.col("equity").alias("_used"), pl.col("announce_date").alias("_filed")
    )
    # An older period filed late must not displace a newer one already public.
    known = (
        equity.sort("announce_date", "ended")
        .filter(pl.col("ended") == pl.col("ended").cum_max().over("symbol"))
        .select("symbol", "announce_date", pl.col("equity").alias("_known"))
    )
    ahead = pl.col("_filed") > pl.col("trade_date")
    ratio = pl.when(pl.col("_known") != 0).then(pl.col("_used") / pl.col("_known"))
    return (
        df.sort("trade_date")
        .join_asof(
            used, left_on="trade_date", right_on="ended", by="symbol", check_sortedness=False
        )
        .join_asof(
            known,
            left_on="trade_date",
            right_on="announce_date",
            by="symbol",
            check_sortedness=False,
        )
        .with_columns(pl.when(ahead).then(pl.col("pb") * ratio).otherwise(pl.col("pb")).alias("pb"))
        .select(df.columns)
    )


@register_step("valuation_metrics", group="capital", depends_on=["instruments"])
def step_valuation_metrics(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if backfill_of(config).active:
        return _backfill_valuation_metrics(config, trade_date, run_id)
    require_source(config, "eastmoney", dataset="valuation_metrics")
    # The EastMoney clist snapshot returns delisted / non-tradable names that
    # never have a price bar (audit: valuation_bars_orphan_symbol). Pin the daily
    # snapshot to the same universe daily_bars actually realises so PE/PB rows are
    # only written for symbols that trade.
    gap_fill = _fill_valuation_gaps(config, trade_date, run_id)
    result = run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "valuation_metrics",
        lambda d: _datacenter_valuation(config, d),
        source="eastmoney",
        allow_empty=False,
        universe=load_bar_universe(config),
    )
    if gap_fill:
        result["gap_fill"] = gap_fill
        filled = set(gap_fill.get("sessions", []))
        findings = (result.get("context_updates") or {}).get("audit_findings") or []
        kept = []
        for finding in findings:
            if finding.get("check") == "coverage_gap":
                left = [d for d in finding.get("gap_dates", []) if d not in filled]
                if not left:
                    continue
                finding = {**finding, "gap_dates": left}
            kept.append(finding)
        extra = gap_fill.get("finding")
        if extra:
            kept.append(extra)
        if kept:
            result.setdefault("context_updates", {})["audit_findings"] = kept
        elif "context_updates" in result:
            result["context_updates"].pop("audit_findings", None)
    return result


# A daily run fills at most this many missed sessions (~2 datacenter requests
# each); a longer outage is `cne repair valuation-outage`.
_VALUATION_GAP_FILL_SESSIONS = 30


def _fill_valuation_gaps(config: Config, trade_date: date, run_id: str) -> dict | None:
    """Stage datacenter valuation for sessions a past run missed.

    Valuation used to be a live snapshot: a session whose run failed was gone.
    datacenter's ``RPT_VALUEANALYSIS_DET`` is keyed by date, so the sessions
    between the last complete day and this one are read back automatically —
    only the (symbol, session) pairs that have a bar and no valuation row. A
    failure here never blocks the day's own fetch; it is reported instead.
    """
    from cnequity.quality.cross_checks import last_dense_valuation_date
    from cnequity.steps.common import list_trading_dates

    last = last_dense_valuation_date(config)
    if last is None or last >= trade_date - timedelta(days=1):
        return None
    sessions = [
        d
        for d in list_trading_dates(config, last + timedelta(days=1), trade_date)
        if d < trade_date
    ]
    if not sessions:
        return None
    sessions = sessions[-_VALUATION_GAP_FILL_SESSIONS:]
    universe = [s for s in load_symbols(config) if _is_all_a(s)]
    bar_universe = load_bar_universe(config)
    if bar_universe:
        universe = [s for s in universe if s in bar_universe]
    try:
        filled = _fill_em_outage_from_datacenter(
            config, run_id, universe, sessions[0], sessions[-1], {}
        )
    except Exception as exc:  # noqa: BLE001 — the day's own fetch must still run
        logger.warning(
            "valuation_metrics: gap fill %s..%s failed: %s", sessions[0], sessions[-1], exc
        )
        return {
            "sessions": [],
            "finding": {
                "dataset": "valuation_metrics",
                "severity": "warning",
                "check": "valuation_gap_fill_failed",
                "message": (
                    f"valuation_metrics: could not read back {len(sessions)} missed session(s) "
                    f"{sessions[0].isoformat()}..{sessions[-1].isoformat()} from datacenter: {exc}"
                ),
            },
        }
    logger.info(
        "valuation_metrics: filled %s row(s) for missed session(s) %s..%s from datacenter",
        filled.get("rows_written"),
        sessions[0],
        sessions[-1],
    )
    return {
        "sessions": [d.isoformat() for d in sessions],
        "rows_written": filled.get("rows_written", 0),
    }


#: ``RPT_VALUEANALYSIS_DET`` begins here (asked 2026-12-26: 2017 holds no row).
_DATACENTER_FROM = date(2018, 1, 2)
#: A window up to this long is read by session; baostock asks every symbol
#: however short the window is, about 14 hours for the whole market.
_BY_SESSION_DAYS = 45


def _read_by_session(config: Config, start: date, end: date) -> bool:
    """Whether the datacenter report answers [*start*, *end*] better than baostock."""
    return (
        source_enabled(config, "eastmoney")
        and start >= _DATACENTER_FROM
        and (end - start).days <= _BY_SESSION_DAYS
    )


def _valuation_history_end(config: Config, trade_date: date) -> date:
    """Last date baostock history may write — never the live EastMoney tip.

    Daily snapshots belong to EastMoney. Letting history sweeps use ``end=today``
    creates sparse tip partitions (only the symbols finished so far) that look
    like coverage and push the watermark forward. Cap at the last complete EM
    day; if none exists yet, stay one day behind the run date so a first-time
    backfill still fills history without inventing today's tip.
    """
    from cnequity.quality.cross_checks import last_complete_em_valuation_tip

    em_tip = last_complete_em_valuation_tip(config)
    if em_tip is not None:
        return min(trade_date, em_tip)
    # No complete EM tip yet — stay behind the watermark (or behind trade_date)
    # so history cannot invent the live tip day that EastMoney still owns.
    from cnequity.quality.verify import covered_through

    watermark = covered_through(config, "valuation_metrics")
    if watermark is not None:
        return min(trade_date, watermark - timedelta(days=1))
    return min(trade_date, trade_date - timedelta(days=1))


def _em_outage_window(
    config: Config, trade_date: date, start: date, requested_end: date | None
) -> tuple[date, date]:
    """The sessions an EastMoney outage left without a snapshot, bounded.

    Opt-in (``cne repair valuation-outage``). The ordinary
    cap keeps baostock history behind the last complete EastMoney day, which
    is right while EastMoney publishes and leaves an outage permanently empty
    when it does not (push2 failed every host from 2026-09-22). This lets
    baostock fill only what the outage lost: sessions after that last day and
    before the run day, which EastMoney still owns.
    """
    from cnequity.quality.cross_checks import last_complete_em_valuation_tip

    if requested_end is None:
        raise RuntimeError("the valuation outage repair needs an explicit --end")
    em_tip = last_complete_em_valuation_tip(config)
    if em_tip is None:
        raise RuntimeError(
            "the valuation outage repair needs a complete EastMoney day to anchor on; "
            "use the ordinary backfill for a lake without one"
        )
    return max(start, em_tip + timedelta(days=1)), min(
        requested_end, trade_date - timedelta(days=1)
    )


def _keys_in_window(
    config: Config,
    dataset: str,
    universe: list[str],
    start: date,
    end: date,
    *,
    other_than: str | None = None,
    drop_null_pe: bool = False,
) -> set[tuple[str, date]]:
    """(symbol, trade_date) keys *dataset* holds for *universe* in the window.

    *other_than* leaves out the rows of that source; *drop_null_pe* also leaves
    out rows whose ``pe_ttm`` is missing so ``--redo all`` can repair incomplete
    snapshots.
    """
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return set()
    lf = scan_dataset(config, dataset, partition_col="trade_date")
    cond = (
        pl.col("trade_date").cast(pl.Date).is_between(start, end)
        & pl.col("symbol").is_in(universe)
        & (pl.lit(True) if other_than is None else pl.col("source").ne_missing(other_than))
    )
    if drop_null_pe and "pe_ttm" in lf.collect_schema().names():
        cond = cond & pl.col("pe_ttm").is_not_null()
    keys = lf.filter(cond).select("symbol", pl.col("trade_date").cast(pl.Date)).unique().collect()
    return set(keys.iter_rows())


def _fill_em_outage_from_datacenter(
    config: Config,
    run_id: str,
    universe: list[str],
    start: date,
    end: date,
    purge_summary: dict,
) -> dict:
    """Fill the outage window from datacenter's copy of EastMoney's valuation.

    ``RPT_VALUEANALYSIS_DET`` is keyed by date and served by a host push2's bans
    do not reach, so the sessions push2 missed can be read back whole: every
    A-share including Beijing (which baostock never had), two requests a day.
    The first outage fill ran baostock instead — 14 hours, and 347 Beijing
    names it could never answer.

    Publishes whole sessions or nothing: every (symbol, session) that has a
    price bar in the window must come back with a valuation row, or the step
    fails and its staged rows are never compacted — a partial window is the
    sparse tip ``_valuation_history_end`` exists to prevent. Sessions the lake
    already holds a valuation row for, from any source, are left alone; with
    ``--redo all`` the rows this same report wrote are read again.
    """
    base = {
        "orphan_purge": purge_summary,
        "history_start": start.isoformat(),
        "history_end": end.isoformat(),
        "source": eastmoney_reports.VALUATION_SOURCE,
    }
    if end < start:
        return {"rows_read": 0, "rows_written": 0, "note": "empty outage window", **base}
    # Not `_symbols_needing_backfill`: that judges a symbol's whole baostock
    # history (market-cap density since 2016) and so re-fetched ~1,050 names
    # whose window was already complete. The outage question is per session.
    expected = _keys_in_window(config, "daily_bars", universe, start, end)
    redo = backfill_of(config).redo == "all"
    held = _keys_in_window(
        config,
        "valuation_metrics",
        universe,
        start,
        end,
        other_than=eastmoney_reports.VALUATION_SOURCE if redo else None,
        drop_null_pe=redo,
    )
    gaps = expected - held
    todo = sorted({symbol for symbol, _ in gaps})
    if not todo:
        return {"rows_read": 0, "rows_written": 0, "note": "all sessions already filled", **base}

    df = _datacenter_valuation(config, start, end)
    wanted = pl.DataFrame(
        sorted(gaps), schema={"symbol": pl.Utf8, "trade_date": pl.Date}, orient="row"
    )
    df = df.join(wanted, on=["symbol", "trade_date"], how="semi")
    expected = gaps
    got = set(df.select("symbol", "trade_date").iter_rows())
    missing = sorted(expected - got)
    if missing or df.is_empty():
        sample = ", ".join(f"{s}@{d.isoformat()}" for s, d in missing[:5])
        record_source_gap(
            "valuation_metrics",
            "valuation_metrics EastMoney-outage fill incomplete: datacenter lacks "
            f"{len(missing)} of {len(expected)} barred session(s) for {len(todo)} "
            f"symbol(s){f' (e.g. {sample})' if sample else ''}; retained rows require independent validation",
            dates={day for _, day in missing},
        )
    df = _validate_valuation_history_batch(df, todo, start, end)
    written = write_fetched(
        config,
        run_id,
        "valuation_metrics",
        df,
        source=eastmoney_reports.VALUATION_SOURCE,
        batch_id="datacenter-outage",
    )
    return {
        "rows_read": int(written.get("rows_read", 0)),
        "rows_written": int(written.get("rows_written", 0)),
        "symbols_todo": len(todo),
        **base,
    }


def _backfill_valuation_metrics(config: Config, trade_date: date, run_id: str) -> dict:
    """Historical PE/PB/PS + market cap from baostock over the requested window.

    Resumable: symbols that already have baostock rows *with* ``float_mv`` filled
    densely (≥80%) are skipped. Progress is written every
    ``_VALUATION_BACKFILL_CHUNK`` symbols so a mid-sweep kill still keeps prior
    chunks. Failures are surfaced as audit findings (fail-loud).

    Single-flight on ``baostock``: concurrent history jobs are what trip the
    free-tier IP blacklist. History ``end`` is capped so this path cannot invent
    a sparse tip past the last complete EastMoney day.
    """
    from equitylake_core.runs import RunLockError, run_lock

    try:
        with run_lock(config.meta_root, "baostock", blocking=False):
            return _backfill_valuation_metrics_locked(config, trade_date, run_id)
    except RunLockError as exc:
        return {
            "status": "warning",
            "rows_read": 0,
            "rows_written": 0,
            "note": "baostock lock held by another process; retry later",
            "context_updates": {
                "audit_findings": [
                    {
                        "dataset": "valuation_metrics",
                        "severity": "warning",
                        "check": "baostock_single_flight",
                        "message": str(exc),
                    }
                ]
            },
        }


def _backfill_valuation_metrics_locked(config: Config, trade_date: date, run_id: str) -> dict:
    from cnequity.datasets.valuation_metrics.baostock import fetch_valuation_history
    from cnequity.storage.repairs.valuation_orphans import purge_valuation_orphan_symbols

    # Drop leftover PE/PB for names that never have bars (pre-filter backfills).
    try:
        purge_summary = purge_valuation_orphan_symbols(config)
    except RuntimeError as exc:
        # The purge is hygiene and the universe filter below already keeps
        # orphans out; a blocked repair gate must not stop the backfill. The
        # audit keeps flagging the orphans until a purge publishes.
        logger.warning("valuation orphan purge not published: %s", exc)
        purge_summary = {"error": str(exc)}

    universe = [s for s in load_symbols(config) if _is_all_a(s)]
    # Only backfill symbols that actually have price bars: a delisted name still
    # sitting in the instruments list (e.g. 退市创兴) otherwise gets years of
    # baostock PE/PB with no bar to join against (audit: orphan symbol). Skip the
    # constraint on a bars-less lake so a first-time backfill still runs.
    bar_universe = load_bar_universe(config)
    if bar_universe:
        universe = [s for s in universe if s in bar_universe]
    history_end = _valuation_history_end(config, trade_date)
    history_start = backfill_of(config).start or _VALUATION_BACKFILL_START
    requested_end = backfill_of(config).end
    if run_flags_of(config).valuation_fill_em_outage:
        start, end = _em_outage_window(config, trade_date, history_start, requested_end)
        return _fill_em_outage_from_datacenter(config, run_id, universe, start, end, purge_summary)
    if requested_end is not None:
        last = min(requested_end, trade_date - timedelta(days=1))
        if history_start <= last and _read_by_session(config, history_start, last):
            return _fill_em_outage_from_datacenter(
                config, run_id, universe, history_start, last, purge_summary
            )
        history_end = min(history_end, requested_end)
    # baostock carries no Beijing names: every BJ query fails after its retries
    # (347 of them cost ~2 h of the 2026-09-26 outage fill, then failed the
    # sweep). They are not a gap this source can close, so they are not asked.
    from cnequity.domain.market_profile import served, unserved

    baostock_unserved = sorted(unserved("baostock", universe))
    universe = served("baostock", universe)
    if history_end < history_start:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "note": "history_end before backfill start; nothing to fetch",
            "history_start": history_start.isoformat(),
            "history_end": history_end.isoformat(),
            "orphan_purge": purge_summary,
        }
    todo = _symbols_needing_backfill(config, universe, start=history_start, end=history_end)
    if not todo:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "note": "all symbols already backfilled",
            "history_end": history_end.isoformat(),
            "orphan_purge": purge_summary,
        }

    from cnequity.domain.valuation import reconstruct_total_mv
    from cnequity.query.share_counts import load_share_counts

    # Year-end share counts miss intra-year changes; the lake's own share
    # history gives the count effective on each session where it has one.
    shares = load_share_counts(config, all_vintages=True)
    spans = _spans_to_ask(config, todo, history_start, history_end)
    shares_from = dict(
        shares.filter(pl.col("total_shares") > 0)
        .group_by("symbol")
        .agg(pl.col("change_date").min())
        .iter_rows()
    )
    # Those names get total_mv from the lake's share history; asking baostock
    # for year-end counts as well would only double the requests.
    shares_held = {
        symbol
        for symbol in todo
        if (first := shares_from.get(symbol)) is not None
        and first <= spans.get(symbol, (history_start, history_end))[0]
    }
    rows_read = 0
    rows_written = 0
    all_failed: list[str] = []
    aborted_reason: str | None = None
    report = sweep_progress(logger, "valuation_metrics baostock backfill", len(todo))
    for offset in range(0, len(todo), _VALUATION_BACKFILL_CHUNK):
        batch = todo[offset : offset + _VALUATION_BACKFILL_CHUNK]
        try:
            df, failed = fetch_valuation_history(
                batch,
                history_start,
                history_end,
                config=config,
                spans=spans,
                shares_held=shares_held,
            )
        except RuntimeError as exc:
            # Ban / login death mid-sweep: keep prior chunks, surface remainder.
            aborted_reason = str(exc)
            all_failed.extend(batch)
            all_failed.extend(todo[offset + len(batch) :])
            break
        all_failed.extend(failed)
        if not df.is_empty():
            df = _validate_valuation_history_batch(df, batch, history_start, history_end)
            df = reconstruct_total_mv(df, shares).drop("close", strict=False)
            # Unique part name per chunk — write_simple's default batch-0 would
            # overwrite prior chunks in the same run_id before compact.
            chunk = write_fetched(
                config,
                run_id,
                "valuation_metrics",
                df,
                source="baostock",
                batch_id=f"batch-{offset:05d}",
            )
            rows_read += int(chunk.get("rows_read", 0))
            rows_written += int(chunk.get("rows_written", 0))
        report(offset + len(batch))

    result: dict = {
        "rows_read": rows_read,
        "rows_written": rows_written,
        "orphan_purge": purge_summary,
        "symbols_todo": len(todo),
        "baostock_unserved": len(baostock_unserved),
        "history_start": history_start.isoformat(),
        "history_end": history_end.isoformat(),
    }
    if aborted_reason:
        result["aborted"] = aborted_reason
    if all_failed or aborted_reason:
        result["failed_symbols"] = len(set(all_failed))
        finding = {
            "dataset": "valuation_metrics",
            "severity": "warning",
            "check": "baostock_backfill_incomplete",
            "message": (
                f"baostock backfill incomplete"
                f"{f' ({aborted_reason})' if aborted_reason else ''}; "
                f"wrote {rows_written} rows through {history_end.isoformat()}. "
                "Re-run `cne backfill valuation_metrics` to resume."
            ),
        }
        result.setdefault("context_updates", {})["audit_findings"] = [finding]
    return result


# Require dense MV coverage before skipping a symbol — a single non-null day
# must not mark a decade of null float_mv/total_mv as "done".
_MV_FILL_DONE_RATIO = 0.80


def _valuation_gaps(
    config: Config, universe: list[str], start: date, end: date
) -> pl.DataFrame | None:
    """Per symbol, the traded sessions in the window and those with no valuation row.

    A row from any source counts as held. ``sparse`` says baostock's rows lack a
    market cap on too many of those sessions; suspended days are not judged,
    since without turnover baostock implies no float. ``None`` when the lake has
    no bars to compare with; a symbol that did not trade in the window is absent.
    """
    if not has_dataset(config, "daily_bars"):
        return None
    window = pl.col("trade_date").is_between(start, end) & pl.col("symbol").is_in(universe)
    key = ("symbol", pl.col("trade_date").cast(pl.Date))
    traded = scan_dataset(
        config, "daily_bars", partition_col="trade_date", start=start, end=end, traded_only=True
    )
    if not {"symbol", "trade_date"} <= set(traded.collect_schema().names()):
        return None
    sessions = traded.select(*key).filter(window).unique()
    if has_dataset(config, "valuation_metrics"):
        held = (
            dedupe_lazy_by_primary_key(
                scan_dataset(
                    config, "valuation_metrics", partition_col="trade_date", start=start, end=end
                ),
                "valuation_metrics",
            )
            .select(
                *key,
                pl.col("source").eq_missing("baostock").alias("held"),
                pl.any_horizontal(pl.col("float_mv", "total_mv").is_null()).alias("bare"),
            )
            .filter(window)
        )
        sessions = sessions.join(held, on=["symbol", "trade_date"], how="left")
    else:
        sessions = sessions.with_columns(
            pl.lit(None, dtype=pl.Boolean).alias("held"),
            pl.lit(None, dtype=pl.Boolean).alias("bare"),
        )
    # ``held`` is null without a row, else whether the row is baostock's own.
    missing = pl.col("trade_date").filter(pl.col("held").is_null())
    return (
        sessions.group_by("symbol")
        .agg(
            pl.col("trade_date").min().alias("first"),
            pl.col("trade_date").max().alias("last"),
            missing.min().alias("missing_from"),
            missing.max().alias("missing_to"),
            (
                (pl.col("held") & pl.col("bare")).sum()
                > (1 - _MV_FILL_DONE_RATIO) * pl.col("held").sum()
            ).alias("sparse"),
        )
        .collect()
    )


def _spans_to_ask(
    config: Config, symbols: list[str], start: date, end: date
) -> dict[str, tuple[date, date]]:
    """The part of the window each symbol is asked for.

    From its first to its last session without a valuation row, or its whole
    traded span when only the market cap is sparse. A name that delisted in
    2004 is then not asked for the years since, one request each.
    """
    gaps = _valuation_gaps(config, symbols, start, end)
    if gaps is None:
        return {}
    return {
        row["symbol"]: (row["missing_from"] or row["first"], row["missing_to"] or row["last"])
        for row in gaps.iter_rows(named=True)
    }


def _symbols_needing_backfill(
    config: Config,
    universe: list[str],
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[str]:
    """Symbols missing baostock history, or with sparse market-cap fill.

    When ``end`` is supplied, a symbol is done only if every session it traded
    in the window has a valuation row. Judging by the newest stored day alone
    passed 230 delisted names whose rows started in 2016 as complete back to
    2001. A lake without bars falls back to that day and the listing span.
    """
    import polars as pl

    window_start = start or _VALUATION_BACKFILL_START
    gaps = _valuation_gaps(config, universe, window_start, end) if end is not None else None
    if gaps is not None:
        owed = set(gaps.filter(pl.col("missing_from").is_not_null() | pl.col("sparse"))["symbol"])
        return [symbol for symbol in universe if symbol in owed]
    expected_end: dict[str, date | None] | None = None
    if end is not None:
        expected_end = {symbol: end for symbol in universe}
        metadata = instrument_metadata(config)
        if not metadata.is_empty() and "symbol" in metadata.columns:
            for row in metadata.iter_rows(named=True):
                symbol = row.get("symbol")
                if symbol not in expected_end:
                    continue
                list_date = row.get("list_date")
                delist_date = row.get("delist_date")
                if list_date is not None and list_date > end:
                    expected_end[symbol] = None
                elif delist_date is not None and delist_date < window_start:
                    expected_end[symbol] = None
                elif delist_date is not None and delist_date < end:
                    expected_end[symbol] = delist_date

    if not has_dataset(config, "valuation_metrics"):
        return [
            symbol
            for symbol in universe
            if expected_end is None or expected_end[symbol] is not None
        ]
    stats = (
        dedupe_lazy_by_primary_key(
            scan_dataset(config, "valuation_metrics").filter(pl.col("source") == "baostock"),
            "valuation_metrics",
        )
        .group_by("symbol")
        .agg(
            pl.len().alias("n"),
            pl.col("float_mv").null_count().alias("float_nulls"),
            pl.col("total_mv").null_count().alias("total_nulls"),
            pl.col("trade_date").cast(pl.Date, strict=False).max().alias("latest_date"),
        )
        .collect()
    )
    # Done only when both market-cap fields are dense. K-data can succeed while
    # the separate Q4 total-share query fails; gating on float_mv alone would
    # then park total_mv nulls forever because the symbol would never resume.
    dense = stats.filter(
        (pl.col("n") > 0)
        & ((pl.col("n") - pl.col("float_nulls")) / pl.col("n") >= _MV_FILL_DONE_RATIO)
        & ((pl.col("n") - pl.col("total_nulls")) / pl.col("n") >= _MV_FILL_DONE_RATIO)
    )
    if expected_end is None:
        done = set(dense.get_column("symbol").to_list())
    else:
        done = {
            row["symbol"]
            for row in dense.iter_rows(named=True)
            if expected_end.get(row["symbol"]) is not None
            and row["latest_date"] is not None
            and row["latest_date"] >= expected_end[row["symbol"]]
        }
    return [
        symbol
        for symbol in universe
        if (expected_end is None or expected_end[symbol] is not None) and symbol not in done
    ]


def _is_all_a(symbol: str) -> bool:
    try:
        info = parse_symbol(symbol)
    except ValueError:
        return False
    return is_all_a_symbol(info.code, info.exchange)


def _resume_scope(dataset: str, symbols: list[str] | None = None) -> str:
    """Identity a published backfill unit must match to be skipped by a rerun.

    The schema version retires every unit fetched under an older contract, and
    the symbol scope keeps a scoped repair from standing in for the market.
    """
    from cnequity.domain.schemas import data_version_for

    scope = "symbols=" + ",".join(sorted(symbols)) if symbols else "market"
    return f"{data_version_for(dataset)}:{scope}"


def _reusable_units(config: Config, dataset: str, resume_scope: str) -> set[str]:
    """Units a recent backfill already published; none under ``--refetch``."""
    if backfill_of(config).refetch:
        return set()
    from cnequity.storage import resume_units

    return resume_units.published(config, dataset, resume_scope)


def _with_units(result: dict, marks: _StagedUnits) -> dict:
    """*result*, naming the units its run staged for compact to record."""
    named = marks.findings()
    if named:
        add_findings(result, *named)
    return result


def _fsi_unit_of(name: str, prefix: str) -> str | None:
    """The ``period|report`` unit a staged ``part-fsi-<period>-<report>-<uuid>`` file holds."""
    head = f"part-{prefix}"
    if not (name.startswith(head) and name.endswith(".parquet")):
        return None
    body = name[len(head) : -len(".parquet")].rsplit("-", 1)[0]
    period, _, report = body[:10], body[10:11], body[11:]
    if len(period) != 10 or not report:
        return None
    return f"{period}|{report}"


def _fsi_candidates(files: list[Path], prefix: str) -> Iterator[tuple[str, list[Path]]]:
    """Restrict retry checks to one period, preserving the original file order."""
    by_period: dict[str, list[Path]] = {}
    head = f"part-{prefix}"
    for path in files:
        if path.name.startswith(head):
            period = path.name[len(head) : len(head) + 10]
            by_period.setdefault(period, []).append(path)
    for paths in by_period.values():
        units = {unit for path in paths if (unit := _fsi_unit_of(path.name, prefix)) is not None}
        for unit in units:
            # Older reports can have overlapping names. Keep the full prefix check.
            start = head + unit.replace("|", "-", 1) + "-"
            yield unit, [path for path in paths if path.name.startswith(start)]


class _StagedUnits:
    """Where a backfill step notes the units it validated into staging.

    They are named in a finding, and compact records them in the lake once
    their rows are published (``storage.resume_units``).
    """

    def __init__(self, config: Config, dataset: str, run_id: str, scope: str | None):
        self.config, self.dataset, self.run_id, self.scope = config, dataset, run_id, scope
        self.units: set[str] = set()

    def mark(self, units: Iterable[str]) -> None:
        self.units |= set(units)

    def findings(self) -> list[dict]:
        if not (self.units and self.scope is not None):
            return []
        from cnequity.storage import resume_units

        return [resume_units.finding(self.dataset, self.units, self.scope)]


def _quarter_of(period: str) -> str:
    return f"{period[:4]}Q{(int(period[5:7]) - 1) // 3 + 1}"


def _lake_statement_types(config: Config, quarters: set[str]) -> dict[str, set[str]]:
    """Statement types the lake already holds for *quarters*."""

    if not quarters or not has_dataset(config, "financial_statement_items"):
        return {}
    frame = (
        scan_dataset(config, "financial_statement_items")
        .filter(pl.col("report_period").is_in(sorted(quarters)))
        .select("report_period", "statement_type")
        .unique()
        .collect()
    )
    types: dict[str, set[str]] = {}
    for period, statement_type in frame.iter_rows():
        if period is not None and statement_type is not None:
            types.setdefault(str(period), set()).add(str(statement_type))
    return types


def _expected_financial_periods(config: Config, trade_date: date) -> set[str]:
    from cnequity.datasets.financial_statement_items.eastmoney_legacy import _report_period_dates

    return {
        f"{period[:4]}Q{(int(period[5:7]) - 1) // 3 + 1}"
        for period in _report_period_dates(
            trade_date,
            start=backfill_of(config).start,
            end=backfill_of(config).end,
        )
    }


# On a peak disclosure day a report's rows can change while it is paged:
# 2026-10-30 LICO declared 5,577 rows and served 5,568, so the whole EastMoney
# route fell to the TDX backup, which lacks end_cash and the per-share items.
# Three later reads of the same window were complete; a short-count read is
# transient, so it is retried before the backup takes over.
_SHORT_READ_RETRIES = 2
_SHORT_READ_BACKOFF_SECONDS = 30.0


_SHORT_READS = (
    # The old datacenter reader's wording, still used by other datasets.
    "refusing truncated result",
    "more than declared",
    # The core's (sources/eastmoney_dc.following).
    "rows (expected",
    "more than the declared",
)


def _is_short_read(exc: EastMoneyDatacenterError) -> bool:
    return any(token in str(exc) for token in _SHORT_READS)


def _fetch_daily_financials(
    config: Config, trade_date: date, run_id: str, *, statements: bool = True
) -> pl.DataFrame:
    import time

    for attempt in range(_SHORT_READ_RETRIES + 1):
        try:
            return fetch_financial_statement_items(
                trade_date, backfill=False, config=config, run_id=run_id, statements=statements
            )
        except EastMoneyDatacenterError as exc:
            if attempt == _SHORT_READ_RETRIES or not _is_short_read(exc):
                raise
            logger.warning(
                "financial_statement_items: %s; retrying (%d/%d)",
                exc,
                attempt + 1,
                _SHORT_READ_RETRIES,
            )
            time.sleep(_SHORT_READ_BACKOFF_SECONDS * (attempt + 1))
    raise AssertionError("unreachable")


def _held_financials(config: Config, touched: pl.DataFrame) -> pl.DataFrame:
    """The lake's rows for the (symbol, report_period) pairs in *touched*."""
    from cnequity.query.parquet_scan import has_dataset, scan_dataset
    from cnequity.storage.read_context import ReadContext

    dataset = "financial_statement_items"
    context = ReadContext.capture(config, (dataset,), {})
    if touched.is_empty() or not has_dataset(config, dataset, context=context):
        return pl.DataFrame()
    periods = touched.get_column("report_period").unique().to_list()
    return (
        scan_dataset(config, dataset, context=context)
        .filter(pl.col("report_period").is_in(periods))
        .join(touched.lazy(), on=["symbol", "report_period"])
        .select(
            "symbol", "report_period", "statement_type", "item_code", "item_value", "announce_date"
        )
        .collect()
    )


def _listing_dates(config: Config) -> pl.DataFrame:
    """``symbol, list_date`` from the instruments on disk: no fact is visible before listing."""
    from cnequity.steps.common import instrument_metadata

    return instrument_metadata(config).select("symbol", "list_date").drop_nulls()


def _f10_backfill(config: Config, trade_date: date, run_id: str, *, authoritative: bool) -> dict:
    """Fill each report period from the F10 statements, one resumable unit a period.

    Only facts the lake lacks are written, all ``reconstructed`` (evidence 1)
    and never dated before listing; a value that differs from the lake's is
    counted and left to the daily runs. *authoritative* writes every item,
    otherwise only those the old path never had. A period that fails stays
    owed; a dead route or the shared cooldown stops the sweep.
    """
    from cnequity.datasets.eastmoney_windows import ShareholderCapture, ShareholderProgress
    from cnequity.datasets.financial_statement_items import f10
    from cnequity.domain.financial_items import LEGACY_KEYS
    from cnequity.sources.eastmoney_dc import RouteDown
    from cnequity.storage.raw_archive import begin_capture
    from cnequity.storage.repairs.statement_dates import known_filings

    dataset = "financial_statement_items"
    symbols = list(backfill_of(config).symbol_list() or [])
    scope = "symbols=" + ",".join(sorted(symbols)) if symbols else "market"
    resume_scope = f"{f10.DATA_VERSION}:f10-{'all' if authoritative else 'new'}:{scope}"
    published = (
        set()
        if backfill_of(config).redo == "all"
        else _reusable_units(config, dataset, resume_scope)
    )
    marks = _StagedUnits(config, dataset, run_id, resume_scope)
    staged = {
        path.name for path in StagingWriter(config.staging_root).list_run_files(dataset, run_id)
    }
    from cnequity.datasets.financial_statement_items.eastmoney_legacy import _report_period_dates
    from cnequity.sources.eastmoney_client import EastMoneyClient

    periods = _report_period_dates(
        trade_date, start=backfill_of(config).start, end=backfill_of(config).end
    )
    legacy = pl.DataFrame(sorted(LEGACY_KEYS), schema=["statement_type", "item_code"], orient="row")
    listed = _listing_dates(config)
    rows_read = rows_written = differing = reused = 0
    failures: list[tuple[str, str]] = []
    report = sweep_progress(
        logger, "financial_statement_items F10 periods", len(periods), every=1, unit="periods"
    )
    client = EastMoneyClient(config=config)
    try:
        for index, period in enumerate(periods, start=1):
            unit = f"f10:{period}"
            prefix = f"part-fsi10-{period}-"
            if unit in published or any(name.startswith(prefix) for name in staged):
                reused += 1
                report(index)
                continue
            capture = (
                ShareholderCapture(
                    dataset=dataset,
                    run_id=run_id,
                    source=f10.SOURCE,
                    request_scope=f"backfill-f10:{period}",
                    nonce=begin_capture(
                        config,
                        dataset,
                        run_id,
                        source=f10.SOURCE,
                        request_scope=f"backfill-f10:{period}",
                    ),
                )
                if config.should_archive_raw(dataset)
                else None
            )
            progress = ShareholderProgress()
            try:
                facts = f10.read_period(
                    date.fromisoformat(period),
                    symbols or None,
                    client=client,
                    config=config,
                    capture=capture,
                    progress=progress,
                )
            except (RouteDown, SourceCoolingDown) as exc:
                failures.append((unit, str(exc)))
                logger.warning(
                    "financial_statement_items F10 backfill stopped at %s: %s", period, exc
                )
                report(index)
                break
            except EastMoneyDatacenterError as exc:
                failures.append((unit, str(exc)))
                report(index)
                continue
            report(index)
            filings = known_filings(
                config,
                periods=facts.get_column("report_period").unique().to_list(),
                facts=facts,
            )
            if not authoritative:
                facts = facts.join(legacy, on=["statement_type", "item_code"], how="anti")
            touched = facts.select("symbol", "report_period").unique()
            held = _held_financials(config, touched)
            rows = f10.discover(
                facts,
                held,
                observed_on=trade_date,
                fresh_from=None,
                listed=listed,
                changes=False,
                filings=filings,
            )
            differing += f10.changed(facts, held)
            rows_read += facts.height
            incomplete = progress.failed_report is not None
            if incomplete:
                failures.append((unit, progress.failure or f"{progress.failed_report} incomplete"))
            if not rows.is_empty():
                chunk = write_fetched(
                    config,
                    run_id,
                    dataset,
                    rows,
                    source=f10.SOURCE,
                    batch_id=f"fsi10-{period}-{uuid.uuid4().hex}",
                    data_version=f10.DATA_VERSION,
                    raw_archive_evidence=(
                        verify_raw_archive(
                            config,
                            dataset,
                            run_id,
                            source=f10.SOURCE,
                            request_scope=capture.request_scope,
                        )
                        if capture is not None
                        else None
                    ),
                )
                rows_written += int(chunk.get("rows_written", 0))
            if not incomplete:
                marks.mark([unit])
    finally:
        client.close()
    result: dict = {
        "rows_read": rows_read,
        "rows_written": rows_written,
        "f10_periods": len(periods),
        "f10_periods_reused": reused,
    }
    findings = marks.findings()
    if failures:
        result["status"] = "degraded"
        result["batch_settled"] = True
        findings.append(
            {
                "dataset": dataset,
                "severity": "warning",
                "check": "f10_backfill_periods_failed",
                "message": (
                    f"F10 backfill left {len(failures)} period(s) owed: "
                    + "; ".join(f"{u}: {e[:120]}" for u, e in failures[:5])
                ),
                "units": [u for u, _ in failures],
            }
        )
    if differing:
        findings.append(
            {
                "dataset": dataset,
                "severity": "info",
                "check": "f10_backfill_left_differences",
                "message": (
                    f"{differing} F10 value(s) differ from the lake's and were left to the daily runs"
                ),
            }
        )
    if findings:
        result["context_updates"] = {"audit_findings": findings}
    return result


def _f10_daily(
    config: Config, trade_date: date, run_id: str, old_rows: pl.DataFrame, *, authoritative: bool
) -> dict:
    """Read the F10 statements updated in the daily window and write what they add.

    *authoritative* (``statements = "f10"``): F10 writes every statement item.
    Otherwise it writes only the items the old path never had, and reports how
    its values agree with *old_rows* and the lake on the 30 it does have.
    Raises what ended the read when nothing was read.
    """
    from cnequity.datasets.eastmoney_windows import ShareholderCapture, ShareholderProgress
    from cnequity.datasets.financial_statement_items import f10
    from cnequity.domain.datasets import DATASETS
    from cnequity.domain.financial_items import LEGACY_KEYS
    from cnequity.storage.raw_archive import begin_capture
    from cnequity.storage.repairs.statement_dates import known_filings

    dataset = "financial_statement_items"
    lookback = int(DATASETS[dataset].reconcile.reconciliation_lookback_days or 1)
    start = trade_date - timedelta(days=max(lookback - 1, 0))
    scope = f"daily-f10:{trade_date.isoformat()}"
    capture = (
        ShareholderCapture(
            dataset=dataset,
            run_id=run_id,
            source=f10.SOURCE,
            request_scope=scope,
            nonce=begin_capture(config, dataset, run_id, source=f10.SOURCE, request_scope=scope),
        )
        if config.should_archive_raw(dataset)
        else None
    )
    progress = ShareholderProgress()
    from cnequity.sources.eastmoney_client import EastMoneyClient

    client = EastMoneyClient(config=config)
    try:
        facts = f10.read_updated(
            start, trade_date, client=client, config=config, capture=capture, progress=progress
        )
    finally:
        client.close()
    findings: list[dict] = []
    if progress.failed_report is not None:
        findings.append(
            {
                "dataset": dataset,
                "severity": "warning",
                "check": "f10_statements_incomplete",
                "message": (
                    f"F10 statements stopped at {progress.failed_report}; the facts read "
                    f"before it are kept and the window is read again tomorrow: "
                    f"{progress.failure}"
                ),
            }
        )
    touched = facts.select("symbol", "report_period").unique()
    held = _held_financials(config, touched)
    listed = _listing_dates(config)
    filings = known_filings(
        config,
        periods=touched.get_column("report_period").unique().to_list(),
        facts=facts,
    )
    legacy = pl.DataFrame(sorted(LEGACY_KEYS), schema=["statement_type", "item_code"], orient="row")
    if not authoritative:
        comparable = (
            pl.concat([held, old_rows.select(held.columns)], how="vertical_relaxed")
            if not held.is_empty() and not old_rows.is_empty()
            else held
            if not held.is_empty()
            else old_rows
        )
        comparison = f10.compare_legacy(facts, comparable)
        findings.append(
            {
                "dataset": dataset,
                "severity": "info",
                "check": "f10_legacy_comparison",
                "message": (
                    f"F10 against the old path on the 30 legacy items: {comparison['same']} "
                    f"same, {comparison['different']} different, {comparison['f10_only']} "
                    f"only in F10, of {comparison['facts']}"
                ),
                **comparison,
            }
        )
        facts = facts.join(legacy, on=["statement_type", "item_code"], how="anti")
    rows = f10.discover(
        facts, held, observed_on=trade_date, fresh_from=start, listed=listed, filings=filings
    )
    result: dict = {"rows_read": facts.height, "rows_written": 0}
    if not rows.is_empty():
        result = write_fetched(
            config,
            run_id,
            dataset,
            rows,
            source=f10.SOURCE,
            batch_id=f"f10-{uuid.uuid4().hex}",
            data_version=f10.DATA_VERSION,
            raw_archive_evidence=(
                verify_raw_archive(config, dataset, run_id, source=f10.SOURCE, request_scope=scope)
                if capture is not None
                else None
            ),
        )
    if rows.height:
        kinds = rows.group_by("vintage_kind").len().iter_rows()
        result["f10_vintages"] = {kind: int(n) for kind, n in kinds}
    result["f10_findings"] = findings
    return result


def _daily_with_f10(
    config: Config, trade_date: date, run_id: str, df: pl.DataFrame, *, authoritative: bool
) -> dict:
    """Write the old path's daily rows, then what the F10 statements add.

    While the old path writes the statements (*authoritative* false), an F10
    failure costs only F10's own rows: it is reported and the window is read
    again tomorrow. Once F10 writes them, its failure falls back to 通达信 as
    an EastMoney failure always has.
    """
    from cnequity.sources.eastmoney_dc import RouteDown

    dataset = "financial_statement_items"
    result: dict = {"rows_read": 0, "rows_written": 0}
    if not df.is_empty():
        result = write_fetched(
            config,
            run_id,
            dataset,
            df,
            source="eastmoney",
            raw_archive_evidence=(
                verify_raw_archive(
                    config,
                    dataset,
                    run_id,
                    source="eastmoney",
                    request_scope=f"daily:{trade_date.isoformat()}",
                )
                if config.should_archive_raw(dataset)
                else None
            ),
        )
    try:
        added = _f10_daily(config, trade_date, run_id, df, authoritative=authoritative)
    except (EastMoneyDatacenterError, SourceCoolingDown, RouteDown, httpx.HTTPError) as exc:
        if authoritative:
            fallback = _financials_from_tdx_fin(config, run_id, trade_date, exc)
            fallback["rows_read"] = int(fallback.get("rows_read", 0)) + int(result["rows_read"])
            fallback["rows_written"] = int(fallback.get("rows_written", 0)) + int(
                result["rows_written"]
            )
            return fallback
        logger.warning("financial_statement_items: F10 statements unavailable: %s", exc)
        finding = {
            "dataset": dataset,
            "severity": "warning",
            "check": "f10_statements_unavailable",
            "message": f"F10 statements unavailable; read again tomorrow: {str(exc)[:300]}",
        }
        add_findings(result, finding)
        return result
    findings = added.pop("f10_findings")
    result["rows_read"] = int(result.get("rows_read", 0)) + int(added.get("rows_read", 0))
    result["rows_written"] = int(result.get("rows_written", 0)) + int(added.get("rows_written", 0))
    if "f10_vintages" in added:
        result["f10_vintages"] = added["f10_vintages"]
    if findings:
        add_findings(result, *findings)
    return result


def _merged(first: dict, second: dict) -> dict:
    """Two step results as one: rows summed, the worse status, every finding."""
    out = {**second, **first}
    for key in ("rows_read", "rows_written"):
        out[key] = int(first.get(key, 0)) + int(second.get(key, 0))
    rank = {None: 0, "warning": 1, "degraded": 2}
    status = max(first.get("status"), second.get("status"), key=lambda s: rank.get(s, 0))
    if status is None:
        out.pop("status", None)
    else:
        out["status"] = status
    if first.get("batch_settled") or second.get("batch_settled"):
        out["batch_settled"] = True
    findings = [
        *first.get("context_updates", {}).get("audit_findings", []),
        *second.get("context_updates", {}).get("audit_findings", []),
    ]
    updates = {**second.get("context_updates", {}), **first.get("context_updates", {})}
    if findings:
        updates["audit_findings"] = findings
    if updates:
        out["context_updates"] = updates
    return out


@register_step(
    "financial_statement_items",
    group="fundamentals",
    depends_on=["instruments"],
    optional_inputs=("earnings_disclosure_schedule",),
)
def step_financial_statement_items(
    config: Config, trade_date: date, run_id: str, context: dict
) -> dict:
    """The old path (daily with F10 alongside), and in a backfill the F10 periods after it."""
    f10_statements = config.financial_statements_source == "f10"
    result = _financial_statement_items(config, trade_date, run_id, statements=not f10_statements)
    if not backfill_of(config).active:
        return result
    return _merged(result, _f10_backfill(config, trade_date, run_id, authoritative=f10_statements))


def _financial_statement_items(
    config: Config, trade_date: date, run_id: str, *, statements: bool = True
) -> dict:
    # Quarterly data: daily runs pick up same-day announcements; backfill walks
    # every report period from 2001 (CLI --start/--end clips the walk;
    # NOTICE_DATE incremental cannot reach history).
    backfill = backfill_of(config).active
    try:
        require_source(config, "eastmoney", dataset="financial_statement_items")
    except SourceUnavailableError as disabled:
        if backfill:
            raise
        return _financials_from_tdx_fin(config, run_id, trade_date, disabled)
    archive_source = "eastmoney_backfill" if backfill else "eastmoney"
    archive_scope = f"{'backfill' if backfill else 'daily'}:{trade_date.isoformat()}"
    unit_prefix = "fsi-"
    staged_files = StagingWriter(config.staging_root).list_run_files(
        "financial_statement_items", run_id
    )
    # A unit this run staged is named by its file. Only the units still backed
    # by a readable, valid file can be skipped on retry.
    recoverable_units: set[str] = set()
    for unit, candidates in _fsi_candidates(staged_files, unit_prefix):
        period, report = unit.split("|", 1)
        for path in candidates:
            try:
                recovered = pl.read_parquet(path)
                if valid_backfill_unit(recovered, period, report):
                    recoverable_units.add(unit)
                    break
            except (OSError, pl.exceptions.PolarsError):
                continue
            except ValueError:
                # A report recorded by an older version and since dropped:
                # refetch rather than abort the retry.
                break
    failures: list[tuple[str, str]] = []
    unit_stage_used = bool(backfill and recoverable_units)
    # Units a recent run already published (an interrupted backfill's staging
    # is compacted by the next one) are skipped too; their rows are in the lake.
    resume_scope = _resume_scope("financial_statement_items", backfill_of(config).symbol_list())
    marks = _StagedUnits(config, "financial_statement_items", run_id, resume_scope)
    redo = backfill_of(config).redo
    published_units = (
        set()
        if redo == "all"
        else (
            _reusable_units(config, "financial_statement_items", resume_scope) - recoverable_units
            if backfill
            else set()
        )
    )

    def _stage_unit(unit: str, scope: str, rows: list[dict]) -> None:
        nonlocal unit_stage_used
        unit_stage_used = True
        if not rows:
            return
        period, report = unit.split("|", 1)
        frame = pl.DataFrame(rows).unique(
            subset=["symbol", "report_period", "statement_type", "item_code", "announce_date"],
            keep="last",
        )
        if not valid_backfill_unit(frame, period, report):
            raise RuntimeError(f"financial_statement_items: invalid report unit {unit}")
        evidence = (
            verify_raw_archive(
                config,
                "financial_statement_items",
                run_id,
                source=archive_source,
                request_scope=scope,
            )
            if config.should_archive_raw("financial_statement_items")
            else None
        )
        write_fetched(
            config,
            run_id,
            "financial_statement_items",
            frame,
            source=archive_source,
            batch_id=f"{unit_prefix}{period}-{report}-{uuid.uuid4().hex}",
            raw_archive_evidence=evidence,
        )
        marks.mark([unit])

    if backfill:
        from cnequity.storage.repairs.statement_dates import known_filings

        df = fetch_financial_statement_items(
            trade_date,
            backfill=True,
            config=config,
            run_id=run_id,
            on_unit=_stage_unit,
            skip_units=recoverable_units | published_units,
            failures=failures,
            filings={
                (symbol, period): day for symbol, period, day in known_filings(config).iter_rows()
            },
            statements=statements,
        )
        if unit_stage_used:
            frames = [
                pl.read_parquet(path)
                for path in StagingWriter(config.staging_root).list_run_files(
                    "financial_statement_items", run_id
                )
            ]
            df = pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()
    else:
        from cnequity.sources.eastmoney_dc import RouteDown

        try:
            df = _fetch_daily_financials(config, trade_date, run_id, statements=statements)
        except (EastMoneyDatacenterError, SourceCoolingDown, RouteDown, httpx.HTTPError) as exc:
            return _financials_from_tdx_fin(config, run_id, trade_date, exc)
        return _daily_with_f10(config, trade_date, run_id, df, authoritative=not statements)
    missing_periods: set[str] = set()
    missing_statement_types: dict[str, list[str]] = {}
    # Completeness is a whole-market claim: "every period the market reported
    # is present". Judging a scoped repair by it is a category error — five
    # delisted names do not file in all 36 periods, so a correct repair came
    # back `warning` with `missing_statement_periods: 36`, and that warning
    # then had compact skip the dataset and strand all 3,120 repaired rows.
    scoped = bool(backfill_of(config).symbol_list())
    if backfill and not scoped:
        expected = _expected_financial_periods(config, trade_date)
        observed = (
            set(df.get_column("report_period").drop_nulls().to_list())
            if not df.is_empty() and "report_period" in df.columns
            else set()
        )
        present_by_period: dict[str, set[str]] = {}
        if not df.is_empty() and {"report_period", "statement_type"}.issubset(df.columns):
            by_period = df.group_by("report_period").agg(
                pl.col("statement_type").drop_nulls().unique().alias("statement_types")
            )
            for row in by_period.iter_rows(named=True):
                present_by_period[str(row.get("report_period"))] = set(
                    row.get("statement_types") or []
                )
        # A skipped unit's rows were published by an earlier run, so judge its
        # period by what the lake holds rather than by this run's staging.
        skipped_quarters = {
            _quarter_of(unit.split("|", 1)[0]) for unit in published_units
        } & expected
        for period, types in _lake_statement_types(config, skipped_quarters).items():
            present_by_period.setdefault(period, set()).update(types)
            observed.add(period)
        missing_periods = expected - observed
        if present_by_period:
            for period, present in present_by_period.items():
                if period not in observed:
                    continue
                # Every statement type the adapter's reports produce; checking
                # only a subset let a missing income statement pass as a
                # complete period.
                missing = sorted((STATEMENT_TYPES if statements else {"indicator"}) - present)
                if missing:
                    missing_statement_types[str(period)] = missing

    findings: list[dict] = []
    if missing_periods:
        findings.append(
            {
                "dataset": "financial_statement_items",
                "severity": "warning",
                "check": "backfill_missing_report_periods",
                "message": (
                    f"financial statement items missing {len(missing_periods)} "
                    f"requested report period(s): {', '.join(sorted(missing_periods)[:8])}"
                ),
                "missing_periods": sorted(missing_periods),
            }
        )
    if missing_statement_types:
        findings.append(
            {
                "dataset": "financial_statement_items",
                "severity": "warning",
                "check": "backfill_missing_statement_types",
                "message": (
                    f"financial statement items have incomplete report families in "
                    f"{len(missing_statement_types)} report period(s)"
                ),
                "missing_statement_types": [
                    {"report_period": period, "missing": missing}
                    for period, missing in sorted(missing_statement_types.items())
                ],
            }
        )

    if backfill and findings:
        result: dict
        if df.is_empty():
            result = {"rows_read": 0, "rows_written": 0}
        elif unit_stage_used:
            result = {"rows_read": df.height, "rows_written": df.height}
        else:
            result = write_fetched(
                config,
                run_id,
                "financial_statement_items",
                df,
                source=archive_source,
                raw_archive_evidence=(
                    verify_raw_archive(
                        config,
                        "financial_statement_items",
                        run_id,
                        source=archive_source,
                        request_scope=archive_scope,
                    )
                    if config.should_archive_raw("financial_statement_items")
                    else None
                ),
            )
        result["status"] = "degraded" if unit_stage_used and not df.is_empty() else "warning"
        if result["status"] == "degraded":
            result["batch_settled"] = True
        if missing_periods:
            result["missing_periods"] = len(missing_periods)
        if missing_statement_types:
            result["missing_statement_periods"] = len(missing_statement_types)
        result["context_updates"] = {"audit_findings": [*findings, *marks.findings()]}
        return result
    if df.is_empty():
        return _with_units({"rows_read": 0, "rows_written": 0}, marks)
    if unit_stage_used:
        result = {"rows_read": df.height, "rows_written": df.height}
        if failures:
            result["status"] = "degraded"
            result["batch_settled"] = True
        return _with_units(result, marks)
    written = write_fetched(
        config,
        run_id,
        "financial_statement_items",
        df,
        source=archive_source,
        raw_archive_evidence=(
            verify_raw_archive(
                config,
                "financial_statement_items",
                run_id,
                source=archive_source,
                request_scope=archive_scope,
            )
            if config.should_archive_raw("financial_statement_items")
            else None
        ),
    )
    return _with_units(written, marks)


# --- shareholder structure ---------------------------------------------------
# All three are swept market-wide with a date filter, never per symbol: one
# quarter of 前十大流通股东 is ~55k rows, so a per-symbol sweep would be ~5,500
# requests against ~110 pages for the filtered one.
#
# All three are keyed by DATE, not report period, and that was worth getting
# wrong once to learn. 股本结构's END_DATE is the date the share count changed.
# 股东户数 is disclosed at 旬末/月末 as well as quarter-ends. Even the holder
# lists have 10,749 rows in 2025 Q3 dated to something other than 09-30. A
# quarter-end sweep returns a plausible-looking pile of rows for each of them
# and quietly omits the rest.
HISTORY_START = date(2001, 1, 1)

# Daily lookback. Generous on purpose: the cost is one filtered sweep of a few
# pages, and the failure it prevents — a disclosure landing while the daily job
# was broken for a week — is silent.
DAILY_LOOKBACK_DAYS = 30


def _quarter_windows(start: date, end: date) -> list[tuple[date, date]]:
    """Stable, bounded report-date slices for large paged shareholder sweeps."""
    windows: list[tuple[date, date]] = []
    for year in range(start.year, end.year + 1):
        for month in (1, 4, 7, 10):
            lower = date(year, month, 1)
            upper = (
                date(year + 1, 1, 1) - timedelta(days=1)
                if month == 10
                else date(year, month + 3, 1) - timedelta(days=1)
            )
            if max(start, lower) <= min(end, upper):
                windows.append((max(start, lower), min(end, upper)))
    return windows


def _year_windows(start: date, end: date) -> list[tuple[date, date]]:
    return [
        (max(start, date(y, 1, 1)), min(end, date(y, 12, 31)))
        for y in range(start.year, end.year + 1)
    ]


def _run_shareholder_step(
    config: Config,
    trade_date: date,
    run_id: str,
    dataset: str,
    fetch_fn,
    *,
    daily_by: str,
    daily_lookback_days: int,
) -> dict:
    """Persist complete date windows as they arrive and keep later failures scoped."""
    require_source(config, "eastmoney", dataset=dataset)

    symbols = backfill_of(config).symbol_list() if dataset == "share_structure" else None
    if backfill_of(config).active:
        start = backfill_of(config).start or HISTORY_START
        end = backfill_of(config).end or trade_date
        windows = (
            # A few named securities hold tens of changes in their whole
            # history: one window, not one request per year.
            [(start, end)]
            if symbols
            else _quarter_windows(start, end)
            if dataset == "top_holders"
            else _year_windows(start, end)
        )
        by = CHANGE_DATE
    else:
        windows = [(trade_date - timedelta(days=daily_lookback_days), trade_date)]
        by = daily_by

    rows_read = 0
    rows_written = 0
    empty_windows: list[tuple[date, date]] = []
    failures: list[tuple[str, str]] = []
    stopped = False
    # One failed window is owed and the sweep goes on; two in a row, or the
    # shared cooldown, mean the source is off and the rest are not asked.
    failed_in_row = 0
    report = sweep_progress(logger, f"{dataset} windows", len(windows), every=1, unit="windows")
    staged = StagingWriter(config.staging_root).list_run_files(dataset, run_id)
    # Windows a recent backfill already published are in the lake: an
    # interrupted sweep resumes after them instead of starting over.
    resume_scope = _resume_scope(dataset, symbols) if backfill_of(config).active else None
    published_units = (
        set()
        if backfill_of(config).redo == "all"
        else (_reusable_units(config, dataset, resume_scope) if resume_scope is not None else set())
    )
    marks = _StagedUnits(config, dataset, run_id, resume_scope)
    windows_reused = 0
    for index, (win_start, win_end) in enumerate(windows, start=1):
        unit = f"{by}:{win_start.isoformat()}:{win_end.isoformat()}"
        if symbols:
            # A targeted window is not evidence about the whole market's.
            unit += ":symbols=" + ",".join(sorted(symbols))
        if unit in published_units:
            windows_reused += 1
            report(index)
            continue
        if stopped:
            failures.append((unit, "earlier shareholder window failed"))
            report(index)
            continue
        # A failed paginated window has no completed batch file. Its archived
        # pages remain evidence, but cannot be spliced into a later dynamic
        # source snapshot and called complete.
        prefix = f"part-window-{win_start.isoformat()}-{win_end.isoformat()}-"
        previous = next((path for path in staged if path.name.startswith(prefix)), None)
        if previous is not None:
            try:
                recovered = pl.read_parquet(previous)
                window_column = (
                    "record_date"
                    if dataset == "top_holders"
                    else "announce_date"
                    if by == NOTICE_DATE
                    else "count_date"
                    if dataset == "shareholder_counts"
                    else "change_date"
                )
                if (
                    not recovered.is_empty()
                    and window_column in recovered.columns
                    and recovered.filter(
                        pl.col(window_column).is_null()
                        | (pl.col(window_column) < win_start)
                        | (pl.col(window_column) > win_end)
                    ).is_empty()
                ):
                    rows_read += recovered.height
                    rows_written += recovered.height
                    marks.mark([unit])
                    report(index)
                    continue
            except (OSError, pl.exceptions.PolarsError):
                pass
        source = "eastmoney_backfill" if backfill_of(config).active else "eastmoney"
        capture = None
        if config.should_archive_raw(dataset):
            from cnequity.datasets.eastmoney_windows import ShareholderCapture
            from cnequity.storage.raw_archive import begin_capture

            capture = ShareholderCapture(
                dataset=dataset,
                run_id=run_id,
                source=source,
                request_scope=unit,
                nonce=begin_capture(config, dataset, run_id, source=source, request_scope=unit),
            )
        from cnequity.datasets.eastmoney_windows import ShareholderProgress

        progress = ShareholderProgress()
        kwargs: dict[str, object] = {"progress": progress}
        if capture is not None:
            kwargs["archive_context"] = capture
        if symbols:
            kwargs["symbols"] = symbols
        from cnequity.sources.eastmoney_dc import RouteDown

        try:
            part = fetch_fn(win_start, win_end, by=by, config=config, **kwargs)
        except (EastMoneyDatacenterError, SourceCoolingDown, RouteDown) as exc:
            if isinstance(exc, RouteDown) and len(windows) == 1:
                raise  # the daily window: a dead route is the step's outcome
            failures.append((unit, str(exc)))
            failed_in_row += 1
            stopped = isinstance(exc, SourceCoolingDown) or failed_in_row >= 2
            logger.warning(
                "%s window %s failed; completed windows remain staged: %s", dataset, unit, exc
            )
            report(index)
            continue
        report(index)
        incomplete = progress.failed_report is not None
        if incomplete:
            failures.append((unit, progress.failure or f"{progress.failed_report} incomplete"))
            failed_in_row += 1
            stopped = progress.cooling or failed_in_row >= 2
        else:
            failed_in_row = 0
        if part.is_empty():
            if not incomplete and backfill_of(config).active:
                empty_windows.append((win_start, win_end))
            continue
        chunk = write_fetched(
            config,
            run_id,
            dataset,
            part,
            # Historical shareholder endpoints expose the source's current
            # reconstructed snapshot for an old record/disclosure window.
            source=source,
            batch_id=(
                f"{'partial-' if incomplete else ''}window-"
                f"{win_start.isoformat()}-{win_end.isoformat()}-{uuid.uuid4().hex}"
            ),
            raw_archive_evidence=(
                verify_raw_archive(
                    config,
                    dataset,
                    run_id,
                    source=source,
                    request_scope=capture.request_scope,
                )
                if capture is not None
                else None
            ),
        )
        if not incomplete:
            marks.mark([unit])
        rows_read += int(chunk.get("rows_read", 0))
        rows_written += int(chunk.get("rows_written", 0))

    # No unit debt is kept: a failed window is asked again by the next run.
    result: dict = {"rows_read": rows_read, "rows_written": rows_written, "windows": len(windows)}
    if windows_reused:
        result["windows_reused"] = windows_reused
    findings: list[dict] = marks.findings()
    if failures:
        result["status"] = "degraded"
        result["missing_units"] = len(failures)
        findings.append(
            {
                "dataset": dataset,
                "severity": "warning",
                "check": "shareholder_missing_windows",
                "message": (
                    f"{dataset}: {len(failures)} retryable window(s) incomplete; "
                    "validated earlier windows remain available"
                ),
                "missing_units": [unit for unit, _ in failures],
            }
        )
    if empty_windows:
        if not failures:
            result["status"] = "warning"
        result["empty_windows"] = len(empty_windows)
        findings.append(
            {
                "dataset": dataset,
                "severity": "warning",
                "check": "backfill_empty_windows",
                "message": (
                    f"{dataset}: {len(empty_windows)} requested backfill window(s) returned no rows"
                ),
                "empty_windows": [
                    {"start": start.isoformat(), "end": end.isoformat()}
                    for start, end in empty_windows
                ],
            }
        )
    if findings:
        result["context_updates"] = {"audit_findings": findings}
    if rows_written > 0 and (failures or (dataset == "top_holders" and empty_windows)):
        # Positive facts from complete windows can publish while the
        # outstanding window stays incomplete in the persistent ledger.
        result["batch_settled"] = True
    return result


@register_step("share_structure", group="core", depends_on=["instruments"])
def step_share_structure(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    return _run_shareholder_step(
        config,
        trade_date,
        run_id,
        "share_structure",
        fetch_share_structure,
        daily_by=NOTICE_DATE,
        daily_lookback_days=DAILY_LOOKBACK_DAYS,
    )


@register_step("shareholder_counts", group="fundamentals", depends_on=["instruments"])
def step_shareholder_counts(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    return _run_shareholder_step(
        config,
        trade_date,
        run_id,
        "shareholder_counts",
        fetch_shareholder_counts,
        daily_by=NOTICE_DATE,
        daily_lookback_days=DAILY_LOOKBACK_DAYS,
    )


@register_step("top_holders", group="fundamentals", depends_on=["instruments"])
def step_top_holders(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    from cnequity.datasets.top_holders.source import (
        fetch_noticed_top_holders,
        fetch_top_holders,
    )

    # Backfill walks record dates, one quarter at a time: that is how history
    # is filled. A daily run asks which filings were announced in the last 30
    # days and reads the total report only for those record dates. The total
    # report has no announcement date, so it cannot be windowed on one itself.
    if backfill_of(config).active:
        fetch, by = fetch_top_holders, CHANGE_DATE
    else:
        fetch, by = fetch_noticed_top_holders, NOTICE_DATE
    return _run_shareholder_step(
        config,
        trade_date,
        run_id,
        "top_holders",
        fetch,
        daily_by=by,
        daily_lookback_days=DAILY_LOOKBACK_DAYS,
    )


def _borrowable_announce_dates(
    config: Config, start_period: str, end_period: str
) -> dict[tuple[str, str], date]:
    """Disclosure dates the lake already knows, keyed by (symbol, report_period).

    All four statements come from one filing and share one date; measured across
    the lake, 303,769 of 315,264 multi-statement periods (96.35%) already carry a
    single date. ``income`` is preferred because it is the statement with full
    coverage over the gap years; ``indicator`` fills in behind it.
    """

    if not has_dataset(config, "financial_statement_items"):
        return {}
    frame = (
        scan_dataset(
            config,
            "financial_statement_items",
            partition_col="report_period",
            canonical="financial_statement_items",
        )
        .filter(
            pl.col("statement_type").is_in(["income", "indicator"])
            & (pl.col("report_period") >= start_period)
            & (pl.col("report_period") <= end_period)
            & pl.col("announce_date").is_not_null()
        )
        .select("symbol", "report_period", "statement_type", "announce_date")
        .collect()
    )
    if frame.is_empty():
        return {}
    # income wins ties; sorting puts it last so `keep="last"` selects it.
    ordered = frame.with_columns(
        pl.when(pl.col("statement_type") == "income").then(1).otherwise(0).alias("_rank")
    ).sort(["symbol", "report_period", "_rank"])
    unique = ordered.unique(subset=["symbol", "report_period"], keep="last", maintain_order=True)
    return {
        (row["symbol"], row["report_period"]): row["announce_date"]
        for row in unique.iter_rows(named=True)
    }


def backfill_statement_gap_ths_official(
    config: Config,
    run_id: str,
    *,
    start: date,
    end: date,
    symbols: list[str] | None = None,
    chunk_size: int = 200,
    workers: int = 4,
    announce_dates: dict[tuple[str, str], date] | None = None,
) -> dict:
    """Fill the 2016-2024 balance-sheet and cash-flow hole from the licensed peer.

    Routing, not switching: those primary keys hold no rows today, so
    nothing canonical is overwritten and no repair flag is needed. It still
    requires ``[sources.ths_official].backfill`` because it changes what the lake
    holds, and a lake with no key keeps its existing sources untouched.
    """
    from cnequity.datasets.financial_statement_items.ths_official import fetch_statements
    from cnequity.sources.ths_official import SOURCE as THS_SOURCE
    from cnequity.sources.ths_official import ThsOfficialClient
    from cnequity.storage.raw_archive import RawPayloadArchive, run_archive

    dataset = "financial_statement_items"
    if not getattr(config, "ths_official_backfill_enabled", False):
        return {"rows_read": 0, "rows_written": 0, "status": "skipped", "reason": "backfill off"}
    api_key = getattr(config, "ths_official_api_key", None)
    if not api_key or not source_enabled(config, THS_SOURCE):
        return {"rows_read": 0, "rows_written": 0, "status": "skipped", "reason": "no api key"}

    # Exact wire evidence for every staged row; `write_fetched` requires the
    # receipt for any dataset the lake archives. One capture per staged chunk,
    # not one for the sweep: a receipt is consumed by the publish it backs, so
    # a single scope spanning every chunk was spent by the first one and every
    # request after it failed with "raw archive capture was already consumed" —
    # measured at 7,930 such failures on a full-market run that wrote one chunk.
    archives_raw = config.should_archive_raw(dataset)

    def _chunk_archive(offset: int) -> tuple[str, RawPayloadArchive | None]:
        scope = f"ths_gap:{start.isoformat()}:{end.isoformat()}:{offset:06d}"
        if not archives_raw:
            return scope, None
        return scope, run_archive(config, dataset, run_id, source=THS_SOURCE, request_scope=scope)

    # The announce-date scan below needs no archive; the per-chunk clients do.
    client = ThsOfficialClient(api_key, config=config, archive=None, run_id=run_id)

    start_period = f"{start.year}Q{(start.month - 1) // 3 + 1}"
    end_period = f"{end.year}Q{(end.month - 1) // 3 + 1}"
    # Building this scans the whole four-million-row dataset, so a caller
    # sweeping the market in chunks should build it once and pass it in rather
    # than paying for the scan on every chunk.
    if announce_dates is None:
        announce_dates = _borrowable_announce_dates(config, start_period, end_period)
    if not announce_dates:
        client.close()
        return {"rows_read": 0, "rows_written": 0, "status": "skipped", "reason": "no known dates"}

    if symbols is None:
        symbols = sorted({symbol for symbol, _ in announce_dates})

    totals = {"rows_read": 0, "rows_written": 0}
    counters: dict[str, int] = {}
    try:
        for offset in range(0, len(symbols), chunk_size):
            chunk = symbols[offset : offset + chunk_size]
            archive_scope, archive = _chunk_archive(offset)
            chunk_client = ThsOfficialClient(
                api_key, config=config, archive=archive, archive_dataset=dataset, run_id=run_id
            )
            try:
                rows, chunk_counters = fetch_statements(
                    chunk,
                    start,
                    end,
                    client=chunk_client,
                    announce_dates=announce_dates,
                    workers=workers,
                )
            finally:
                chunk_client.close()
            for key, value in chunk_counters.items():
                counters[key] = counters.get(key, 0) + value
            if not rows:
                continue
            frame = pl.DataFrame(
                rows,
                schema={
                    "symbol": pl.Utf8,
                    "report_period": pl.Utf8,
                    "statement_type": pl.Utf8,
                    "item_code": pl.Utf8,
                    "item_value": pl.Float64,
                    "announce_date": pl.Date,
                },
            )
            written = write_fetched(
                config,
                run_id,
                dataset,
                frame,
                source=THS_SOURCE,
                batch_id=f"ths-gap-{offset // chunk_size:04d}",
                raw_archive_evidence=(
                    verify_raw_archive(
                        config,
                        dataset,
                        run_id,
                        source=THS_SOURCE,
                        request_scope=archive_scope,
                    )
                    if archive is not None
                    else None
                ),
            )
            totals["rows_read"] += written.get("rows_read", frame.height)
            totals["rows_written"] += written.get("rows_written", frame.height)
    finally:
        client.close()

    totals.update(counters)
    totals["symbols"] = len(symbols)
    return totals


def _tdx_fin_archive(config: Config, run_id: str, scope: str):
    """A raw archive bound to one package capture, or None when not archived."""
    from cnequity.datasets.financial_statement_items.tdx_fin import SOURCE as TDX_FIN
    from cnequity.storage.raw_archive import run_archive

    dataset = "financial_statement_items"
    if not config.should_archive_raw(dataset):
        return None
    return run_archive(config, dataset, run_id, source=TDX_FIN, request_scope=scope)


def _without_held_keys(config: Config, frame: pl.DataFrame, period: str) -> pl.DataFrame:
    """Drop rows whose item the lake already holds for *period*, in any vintage."""

    if frame.is_empty() or not has_dataset(config, "financial_statement_items"):
        return frame
    keys = ["symbol", "report_period", "statement_type", "item_code"]
    held = (
        scan_dataset(config, "financial_statement_items", partition_col="report_period")
        .filter(pl.col("report_period") == period)
        .select(keys)
        .unique()
        .collect()
    )
    return frame.join(held, on=keys, how="anti")


def stage_financials_tdx_fin(
    config: Config,
    run_id: str,
    observed_on: date,
    *,
    periods: list[str],
    gap_only: bool,
    client=None,
) -> dict:
    """Stage statements from 通达信's quarterly packages, one batch per period.

    ``gap_only=False`` is the daily route when EastMoney fails: only disclosures
    recent enough to be labelled ``tdx_fin`` are kept. ``gap_only=True`` fills
    every item the lake holds no row for, under whichever label the package
    age gives it. Neither overwrites a key the lake already has from
    EastMoney: the backup routes around a failure, it does not switch sources.
    """
    from cnequity.datasets.financial_statement_items.tdx_fin import SOURCE as TDX_FIN
    from cnequity.datasets.financial_statement_items.tdx_fin import (
        fetch_index,
        fetch_package,
        package_rows,
    )

    dataset = "financial_statement_items"
    index = fetch_index(client=client, config=config)
    totals: dict = {"rows_read": 0, "rows_written": 0, "periods": [], "not_served": []}
    for period in periods:
        scope = f"tdx_fin:{'gap' if gap_only else 'daily'}:{period}"
        archive = _tdx_fin_archive(config, run_id, scope)
        content = fetch_package(
            period,
            index=index,
            client=client,
            config=config,
            archive=archive,
            run_id=run_id,
            request_scope=scope,
        )
        if content is None:
            totals["not_served"].append(period)
            continue
        frame = package_rows(period, content, observed_on=observed_on)
        frame = pl.concat(
            [frame, _tdx_fin_revenue_rows(config, period, content, frame, index)],
            how="vertical_relaxed",
        )
        frame = (
            _without_held_keys(config, frame, period)
            if gap_only
            else frame.filter(pl.col("source") == TDX_FIN)
        )
        if frame.is_empty():
            continue
        written = write_fetched(
            config,
            run_id,
            dataset,
            frame,
            source=TDX_FIN,
            batch_id=f"tdx-fin-{period}-{uuid.uuid4().hex}",
            raw_archive_evidence=(
                verify_raw_archive(config, dataset, run_id, source=TDX_FIN, request_scope=scope)
                if archive is not None
                else None
            ),
        )
        totals["rows_read"] += written.get("rows_read", frame.height)
        totals["rows_written"] += written.get("rows_written", frame.height)
        totals["periods"].append(period)
    return totals


def _tdx_fin_revenue_rows(
    config: Config, period: str, content: bytes, frame: pl.DataFrame, index: dict[str, str]
) -> pl.DataFrame:
    """``revenue`` from 通达信's 营业收入, for companies where that is the total.

    The package has no 营业总收入. 营业收入 equals it unless a finance subsidiary
    adds interest and fee income (12 of 1,711 companies in 2026Q3), so a company
    gets a row only when its previous period's 营业收入 matched the lake's
    revenue; everyone else is left without one rather than understated.
    """
    from cnequity.datasets.financial_statement_items.tdx_fin import (
        operating_income,
        previous_period,
    )
    from cnequity.steps.fsi_peer import _cached_package

    empty = frame.clear()
    prior = previous_period(period)
    if frame.is_empty() or not has_dataset(config, "financial_statement_items"):
        return empty
    prior_content = _cached_package(config, prior, index)
    if prior_content is None:
        return empty
    prior_income = operating_income(prior, prior_content)
    stored = (
        scan_dataset(
            config,
            "financial_statement_items",
            partition_col="report_period",
            canonical="financial_statement_items",
        )
        .filter(
            (pl.col("report_period") == prior)
            & (pl.col("item_code") == "revenue")
            & ~pl.col("source").str.starts_with("tdx_fin")
        )
        .sort("announce_date", nulls_last=False)
        .group_by("symbol")
        .agg(pl.col("item_value").last())
        .collect()
    )
    total_only = {
        symbol
        for symbol, value in stored.iter_rows()
        if value
        and symbol in prior_income
        and abs(prior_income[symbol] - value) <= 1e-4 * abs(value)
    }
    income = operating_income(period, content)
    filed = frame.unique(subset=["symbol"], keep="first").filter(
        pl.col("symbol").is_in(sorted(total_only & set(income)))
    )
    return filed.with_columns(
        pl.lit("income").alias("statement_type"),
        pl.lit("revenue").alias("item_code"),
        pl.col("symbol").replace_strict(income, return_dtype=pl.Float64).alias("item_value"),
    ).select(frame.columns)


def _financials_from_tdx_fin(
    config: Config, run_id: str, trade_date: date, primary_error: Exception
) -> dict:
    """EastMoney's daily route failed; stage recent disclosures from 通达信."""
    from cnequity.datasets.financial_statement_items.tdx_fin import SOURCE as TDX_FIN
    from cnequity.datasets.financial_statement_items.tdx_fin import (
        TdxFinPayloadError,
        latest_periods,
    )

    if not source_enabled(config, TDX_FIN):
        raise primary_error
    logger.warning(
        "financial_statement_items: eastmoney failed (%s); using %s", primary_error, TDX_FIN
    )
    try:
        result = stage_financials_tdx_fin(
            config, run_id, trade_date, periods=latest_periods(trade_date), gap_only=False
        )
    except (TdxFinPayloadError, httpx.HTTPError, OSError) as exc:
        raise SourceUnavailableError(
            f"financial_statement_items: eastmoney failed ({primary_error}); "
            f"{TDX_FIN} failed ({exc})"
        ) from exc
    result.update(
        status="degraded",
        batch_settled=True,
        fallback_source=TDX_FIN,
        primary_error=str(primary_error)[:300],
    )
    return result


def snapshot_corporate_actions_ths_official(config: Config, run_id: str) -> dict:
    """Capture the 同花顺 adjustment-factor dump as a corporate-action snapshot.

    Verification, not content: this writes to ``meta/source_snapshots`` and never
    to curated, so it is safe whenever a key is present and needs no backfill
    flag. One download replaces the 5,500 per-symbol requests the REST event
    stream would cost, and it is the only route that carries 配股 at all.
    """
    from cnequity.datasets.corporate_actions.ths_official import fetch_corporate_actions_dump
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.sources.ths_official import SOURCE as THS_SOURCE
    from cnequity.sources.ths_official import client_from_config
    from cnequity.storage.source_snapshots import SnapshotStore

    if not getattr(config, "ths_official_verify_enabled", True):
        return {"rows_written": 0, "status": "skipped", "reason": "verify off"}
    client = client_from_config(config)
    if client is None:
        return {"rows_written": 0, "status": "skipped", "reason": "no api key"}
    try:
        frame, cached = fetch_corporate_actions_dump(
            client, cache_dir=config.meta_root / "ths_official_dumps"
        )
    finally:
        client.close()
    if frame.is_empty():
        return {"rows_written": 0, "status": "warning", "reason": "dump parsed empty"}

    SnapshotStore(config.meta_root).write(
        "corporate_actions",
        with_provenance(
            frame, source=THS_SOURCE, data_version=data_version_for("corporate_actions")
        ),
        source=THS_SOURCE,
        data_version=data_version_for("corporate_actions"),
        run_id=run_id,
    )
    return {
        "rows_written": frame.height,
        "symbols": frame.get_column("symbol").n_unique(),
        "dump": str(cached),
    }


def snapshot_financials_ths_official(
    config: Config,
    run_id: str,
    *,
    start: date,
    end: date,
    sample: int = 300,
    workers: int = 4,
    statement_types: tuple[str, ...] = ("income",),
) -> dict:
    """Capture a peer reading of the statements the lake holds from one source.

    ``income`` is 1,624,060 rows and ``indicator`` 1,058,909, both entirely from
    EastMoney — the two largest single-sourced blocks left once balance and cash
    flow gained a peer. Nothing arbitrates them today.

    Verification class: writes to ``meta/source_snapshots``, never to curated.
    Sampled, because the point is a standing second opinion rather than a mirror
    of a four-million-row dataset.
    """
    from cnequity.datasets.financial_statement_items.ths_official import fetch_statements
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.sources.ths_official import SOURCE as THS_SOURCE
    from cnequity.sources.ths_official import client_from_config
    from cnequity.storage.source_snapshots import SnapshotStore

    dataset = "financial_statement_items"
    if not getattr(config, "ths_official_verify_enabled", True):
        return {"rows_written": 0, "status": "skipped", "reason": "verify off"}
    client = client_from_config(config)
    if client is None:
        return {"rows_written": 0, "status": "skipped", "reason": "no api key"}

    start_period = f"{start.year}Q{(start.month - 1) // 3 + 1}"
    end_period = f"{end.year}Q{(end.month - 1) // 3 + 1}"
    announce_dates = _borrowable_announce_dates(config, start_period, end_period)
    if not announce_dates:
        client.close()
        return {"rows_written": 0, "status": "skipped", "reason": "no known dates"}

    # Spread the sample across the code space rather than taking a prefix, so a
    # whole exchange or listing vintage cannot sit outside the second opinion.
    symbols = sorted({symbol for symbol, _ in announce_dates})
    if sample and len(symbols) > sample:
        stride = max(1, len(symbols) // sample)
        symbols = symbols[::stride][:sample]

    try:
        rows, counters = fetch_statements(
            symbols,
            start,
            end,
            client=client,
            announce_dates=announce_dates,
            statement_types=statement_types,
            workers=workers,
        )
    finally:
        client.close()
    if not rows:
        return {"rows_written": 0, "status": "warning", "reason": "peer returned nothing"}

    frame = pl.DataFrame(
        rows,
        schema={
            "symbol": pl.Utf8,
            "report_period": pl.Utf8,
            "statement_type": pl.Utf8,
            "item_code": pl.Utf8,
            "item_value": pl.Float64,
            "announce_date": pl.Date,
        },
    )
    SnapshotStore(config.meta_root).write(
        dataset,
        with_provenance(frame, source=THS_SOURCE, data_version=data_version_for(dataset)),
        source=THS_SOURCE,
        data_version=data_version_for(dataset),
        run_id=run_id,
    )
    return {"rows_written": frame.height, "symbols": len(symbols), **counters}
