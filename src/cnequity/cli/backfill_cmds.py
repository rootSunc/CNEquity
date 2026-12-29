"""`backfill` and the chunking, scoping and recovery it needs.

The helpers are the bulk of it: a backfill is one command with several failure
modes that each need their own repair path (symbol-chunked, day-chunked, and
recovering staging an interrupted terminal run left behind).
"""

from __future__ import annotations

import difflib
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import click

from cnequity.cli._root import cli
from cnequity.cli._shared import (
    _cfg,
    _run_status_exit_code,
    apply_option,
    attach_log_file,
    attach_revision_retention,
    comma_option,
    comma_values,
    config_option,
    emit_json,
    parse_date_option,
    retention_once,
)
from cnequity.domain.datasets import get_dataset
from cnequity.domain.market_time import shanghai_today
from cnequity.i18n import N_, _
from cnequity.orchestrator.backfill_request import (
    DERIVATIVE_DATASETS,
    BackfillRequest,
    BackfillRequestError,
    plan_modes,
    run_flags,
    validate,
)
from cnequity.orchestrator.backfill_request import (
    window as request_window,
)
from cnequity.orchestrator.engine import JobEngine
from cnequity.run_scope import (
    backfill_of,
    backfill_override,
    run_flags_of,
    set_backfill,
    set_run_flags,
)


@cli.command()
@click.argument("dataset")
@config_option
@click.option(
    "--profile",
    type=click.Choice(["default", "delisted"]),
    default="default",
    show_default=True,
    help=N_(
        "daily_bars accepts delisted: backfill only the confirmed delisting list, reusing the independent discovery evidence."
    ),
)
@click.option(
    "--plan",
    is_flag=True,
    help=N_(
        "Print only sources, scope and fetch method, plus a request budget for derivatives. Fetches no data and does not write the lake."
    ),
)
@click.option(
    "--exchange",
    "exchanges",
    multiple=True,
    type=click.Choice(["SHF", "INE", "CZC", "GFE", "DCE", "CFE"], case_sensitive=False),
    help=N_(
        "Derivatives only: restrict to an exchange; repeatable. INE is routed via SHF; 2018 futures also fetch INE daily files."
    ),
)
@click.option(
    "--source",
    default=None,
    help=N_(
        "Source to use for this backfill instead of the configured one, without editing the config. "
        "Supported for margin_trading (exchange or eastmoney), financial_statement_items "
        "(tdx_fin or eastmoney_f10: fill only the items the lake lacks), option_bars (tushare: SSE/SZSE ETF "
        "options) and futures_trading_params (rqdata: local Parquet export)."
    ),
)
@click.option(
    "--refetch",
    is_flag=True,
    help=N_(
        "Ignore completion receipts and checkpoints and fetch the range again (sector_bars, "
        "futures_bars, option_bars, futures_trading_params, fund_flow, financial_statement_items, share_structure, "
        "shareholder_counts, top_holders); circuit breakers still apply. Without it a "
        "backfill resumes."
    ),
)
@click.option(
    "--start",
    "start_str",
    default=None,
    help=(
        N_(
            "Backfill start date (YYYY-MM-DD), covering daily_bars, minute_bars, derivatives daily bars, date/report-period advancement and sector_bars. sector_bars defaults to 400 days back; ranges beyond the source's history depth are kept as gaps, while the available range is delivered as usual with guidance for filling the rest."
        )
    ),
)
@click.option(
    "--end",
    "end_str",
    default=None,
    help=(
        N_(
            "Backfill end date (YYYY-MM-DD, default today); with --start, bounds the historical window."
        )
    ),
)
@click.option(
    "--outstanding",
    is_flag=True,
    help=(
        N_(
            "Repair only outstanding keys. For daily_bars, give both --start and --end to limit the repair to that window. Add --plan to preview those gaps."
        )
    ),
)
@comma_option(
    "--symbols",
    "symbols_str",
    default=None,
    help=(
        N_(
            "Comma-separated symbols to restrict the scope: for scoped backfills of intraday, trading_status and corporate_actions, and scoped repairs of financial_statement_items, daily_bars and share_structure. trading_status records the exact scope in its checkpoint and coverage evidence; daily_bars writes this explicit scope into the backfill metadata."
        )
    ),
)
@click.option(
    "--workers",
    default=1,
    show_default=True,
    help=N_(
        "margin_trading only: concurrency for date advancement. Each request still goes through the shared source rate limiter from the config; must be 1 for other datasets."
    ),
)
@click.option(
    "--redo",
    type=click.Choice(["gaps", "empty", "all"]),
    default="gaps",
    show_default=True,
    help=N_(
        "Ask only what the coverage planner says is owed (gaps), also the days it recorded as empty (empty), or every day in the range (all)."
    ),
)
def backfill(
    dataset: str,
    config_path: str,
    profile: str,
    plan: bool,
    exchanges: tuple[str, ...],
    start_str: str | None,
    end_str: str | None,
    symbols_str: str | None,
    outstanding: bool,
    workers: int,
    source: str | None = None,
    refetch: bool = False,
    redo: str = "gaps",
):
    """Backfill a dataset.

    \b
    Cost is counted in the source's billing unit, not by window. daily_bars fetches symbol by symbol, so `--start D --end D`
    sweeps the whole market just like a multi-year window: one session is not one request.
    To verify quickly rather than run the whole market, narrow the scope with `--symbols`.

    """
    from cnequity.cli.sync_cmds import suggest_sync

    suggest_sync("backfill", "cne backfill", f"cne sync --datasets {dataset} …")
    request = BackfillRequest(
        dataset=_require_known_dataset(dataset),
        start=parse_date_option(start_str, "--start"),
        end=parse_date_option(end_str, "--end"),
        symbols=_symbol_tuple(symbols_str),
        outstanding=outstanding,
        workers=workers,
        source=source,
        refetch=refetch,
        exchanges=tuple(e.upper() for e in exchanges),
        profile=profile,
        plan=plan,
        redo=redo,
    )
    run_backfill(config_path, request)


def _symbol_tuple(symbols_str: str | None) -> tuple[str, ...] | None:
    symbols = comma_values(symbols_str, "--symbols")
    if symbols is None:
        return None
    from cnequity.domain.symbols import lake_symbols

    try:
        return tuple(lake_symbols(s.upper() for s in symbols))
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="--symbols") from None


def run_backfill(config_path: str, request: BackfillRequest) -> None:
    """Check *request*, then plan or run it; `cne backfill` and `cne repair` share this."""
    try:
        validate(request)
    except BackfillRequestError as exc:
        if exc.param_hint:
            raise click.BadParameter(str(exc), param_hint=exc.param_hint) from None
        raise click.ClickException(str(exc)) from None
    dataset, plan = request.dataset, request.plan
    if request.profile == "delisted":
        _run_delisted_backfill(config_path, request)
        return
    if request.source == "tdx_fin":
        _backfill_financials_tdx_fin(config_path, request)
        return
    if request.source == "eastmoney_f10":
        _backfill_financials_f10(config_path, request)
        return
    symbols = None if request.symbols is None else list(request.symbols)
    spec = get_dataset(dataset)
    derivatives = dataset in DERIVATIVE_DATASETS
    cfg = _cfg(config_path)
    if not plan:
        from cnequity.storage.free_space import require_free_space

        require_free_space(cfg)
    scope = request_window(request)
    set_backfill(cfg, refetch=scope.pop("refetch"), redo=scope.pop("redo"))
    flags = run_flags(request)
    if derivatives:
        import uuid

        cfg.futures_enabled = True
        if dataset == "futures_trading_params":
            cfg.futures_params = True
        if dataset.startswith("option_"):
            cfg.futures_options = True
        if request.exchanges:
            cfg.futures_exchanges = list(request.exchanges)
        flags["derivative_batch"] = uuid.uuid4().hex
    set_run_flags(cfg, **flags)
    if request.source and dataset == "margin_trading":
        cfg.margin_trading_source = request.source
    if request.outstanding:
        if plan:
            rows = _planned_owed_rows(cfg, dataset, request.start, request.end)
            targets = sorted({row["symbol"] for row in rows})
            preview = _backfill_plan(
                cfg, dataset, request.start, request.end, targets, request.workers, []
            )
            preview.update(
                scope="outstanding",
                outstanding=len(rows),
                gap_sample=rows[:20],
            )
            emit_json(preview, indent=2, default=str, ensure_ascii=False)
            return
        attach_log_file(cfg, f"backfill-{dataset}")
        if request.end:
            owed = None
            result = _repair_outstanding(
                cfg, dataset, request.workers, since=request.start, until=request.end
            )
        else:
            owed = settle_owed_derivations(cfg)
            result = _repair_outstanding(cfg, dataset, request.workers)
        if owed:
            result["owed_derivations"] = owed
        emit_json(result, indent=2, default=str)
        if _fetched_nothing(result):
            if request.end:
                click.echo(
                    _(
                        "No missing daily bars were resolved. Check the trading status and source responses for the instrument-days in gap_sample."
                    ),
                    err=True,
                )
            else:
                _explain_fetched_nothing(result)
            raise SystemExit(1)
        if code := _run_status_exit_code(result["status"], result.get("reason_code")):
            raise SystemExit(code)
        return
    if symbols is not None:
        if not spec.backfill.backfill_symbols_in_window:
            _override_scope(cfg, dataset, symbols)
        if not plan:
            click.echo(
                _("[{dataset}] this run's scope is overridden to {value} symbols").format(
                    dataset=dataset, value=len(symbols)
                ),
                err=True,
            )
    elif not plan:
        _require_capture_enabled(cfg, dataset)
    set_backfill(cfg, **scope)
    start_d, end_d = request.start, request.end
    if plan:
        payload = (
            _derivatives_plan(
                cfg,
                dataset,
                start_d and start_d.isoformat(),
                end_d and end_d.isoformat(),
                None if symbols is None else ",".join(symbols),
            )
            if derivatives and dataset != "futures_trading_params"
            else _backfill_plan(
                cfg, dataset, start_d, end_d, symbols, request.workers, plan_modes(request)
            )
        )
        emit_json(payload, indent=2, default=str, ensure_ascii=False)
        return
    attach_log_file(cfg, f"backfill-{dataset}")
    # First what an interrupted earlier backfill still owes: its rerun may find
    # nothing left to fetch, and so nothing to derive from.
    owed = settle_owed_derivations(cfg)
    if dataset == "trading_status":
        # The per-run bound exists so `cne init` is not held behind baostock's
        # pacing for ten hours. Asking for this backfill by name *is* asking to
        # sit through it, and silently stopping at 400 symbols would look like
        # the command had finished the job.
        cfg.st_history_symbols_per_run = 0

    watermark_before = _watermark(cfg, dataset)
    # Explicit lineage: fingerprint the inputs a derive reads before fetching,
    # so the follow-up below derives exactly what this backfill changed.
    actions_before = bars_before = bar_window = None
    if dataset == "corporate_actions":
        from cnequity.derive.lineage import corporate_action_fingerprint

        actions_before = corporate_action_fingerprint(cfg)
    elif dataset == "daily_bars":
        bar_window = _bar_lineage_window(start_d, end_d)
        bars_before = _bar_fingerprint(cfg, bar_window)
    # Offset-paged sources (intraday) chunk by symbol, not by date, so each
    # symbol pays for locating the window only once.
    with retention_once(cfg) as retention:
        if spec.backfill.backfill_chunk_symbols and start_d and end_d:
            result = _backfill_symbol_chunked(
                cfg, dataset, start_d, end_d, spec.backfill.backfill_chunk_symbols
            )
        elif spec.backfill.backfill_chunk_days and start_d and end_d:
            result = _backfill_chunked(
                cfg, dataset, start_d, end_d, spec.backfill.backfill_chunk_days
            )
        else:
            result = _backfill_once(cfg, dataset)
    result.update(retention)
    if dataset in {"minute_bars", "minute_bars_5m"} and result.get("rows_written"):
        from cnequity.steps.minute_resamples import MINUTE_RESAMPLE_STEPS

        configured = {step for group in cfg.schedule_groups.values() for step in group.steps}
        steps = [step for step in MINUTE_RESAMPLE_STEPS if step in configured]
        if steps:
            # Run once after all symbol slices have had a chance to publish.
            result["followup"] = _follow_lineage(
                result,
                lambda: JobEngine(cfg).run_job("derive:minute_bars", steps=steps, backfill=True),
            )
    if (
        dataset in {"futures_bars", "option_bars", "futures_contracts", "option_contracts"}
        and result.get("status") != "failed"
    ):
        steps = _derivatives_followup(dataset)
        followup = JobEngine(cfg).run_job("derivatives-rebuild", steps=steps, backfill=True)
        result["followup"] = followup
        if followup.get("status") != "success":
            result["status"] = followup.get("status", "degraded")
    fetched_nothing = _fetched_nothing(result)
    if actions_before is not None and result.get("status") != "failed" and not fetched_nothing:
        result["adj_factors_sync"] = _follow_lineage(
            result, lambda: _after_corporate_actions(cfg, actions_before, result)
        )
    if bars_before is not None and result.get("status") != "failed" and not fetched_nothing:
        _follow_lineage(result, lambda: _after_daily_bars(cfg, bars_before, bar_window, result))
    _explain_watermark_pullback(cfg, dataset, watermark_before, result)
    if owed:
        result["owed_derivations"] = owed
    emit_json(result, indent=2, default=str)
    if fetched_nothing:
        _explain_fetched_nothing(result)
        raise SystemExit(1)
    code = _run_status_exit_code(result["status"], result.get("reason_code"))
    if code:
        raise SystemExit(code)


def _run_delisted_backfill(config_path: str, request: BackfillRequest) -> None:
    """`--profile delisted`: the confirmed delisting list, from independent evidence."""
    since = request.start or date(2016, 1, 1)
    if request.plan:
        emit_json(
            {
                "dataset": request.dataset,
                "profile": request.profile,
                "since": since.isoformat(),
                "source": "sina",
                "mode": "confirmed_delisted_catalog",
                "note": "When run, resumes over the pending symbols of the delisted directory; the request count depends on the directory and completed receipts",
            },
            indent=2,
        )
        return
    cfg = _cfg(config_path)
    attach_log_file(cfg, "delisted-backfill")
    window_ = _bar_lineage_window(since, None)
    bars_before = _bar_fingerprint(cfg, window_)
    result = _run_delisted_profile(cfg, since)
    if result.get("status") != "failed":
        _follow_lineage(result, lambda: _after_daily_bars(cfg, bars_before, window_, result))
    emit_json(result, indent=2, default=str)
    if _run_status_exit_code(result["status"], result.get("reason_code")):
        raise click.ClickException("delisted recovery execution or publication failed")


def _fetched_nothing(result: dict) -> bool:
    """A backfill that asked for data and got nothing usable, and wrote nothing.

    The step still reports `degraded`, so a daily run can publish what it has;
    a backfill exists to fill this range, and having filled none of it is a failure.
    A `success` is left alone: a step that found nothing new may report no coverage
    evidence, and that is not a source failure.
    """
    return (
        result.get("status") != "success"
        and result.get("usable_result") is False
        and not result.get("rows_written")
    )


def _explain_fetched_nothing(result: dict) -> None:
    errors = [
        f"{step.get('step')}: {step['error']}"
        for step in result.get("results") or []
        if step.get("error")
    ]
    if errors and not result.get("fallback"):
        # No source was tried, so the step's own error is the reason.
        click.echo(
            _("✗ This backfill failed before fetching anything: {errors}").format(
                errors="; ".join(errors)
            ),
            err=True,
        )
        return
    click.echo(
        _(
            "✗ This backfill fetched nothing usable, so the range stays a gap in the coverage "
            "record. `fallback` above gives the reason (sources unavailable, or unable to serve "
            "this range) and the sources tried; the log has the reason for each key."
        ),
        err=True,
    )


def _watermark(cfg, dataset: str) -> date | None:
    """Current watermark, or None; this feeds an advisory note and must not fail a backfill."""
    if getattr(cfg, "meta_root", None) is None:
        return None
    from cnequity.quality.verify import covered_through

    try:
        return covered_through(cfg, dataset)
    except (OSError, ValueError):
        return None


def _explain_watermark_pullback(cfg, dataset: str, before: date | None, result: dict) -> None:
    """Say why a backfill made the dataset read STALE.

    A dense dataset's watermark stops before its first missing session, so an
    older window that leaves a hole between itself and the existing data pulls
    the watermark back. That is deliberate — the next run fills the hole — but
    without a word here `cne status` simply turned STALE after a successful run.
    """
    after = _watermark(cfg, dataset)
    if before is None or after is None or after >= before:
        return
    gap_start = after + timedelta(days=1)
    result["watermark"] = {"before": before.isoformat(), "after": after.isoformat()}
    click.echo(
        _(
            "[{dataset}] watermark moved back from {before} to {after}: sessions after {after} "
            "are not all in the lake, so it reads STALE until they are. The next daily run "
            "fills them, or now: `cne backfill {dataset} --start {start}`"
        ).format(
            dataset=dataset,
            before=before.isoformat(),
            after=after.isoformat(),
            start=gap_start.isoformat(),
        ),
        err=True,
    )


def _follow_lineage(result: dict, derive) -> dict:
    """Run a downstream derive; its failure degrades the backfill, never hides it.

    The fetched rows are already published by this point, so the command's own
    output must still reach the caller with the derive's failure recorded.
    """
    try:
        summary = derive()
    except Exception as exc:  # noqa: BLE001 — report it alongside the published fetch
        logging.getLogger(__name__).exception("downstream derive failed")
        click.echo(
            _("Downstream derivation failed: {name}: {exc}").format(
                name=type(exc).__name__, exc=exc
            ),
            err=True,
        )
        summary = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
    if (
        summary.get("status") in {"failed", "degraded"} or summary.get("synchronized") is False
    ) and result.get("status") == "success":
        result["status"] = "degraded"
    return summary


def _after_corporate_actions(cfg, before, result: dict) -> dict:
    """Refetch and check factors for the symbols whose action terms changed."""
    from cnequity.derive.lineage import changed_symbols, corporate_action_fingerprint

    affected = changed_symbols(before, corporate_action_fingerprint(cfg))
    click.echo(_("\nCorporate actions backfill finished"), err=True)
    click.echo(
        _("  Written:            {value:,} records").format(
            value=int(result.get("rows_written") or 0)
        ),
        err=True,
    )
    click.echo(_("  Affected symbols:   {value:,}").format(value=len(affected)), err=True)
    if not affected:
        click.echo(
            _("✓ Corporate actions changed no adjustment-factor inputs; nothing to recompute"),
            err=True,
        )
        return {"affected_symbols": 0, "synchronized": True}
    from cnequity.derive import owed

    with owed.owe(cfg, "corporate_actions", affected) as debt:
        summary = _action_derives(cfg, affected)
        debt.settled = True
    return summary


def _action_derives(cfg, affected: list[str]) -> dict:
    return _sync_adj_factors(
        cfg,
        affected,
        realign=False,
        input_label=_("corporate actions"),
        rerun="cne backfill corporate_actions --symbols",
    )


def _bar_lineage_window(start: date | None, end: date | None) -> tuple[date, date]:
    """The bar range a daily_bars backfill can touch: its own default when unset."""
    from cnequity.steps.common import BACKFILL_START

    return start or BACKFILL_START, end or shanghai_today()


def _bar_fingerprint(cfg, window: tuple[date, date]):
    from cnequity.derive.lineage import daily_bar_fingerprint

    return daily_bar_fingerprint(cfg, *window)


def _after_daily_bars(cfg, before, window: tuple[date, date], result: dict) -> dict:
    """Realign factors and re-derive suspensions over the bars that changed.

    Same lineage as corporate actions: the next daily run would only realign a
    capped batch of symbols with history the factor table does not reach, and
    no daily step re-derives suspensions at all.
    """
    from cnequity.derive.lineage import changed_bar_scope

    affected, first, last = changed_bar_scope(before, _bar_fingerprint(cfg, window))
    spans = [(first, last, window[1])] if affected else []
    return _bar_lineage(cfg, result, affected, spans)


def _bar_lineage(
    cfg, result: dict, affected: list[str], spans: list[tuple[date, date, date]]
) -> dict:
    """Realign *affected* symbols' factors once, then re-derive each changed span.

    *spans* are ``(first changed month, last changed month, window end)``.
    One factor sync covers every span: its cost is mostly fixed, so a repair
    that changed bars in twelve separate months must not pay it twelve times.
    """

    click.echo(_("\nDaily bars backfill finished"), err=True)
    click.echo(
        _("  Written:            {value:,} rows").format(
            value=int(result.get("rows_written") or 0)
        ),
        err=True,
    )
    click.echo(_("  Affected symbols:   {value:,}").format(value=len(affected)), err=True)
    if not affected:
        click.echo(
            _("✓ Daily bars did not change; adjustment factors and suspensions need no recompute"),
            err=True,
        )
        summary = {"affected_symbols": 0, "synchronized": True}
        result["adj_factors_sync"] = summary
        return summary
    first = min(span[0] for span in spans)
    last = max(span[1] for span in spans)
    click.echo(
        _("  Months changed:     {first:%Y-%m} .. {last:%Y-%m}").format(first=first, last=last),
        err=True,
    )
    from cnequity.derive import owed

    # Written down before deriving: a command that dies from here on leaves the
    # scope for the next one (see `cnequity.derive.owed`).
    with owed.owe(cfg, "daily_bars", affected, spans) as debt:
        debt.settled = _bar_derives(cfg, result, affected, spans)
    return {"affected_symbols": len(affected), "status": result.get("status")}


def _bar_derives(
    cfg, result: dict, affected: list[str], spans: list[tuple[date, date, date]]
) -> bool:
    """Realign factors and re-derive suspensions; True when each one ran to the end."""
    from cnequity.steps.reference import DERIVE_TAIL_DAYS

    result["adj_factors_sync"] = _follow_lineage(
        result,
        lambda: _sync_adj_factors(
            cfg,
            affected,
            realign=True,
            input_label=_("daily bars"),
            rerun="cne backfill daily_bars --symbols",
        ),
    )
    derives = [
        _follow_lineage(result, lambda s=start, e=end: _derive_suspensions(cfg, s, e))
        for start, end in _suspension_windows(spans, DERIVE_TAIL_DAYS)
    ]
    result["trading_status_derive"] = (
        derives[0] if len(derives) == 1 else {"windows": derives, "status": result.get("status")}
    )
    # A derive that raised did not run to the end; a degraded one did.
    return not any("error" in summary for summary in [result["adj_factors_sync"], *derives])


def settle_owed_derivations(cfg) -> list[dict]:
    """Run the downstream derivations an earlier command recorded and did not finish.

    Only records whose owner is gone (see `cnequity.derive.owed`). Each one is
    removed once its derivation ran to the end; one that fails stays for the
    next command.
    """
    from cnequity.derive import owed

    if getattr(cfg, "meta_root", None) is None:
        return []
    outcomes: list[dict] = []
    for found in owed.abandoned(cfg):
        with owed.claim(found) as debt:
            if debt is None:
                continue
            click.echo(
                _(
                    "Finishing downstream derivation an earlier command did not complete: "
                    "{kind}, {count:,} symbols, owed since {since}"
                ).format(kind=debt.kind, count=len(debt.symbols), since=debt.created_at[:19]),
                err=True,
            )
            result: dict = {"status": "success"}
            if debt.kind == "daily_bars":
                debt.settled = _bar_derives(cfg, result, debt.symbols, debt.spans)
            elif debt.kind != "corporate_actions":
                from cnequity.storage.repairs.session_decisions import refresh

                summary = _follow_lineage(
                    result,
                    lambda d=debt: {"refreshed": refresh(cfg, d.kind, [s[0] for s in d.spans])},
                )
                result["adj_factors_sync"] = summary
                debt.settled = "error" not in summary
            else:
                summary = _follow_lineage(result, lambda d=debt: _action_derives(cfg, d.symbols))
                result["adj_factors_sync"] = summary
                debt.settled = "error" not in summary
            suspension = result.get("trading_status_derive", {})
            windows = suspension.get("windows", [suspension] if suspension else [])
            outcomes.append(
                {
                    "kind": debt.kind,
                    "symbols": len(debt.symbols),
                    "owed_since": debt.created_at,
                    "settled": debt.settled,
                    "status": result.get("status"),
                    "adj_factors_sync": result["adj_factors_sync"],
                    "suspension_windows": [
                        {
                            key: window[key]
                            for key in ("run_id", "status", "input_gaps", "error")
                            if key in window
                        }
                        for window in windows
                    ],
                }
            )
    return outcomes


def _suspension_windows(
    spans: list[tuple[date, date, date]], tail_days: int
) -> list[tuple[date, date]]:
    """The suspension re-derive windows for changed month spans, overlaps merged.

    A halt shows only as a gap between two traded bars, so each window reaches
    back past its first changed month by the derive's own tail, and ends with
    its last changed month (never past the backfill window).
    """
    windows: list[tuple[date, date]] = []
    for first, last, window_end in sorted(spans):
        month_end = (last.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
        start, end = first - timedelta(days=tail_days), min(month_end, window_end)
        if windows and start <= windows[-1][1]:
            windows[-1] = (windows[-1][0], max(windows[-1][1], end))
        else:
            windows.append((start, end))
    return windows


def _sync_adj_factors(
    cfg, affected: list[str], *, realign: bool, input_label: str, rerun: str
) -> dict:
    """Derive factors for *affected*, then check each reaches its latest traded bar.

    Explicit lineage instead of hoping the next daily run notices: see
    `cnequity.derive.lineage`. *realign* keeps cached factors (bars changed,
    factors did not); otherwise the factors are refetched. A symbol left
    unsynchronized degrades the command.
    """
    from cnequity.cli.maintain_cmds import _published_derive
    from cnequity.derive.adj_factors import compute_adj_factors
    from cnequity.derive.lineage import verify_factor_sync

    click.echo(_("\nDeriving adjustment factors…"), err=True)
    with _published_derive(cfg, "adj_factors") as (outcome, output):
        derived = (
            compute_adj_factors(cfg, realign_symbols=affected, output=output)
            if realign
            else compute_adj_factors(cfg, refresh_symbols=affected, output=output)
        )
        outcome["factor_result"] = derived
        outcome["rows_written"] = derived.rows
        if derived.failed:
            outcome["status"] = "degraded"
    sync = verify_factor_sync(
        cfg, affected, failed=derived.failed, rows=derived.rows, verify_renames=realign
    )
    reasons = {"no_bars": _("no daily bars"), "cdr": "CDR"}
    skipped = ", ".join(
        f"{reasons[r]} {sum(v == r for v in sync.skipped.values())}"
        for r in reasons
        if r in sync.skipped.values()
    )
    click.echo(_("  Processed:          {value:,}").format(value=len(affected)), err=True)
    click.echo(_("  Updated:            {value:,}").format(value=len(sync.updated)), err=True)
    if sync.verified_renames:
        click.echo(
            _("  Verified under current codes (no legacy factors written): {value:,}").format(
                value=len(sync.verified_renames)
            ),
            err=True,
        )
    click.echo(
        _("  Skipped:            {value:,}").format(value=len(sync.skipped))
        + (_(" ({skipped})").format(skipped=skipped) if skipped else ""),
        err=True,
    )
    if sync.synchronized:
        click.echo(
            _("\n✓ {input_label} and adjustment factors are in sync").format(
                input_label=input_label
            ),
            err=True,
        )
    else:
        behind = sorted(sync.failed + sync.lagging)
        preview = ",".join(behind[:20])
        click.echo(
            _(
                "  Failed:             {value:,}\n  Missing latest bars: {value2:,}\n\n✗ Adjustment factors of {value3} symbols did not catch up with {input_label}; re-run: cne derive adj_factors or {rerun} {preview}"
            ).format(
                value=len(sync.failed),
                value2=len(sync.lagging),
                value3=len(behind),
                input_label=input_label,
                rerun=rerun,
                preview=preview,
            ),
            err=True,
        )
    summary = sync.as_dict()
    # A successful identity check cannot clear a degraded publication. Keep
    # the proof on the run too: scheduled maintenance has no backfill JSON.
    summary["status"] = outcome.get("status", "success")
    if not sync.synchronized and summary["status"] == "success":
        summary["status"] = "degraded"
    if sync.verified_renames and outcome.get("run_id"):
        from cnequity.orchestrator.manifest import Manifest

        Manifest(cfg.manifest_path, config=cfg).mutate_run_metadata(
            outcome["run_id"], lambda meta: meta.update(adj_factors_sync=summary)
        )
    return summary


def _derive_suspensions(cfg, start: date, end: date) -> dict:
    """Reconstruct suspensions over the bar window a backfill changed.

    Bar-gap suspensions are not part of the lean daily core: the daily
    `trading_status` snapshot records each session's halts. Only a change to
    bar history can reveal suspensions nobody snapshotted, so the derivation
    follows the command that changes it.
    """
    from cnequity.cli.maintain_cmds import _derive_trading_status

    summary = _derive_trading_status(cfg, start=start, end=end)
    click.echo(
        _(
            "\nRecomputed suspensions from the daily bars of {value}..{value2}: {value3:,} rows ({value4})"
        ).format(
            value=start.isoformat(),
            value2=end.isoformat(),
            value3=int(summary.get("rows_staged") or 0),
            value4=summary.get("status"),
        ),
        err=True,
    )
    return summary


def _backfill_plan(cfg, dataset, start, end, symbols, workers, repair_modes) -> dict:
    from cnequity.diagnostics.source_limits import effective_source_policy
    from cnequity.domain.datasets import history_mode_for
    from cnequity.domain.source_routes import source_family
    from equitylake_core.http_policy import cooldown_status

    spec = get_dataset(dataset)
    registered = {
        "primary": spec.sources.primary_source,
        "backup": spec.sources.backup_source,
        "backfill": spec.sources.backfill_source,
        "supplementary": list(spec.sources.supplementary_sources),
        "repair_only": list(spec.sources.repair_sources),
    }
    names = {
        name
        for name in (
            spec.sources.primary_source,
            spec.sources.backup_source,
            spec.sources.backfill_source,
            *spec.sources.supplementary_sources,
            *spec.sources.repair_sources,
        )
        if name
    }
    statuses = {}
    for name in sorted(names):
        family = source_family(name)
        statuses[name] = {
            "enabled": cfg.sources.get(name, True)
            and cfg.sources.get(family, True)
            and (not family.startswith("eastmoney") or cfg.sources.get("eastmoney", True))
            and (family != "tdx_protocol" or cfg.tdx_enabled),
            **cooldown_status(cfg.rate_limit_root, name),
            **effective_source_policy(cfg, name, names),
        }
    if dataset == "futures_trading_params":
        from cnequity.datasets.derivatives.params import dated_exchanges, selected_exchanges

        if run_flags_of(cfg).futures_rqdata:
            routing = {
                "selected": "rqdata",
                "local_file_configured": bool(cfg.futures_rqdata_params),
                "source_enabled": cfg.sources.get("rqdata", True),
                "exchanges": sorted(selected_exchanges(cfg)),
            }
        else:
            dated = dated_exchanges(cfg)
            routing = {
                "dated": sorted(dated),
                "settlement_margin_only": sorted(dated & {"DCE", "GFE"}),
                "excluded_from_replay": ["orders", "fees"],
            }
    elif dataset == "margin_trading":
        routing = {
            "selected": cfg.margin_trading_source,
            "source_enabled": statuses.get(cfg.margin_trading_source, {}).get("enabled"),
            "confidence": "configured",
        }
    elif dataset == "daily_bars" and symbols:
        routing = {
            "markets": {
                market: sorted(s for s in symbols if s.endswith(f".{market}"))
                for market in ("SH", "SZ", "BJ")
                if any(s.endswith(f".{market}") for s in symbols)
            },
            "confidence": "market-scope-only; actual fallback depends on gaps and source responses",
        }
    else:
        routing = {"confidence": "actual source depends on gaps, route policy and responses"}
    cold_minimum = None
    broad_tip = None
    if dataset == "daily_bars" and symbols:
        cold_minimum = sum(not s.endswith(".BJ") for s in symbols) + int(
            any(s.endswith(".BJ") for s in symbols)
        )
        scoped_history = start is not None and end is not None and start < end
        broad_tip = {
            "exchange": "skip"
            if scoped_history or sum(not s.endswith(".BJ") for s in symbols) <= 4
            else "eligible",
            "bse": "skip"
            if scoped_history or sum(s.endswith(".BJ") for s in symbols) <= 4
            else "eligible",
            "reason": "Explicit history or at most 4 symbols skips the whole-market snapshot; per-symbol requests are still bound by the shared rate limit",
        }
    return {
        "dataset": dataset,
        "data_root": str(cfg.data_root),
        "start": start,
        "end": end,
        "window_note": "Unspecified bounds come from the dataset's incremental watermark and history capability; planning creates no watermark and makes no network request",
        "symbols": symbols,
        "scope": f"explicit {len(symbols)} symbols"
        if symbols
        else "dataset default scope, possibly the whole market",
        "fetch_semantics": spec.fetch_semantics,
        "history_mode": history_mode_for(spec, cfg),
        "history_note": (
            "The source only has a current snapshot; history requests report the capability limit normally, keep existing data and give a daily collection plan"
            if history_mode_for(spec, cfg) == "snapshot_only"
            else "Ranges beyond the source's capability are recorded as coverage gaps; running fetches whatever range the source can still provide"
        ),
        "registered_sources": registered,
        "source_status": statuses,
        "routing": routing,
        "repair_modes": repair_modes,
        "workers": workers,
        "checkpoint": {"watermark": _watermark(cfg, dataset)},
        "margin_source": cfg.margin_trading_source if dataset == "margin_trading" else None,
        "source_note": "The registered source describes capability; per-market routing and explicit repair modes are in the fetch guide, and the actual source is written into the data rows",
        "chunk_symbols": spec.backfill.backfill_chunk_symbols,
        "chunk_days": spec.backfill.backfill_chunk_days,
        "earliest_available": spec.history_bounds(shanghai_today(), cfg)[0],
        "requests": None,
        "cold_request_lower_bound": cold_minimum,
        "broad_tip_snapshots": broad_tip,
        "tdx_history_window": {
            "strategy": "exponential-bracket-binary-seek-then-scan",
            "applies_when": "TDX K-line backfill whose end is before the latest full page; other sources keep their own strategies",
            "cost": "Per symbol: logarithmic locating pages + target window pages; after jumping, one extra check of the latest page",
            "limits": "Limited to history the source still keeps; unknown dates fall back to sequential reads, and a failure commits none of that symbol's partial results",
        }
        if dataset in {"daily_bars", "index_bars", "minute_bars", "minute_bars_5m"}
        else None,
        "cost_note": "Paging, gaps and caches decide the request count; a one-day window is not one request. Verify with a few --symbols first",
        "pacing_seconds": cfg.source_intervals,
        "rate_limit_root": str(cfg.rate_limit_root),
        "writes": False,
    }


def _derivatives_followup(dataset: str) -> list[str]:
    if dataset in {"futures_bars", "futures_contracts"}:
        return ["futures_contracts", "compact", "derive_futures_continuous", "derive_option_greeks"]
    return ["option_contracts", "compact", "derive_option_greeks"]


def _derivatives_plan(cfg, dataset, start_str, end_str, symbols_str) -> dict:
    from cnequity.datasets.derivatives import shfe
    from cnequity.datasets.derivatives.dce_sina import candidate_codes
    from cnequity.datasets.derivatives.registry import capabilities, enabled_exchanges, reader
    from cnequity.query.calendar import list_trading_dates

    start = parse_date_option(start_str, "--start")
    end = parse_date_option(end_str, "--end") or shanghai_today()
    if start and start > end:
        raise click.ClickException(_("--start must be on or before --end"))
    if symbols_str:
        _override_scope(
            cfg, dataset, [s.strip().upper() for s in symbols_str.split(",") if s.strip()]
        )
    kind = "options" if dataset.startswith("option_") else "futures"
    routes = []
    for exchange in enabled_exchanges(cfg):
        route = reader(cfg, exchange)
        floor = route.first_session(kind)
        if floor is None:
            routes.append({"exchange": exchange, "supported": False})
            continue
        lo = max(start or floor, floor)
        days = list_trading_dates(cfg, lo, end) if lo <= end else []
        reference_cost = (
            len(days) if route.fetch_reference is not None and route.reference_history else 0
        )
        if dataset.endswith("_contracts"):
            cost = (
                reference_cost
                if (start_str or end_str)
                else (1 if route.fetch_reference is not None else 0)
            )
        elif exchange == "DCE" and cfg.futures_dce_route == "sina":
            cost = len({code for day in days for code in candidate_codes(day)}) + 3
        else:
            cost = len(days) * (17 if exchange == "DCE" and kind == "options" else 1)
            if exchange == "SHF" and dataset == "futures_bars":
                cost += sum(
                    shfe.INE_FIRST_SESSION <= day <= shfe.INE_DIRECT_LAST_SESSION for day in days
                )
        if dataset.endswith("_contracts") and exchange == "GFE" and not (start_str or end_str):
            cost = None
        routes.append(
            {
                "exchange": exchange,
                "supported": True,
                "start": lo,
                "end": end,
                "sessions": len(days),
                "cold_request_estimate": cost,
                "reference_requests_upper_bound": reference_cost
                if (start_str or end_str)
                else (None if exchange == "GFE" else (1 if route.fetch_reference else 0)),
                "reference_budget_note": "GFEX current snapshot needs one product-list request plus one request per product; no fixed upper bound"
                if exchange == "GFE"
                else "one reference file per observed session",
            }
        )
    return {
        "dataset": dataset,
        "routes": routes,
        "source_capabilities": capabilities(),
        "refresh": bool(run_flags_of(cfg).derivatives_refresh),
        "cache": "Persistent response cache; skipped only when the receipt matches. The quote budget excludes retries; reference files list an upper bound separately (read only on dates with quotes). Actual cache hits must be checked against the full request key",
        "pacing_seconds": {"futures_exchange": 1.0, "sina": 0.3, **cfg.source_intervals},
        "followup_steps": _derivatives_followup(dataset),
        "quality": "A finished resume does not mean the whole market is complete; DCE via Sina lacks zero-volume days, and option arbitrage lacks synchronized order books",
        "writes": False,
    }


def _degraded(status) -> bool:
    """Whether *status* is ``degraded`` in any spelling a result may carry."""
    from cnequity.orchestrator.outcomes import RunStatus, run_status

    try:
        return run_status(status)[0] == RunStatus.DEGRADED
    except ValueError:
        return False


def retry_recent_owed(cfg, dataset: str, trade_date: date) -> dict:
    """The daily run's pass over *dataset*'s recently owed keys.

    The coverage planner's gaps over the last ``SYNC_DAYS`` are repaired the
    way ``cne backfill --outstanding`` repairs them.
    Older debt is left to that command: a backlog must never make the daily
    run take hours. The config's backfill window is put back afterwards.
    """
    from datetime import timedelta

    from cnequity.quality import planned_coverage

    since = trade_date - timedelta(days=planned_coverage.SYNC_DAYS)
    return _retry_planned_keys(cfg, dataset, trade_date, since)


def _coverage_result(filled: int, remaining: int) -> dict:
    return {
        "coverage_status": "partial" if remaining else "complete",
        "publication_status": "partial"
        if filled and remaining
        else "published"
        if filled
        else "unchanged",
        "usable_result": bool(filled or not remaining),
    }


def _retry_planned_keys(cfg, dataset: str, trade_date: date, since: date) -> dict:
    """The daily retry: the planner's owed keys, planned again after the passes."""
    from cnequity.quality import planned_coverage

    keys = planned_coverage.gap_keys(cfg, dataset, trade_date)
    rows = [{"symbol": symbol, "trade_date": day.isoformat()} for symbol, day in keys]
    previous = backfill_of(cfg)
    try:
        result = _repair_outstanding(cfg, dataset, 1, since=since, owed_rows=rows)
    finally:
        object.__setattr__(cfg, "backfill_window", previous)
    left = planned_coverage.gap_keys(cfg, dataset, trade_date) if rows else []
    filled = len(set(keys) - set(left))
    status = result.get("status")
    if status != "failed" or filled:
        status = "degraded" if left or status == "degraded" else "success"
    return {
        **result,
        "status": status,
        "since": since.isoformat(),
        "planner_keys": len(keys),
        "outstanding": {"before": len(keys), "filled": filled, "still_owed": len(left)},
        **_coverage_result(filled, len(left)),
    }


def _repair_outstanding(
    cfg,
    dataset: str,
    workers: int,
    *,
    since: date | None = None,
    until: date | None = None,
    owed_rows: list[dict] | None = None,
) -> dict:
    """:func:`_repair_passes`, with revision retention applied once at the end."""
    with retention_once(cfg) as retention:
        result = _repair_passes(
            cfg, dataset, workers, since=since, until=until, owed_rows=owed_rows
        )
    result.update(retention)
    return result


def _repair_passes(
    cfg,
    dataset: str,
    workers: int,
    *,
    since: date | None = None,
    until: date | None = None,
    owed_rows: list[dict] | None = None,
) -> dict:
    """Repair the owed keys a year at a time and close with truthful remaining coverage.

    The keys are what the coverage planner owes (*owed_rows* names them
    instead). With *since*, only keys of that day or later are repaired;
    earlier ones stay owed. What is still owed afterwards is planned again.
    """
    from collections import defaultdict

    from cnequity.orchestrator.manifest import Manifest
    from cnequity.steps.bars.bar_scope import _last_final_session

    planned = owed_rows is None
    owed = _planned_owed_rows(cfg, dataset, since, until) if planned else owed_rows
    if since is not None:
        owed = [row for row in owed if str(row.get("trade_date") or "") >= since.isoformat()]
    if until is not None:
        owed = [row for row in owed if row["trade_date"] <= until.isoformat()]
    if not owed:
        return {
            "dataset": dataset,
            "status": "success",
            "outstanding": {"before": 0, "filled": 0, "still_owed": 0} if until else 0,
            "note": "nothing owed",
        }

    # A key for a session that has not closed yet would make its whole monthly
    # pass fail the finality guard, and every other key in that month with it:
    # one 2026-09-18 key held back 242 owed sessions at 03:36 Shanghai. It stays
    # on the ledger for a later run rather than blocking today's repair.
    final = _last_final_session().isoformat() if dataset == "daily_bars" else None
    buckets: dict[str, set[str]] = defaultdict(set)
    days_in: dict[str, list[str]] = defaultdict(list)
    bar_keys: dict[str, set[tuple[str, str]]] = defaultdict(set)
    deferred = 0
    for row in owed:
        symbol, day = row.get("symbol"), row.get("trade_date")
        if not symbol or not day:
            continue
        if final and day > final:
            deferred += 1
            continue
        # A year per pass: each pass has a fixed cost (a run, a publish), and
        # old keys spread thinly over many months paid it once per month.
        buckets[day[:4]].add(symbol)
        days_in[day[:4]].append(day)
        if dataset == "daily_bars":
            bar_keys[day[:4]].add((symbol, day))
    if deferred:
        click.echo(
            _(
                "[{dataset}] {deferred} keys belong to sessions not yet settled; they stay owed for a later run"
            ).format(dataset=dataset, deferred=deferred),
            err=True,
        )
    if not buckets:
        return {
            "dataset": dataset,
            "status": "degraded" if until else "success",
            "outstanding": {"before": len(owed), "filled": 0, "still_owed": len(owed)}
            if until
            else len(owed),
            "gap_sample": owed[:20],
            "note": "every owed key is for a session that is not final yet",
        }

    click.echo(
        _(
            "[{dataset}] owes {value} keys across {value2} symbols; repairing in {value3} yearly batches"
        ).format(
            dataset=dataset,
            value=len(owed),
            value2=len({r["symbol"] for r in owed}),
            value3=len(buckets),
        ),
        err=True,
    )
    failures: list[str] = []
    followups: list[dict] = []
    lineage_degraded = False
    # Bars changed by the passes; their factors and suspensions are derived
    # once after the last pass rather than after each month.
    changed: set[str] = set()
    spans: list[tuple[date, date, date]] = []
    rows_written = 0
    passes = 0
    filled = 0
    fatal = False
    for index, year in enumerate(sorted(buckets), start=1):
        symbols = sorted(buckets[year])
        lo, hi = min(days_in[year]), max(days_in[year])
        click.echo(
            _("[{dataset}] {index}/{value} {year}: {value2} symbols {lo}..{hi}").format(
                dataset=dataset,
                index=index,
                value=len(buckets),
                year=year,
                value2=len(symbols),
                lo=lo,
                hi=hi,
            ),
            err=True,
        )
        set_backfill(
            cfg,
            symbols=symbols,
            start=date.fromisoformat(lo),
            end=date.fromisoformat(hi),
            workers=workers,
        )
        window = (backfill_of(cfg).start, backfill_of(cfg).end)
        before = _bar_fingerprint(cfg, window) if dataset == "daily_bars" else None
        # Sources may return the entire range for each symbol. Only the exact
        # debts in this pass may replace bars, even on a later staging recovery.
        keys = sorted(bar_keys[year]) if dataset == "daily_bars" else None
        with backfill_override(cfg, owed_bar_keys=keys):
            out = _backfill_once(cfg, dataset)
        rows_written += int(out.get("rows_written") or 0)
        if before is not None:
            # Judged by what was published, not by the pass's status: a failed
            # pass can still have published the rows it fetched.
            from cnequity.derive.lineage import changed_bar_scope

            affected, first, last = changed_bar_scope(before, _bar_fingerprint(cfg, window))
            if affected:
                changed.update(affected)
                spans.append((first, last, window[1]))
        passes += 1
        if out.get("status") not in ("success", "degraded"):
            failures.append(f"{year}: {out.get('status')}")
        # Each pass publishes what it fetched, so interrupting this costs only
        # the pass in flight; the planner owes what is still missing.
        if out.get("status") == "failed" and out.get("run_id"):
            aggregate = Manifest(cfg.manifest_path).aggregate_run_status(out["run_id"])
            if aggregate["core_failures"] or not aggregate["source_failures"]:
                fatal = True
                break

    if changed:
        lineage: dict = {"status": "success", "rows_written": rows_written}
        summary = _follow_lineage(
            lineage, lambda: _bar_lineage(cfg, lineage, sorted(changed), spans)
        )
        followups.append(
            {
                "months": sorted({f"{span[0]:%Y-%m}" for span in spans}),
                **summary,
                **{
                    k: lineage[k]
                    for k in ("adj_factors_sync", "trading_status_derive")
                    if k in lineage
                },
            }
        )
        lineage_degraded = lineage.get("status") in {"failed", "degraded"}
    remaining = []
    if planned:
        wanted = {(row["symbol"], row["trade_date"]) for row in owed}
        left = {
            (row["symbol"], row["trade_date"])
            for row in _planned_owed_rows(cfg, dataset, since, until)
        }
        remaining = [row for row in owed if (row["symbol"], row["trade_date"]) in left][:20]
        filled = len(wanted - left)
        settled = {"before": len(wanted), "filled": filled, "still_owed": len(wanted & left)}
    else:
        # The caller plans again for what is still owed.
        settled = {"before": len(owed), "filled": 0, "still_owed": 0}
    return {
        "dataset": dataset,
        "status": "failed"
        if fatal or (failures and not filled)
        else "degraded"
        if settled["still_owed"]
        else "degraded"
        if lineage_degraded
        else "success",
        "passes": passes,
        "failed_passes": failures,
        "followups": followups,
        "outstanding": settled,
        "gap_sample": remaining,
        "result_schema_version": 2,
        "execution_status": "failed" if fatal or (failures and not filled) else "completed",
        **_coverage_result(filled, settled["still_owed"]),
    }


def _planned_owed_rows(
    cfg, dataset: str, since: date | None = None, until: date | None = None
) -> list[dict]:
    """The planner's gaps in the requested window, inclusive."""
    from cnequity.quality.planned_coverage import owed_cells

    rows = [
        {"symbol": symbol, "trade_date": day.isoformat()}
        for symbol, day in owed_cells(cfg, dataset, since, until or shanghai_today())
    ]
    if until is not None:
        rows.sort(key=lambda row: (row["trade_date"], row["symbol"]))
    return rows


# Datasets whose universe comes from a config block rather than from
# `instruments`, and the block that holds it. `cne backfill --symbols` and the
# horizon guard both need to name the right one — telling a trade_ticks user to
# narrow `[minute_bars].scope` sends them to edit a setting that does nothing.
SCOPED_DATASETS: dict[str, str] = {
    "minute_bars": "minute_bars",
    "minute_bars_5m": "minute_bars",
    "trade_ticks": "trade_ticks",
}


def _require_capture_enabled(cfg, dataset: str) -> None:
    """Refuse a backfill of an opt-in capture that is off.

    Its step returns early when the config leaves it off, so the run used to
    report success with 0 rows and no reason.
    """
    block = SCOPED_DATASETS.get(dataset)
    if block is None or getattr(cfg, f"{block}_enabled", True):
        return
    raise click.ClickException(
        _(
            "{dataset} capture is off ([{block}].enabled = false), so this backfill would fetch nothing. Set [{block}].enabled = true in the config, or name the symbols for a one-off pull with --symbols."
        ).format(dataset=dataset, block=block)
    )


def _override_scope(cfg, dataset: str, symbols: list[str]) -> None:
    """Point *dataset* at exactly *symbols* for this run only.

    Enabling as well as scoping: a one-off `--symbols` pull should not also
    require flipping the config's `enabled` flag first, and the capture steps
    return early when it is false.
    """
    block = SCOPED_DATASETS.get(dataset)
    if block is None:
        raise click.ClickException(
            _(
                "--symbols only applies to datasets with a scope in the config ({value}); {dataset} does not support overriding the scope by symbol."
            ).format(value=", ".join(sorted(SCOPED_DATASETS)), dataset=dataset)
        )
    setattr(cfg, f"{block}_enabled", True)
    setattr(cfg, f"{block}_scope", "watchlist")
    setattr(cfg, f"{block}_symbols", symbols)
    # The ceiling exists to stop an unnoticed full-market sweep, not to second
    # guess a list the user just typed out by hand.
    if block == "trade_ticks":
        cfg.trade_ticks_max_symbols = max(cfg.trade_ticks_max_symbols, len(symbols))
    frequency = get_dataset(dataset).intraday_frequency
    if frequency and frequency not in cfg.minute_bars_frequencies:
        cfg.minute_bars_frequencies = [*cfg.minute_bars_frequencies, frequency]


def _finish_backfill_run(engine, result: dict) -> dict:
    """Compact this run's staging, then close the run out."""
    run_id = result["run_id"]
    # Compact partial sweeps too, including failed ones. `compact` only ever
    # drains the *current* run's staging, so skipping it here would strand
    # every row the sweep did fetch before the failure — measured in
    # production: a walk_day_backfill window that flushed 21 clean days to
    # staging before an exception on day 22 still lost all 21, because this
    # used to skip compact on status=="failed". A run with nothing staged
    # compacts to a no-op (`step_compact` only touches datasets with files
    # under this run_id), so there is no cost to always trying.
    # Through the engine, not step_compact directly: the recorded compact
    # batch is what later lets `cne run clean` release this run's staging.
    result["compact"] = engine.run_step(
        "compact",
        shanghai_today(),
        run_id,
        {"audit_findings": list(result.pop("audit_findings", None) or ())},
    )
    compact_status = result["compact"].get("status", "success")
    aggregate = (
        engine.manifest.aggregate_run_status(run_id)
        if hasattr(engine.manifest, "aggregate_run_status")
        else {}
    )
    if aggregate.get("results"):
        result["status"] = aggregate["status"]
    if compact_status == "failed" or result["status"] == "failed":
        result["status"] = "failed"
    elif _degraded(compact_status) or _degraded(result["status"]):
        result["status"] = "degraded"
    engine.manifest.finish_run(
        run_id,
        result["status"],
        rows_read=result.get("rows_read", 0),
        rows_written=result.get("rows_written", 0),
        error_message="one or more steps failed" if result["status"] == "failed" else None,
    )
    if hasattr(engine, "_public_outcome"):
        result.update(engine._public_outcome(run_id))
    persisted = engine.manifest.get_run(run_id) if hasattr(engine.manifest, "get_run") else None
    if persisted is not None:
        result["status"] = persisted["status"]
    # Test doubles stand in for the engine and have no lake config. A real
    # engine always does; retention is a no-op unless the config asks for it.
    config = getattr(engine, "config", None)
    if config is not None:
        attach_revision_retention(config, result)
    return result


def _run_had_step_failure(engine: JobEngine, run_id: str) -> bool:
    """Whether a step in *run_id* actually failed, whatever tier softened it.

    ``aggregate_run_status`` deliberately reports a *run* as degraded rather
    than failed when the step that raised was not core: in the daily job the
    other datasets still landed and the lake stays usable. A single-dataset
    sweep has no such consolation — that one dataset is the entire job — and
    35 of the registered steps are non-core, so reading the run tier here let
    `cne backfill` print ``"status": "success"`` and exit 0 for a sweep whose
    every slice had raised.
    """
    aggregate = engine.manifest.aggregate_run_status(run_id)
    if "status" in aggregate:
        return aggregate["status"] == "failed"
    return bool(aggregate["core_failures"]) or any(
        item["status"] in {"failed", "blocked"} for item in aggregate["degraded_results"]
    )


def _source_limited_slice(engine, run_id: str) -> bool:
    """An unusable source slice does not cancel independent later slices."""
    result = (
        engine.manifest.aggregate_run_status(run_id)
        if hasattr(engine.manifest, "aggregate_run_status")
        else {}
    )
    return bool(result.get("source_failures")) and not result["core_failures"]


def _recover_compactable_backfill_staging(engine: JobEngine, dataset: str) -> list[str]:
    """Compact staged rows left by an interrupted terminal backfill run.

    A process killed after a step flushed a batch has no chance to execute the
    normal ``_finish_backfill_run`` path. The next invocation used to start a
    fresh run while leaving those rows invisible in staging, so checkpointed
    positive facts were fetched again and the old run became a permanent
    staging leak. Terminal runs with staged files are safe to compact here: the
    regular compact gate still protects incomplete worker batches, and coverage
    receipts remain gated by their versioned checkpoint.
    """
    from cnequity.orchestrator.compact_gate import compact_allowed
    from cnequity.storage import StagingWriter

    config = getattr(engine, "config", None)
    if config is None:  # lightweight engine doubles in CLI/unit tests
        return []
    # A hard-killed worker leaves its manifest row as ``running``. Reconcile
    # stale rows before selecting recovery candidates; otherwise their staged
    # facts stay invisible and the next retry fetches already checkpointed
    # symbols again. Active runs remain protected by the per-run lock.
    reconciled = engine.manifest.reconcile_orphaned_runs(
        stale_after_seconds=config.batch_stale_seconds,
        locks_root=config.meta_root,
    )
    if reconciled.get("runs_closed"):
        logging.getLogger(__name__).warning(
            "Reconciled %d orphaned backfill run(s) before staging recovery",
            reconciled["runs_closed"],
        )
    writer = StagingWriter(config.staging_root)
    recovered: list[str] = []
    for run in engine.manifest.list_runs("backfill"):
        run_id = str(run["run_id"])
        # Name the in-flight states, not the terminal ones. Listing the
        # terminal spellings is how `degraded` — a status this same release
        # taught the engine to return — came to be skipped here, leaving the
        # staged rows of exactly the runs most likely to have some.
        if run["status"] in ("running", "stale"):
            continue
        batches = engine.manifest.get_batches_for_run(run_id)
        # A compact that published with warnings is as done as a clean one.
        # Reading only ``success`` replayed such runs' staging on every later
        # backfill and republished rows a repair had since removed (920021.BJ).
        if any(
            batch["dataset"] == "compact" and batch["status"] in ("success", "degraded")
            for batch in batches
        ):
            continue
        if not writer.list_run_files(dataset, run_id):
            continue
        # A failed blocking batch cannot be published by compact. Replaying
        # compact on every later backfill only rescans the same immutable
        # partitions before the gate rejects it; leave staging and failure
        # evidence untouched until its batch is actually resolved.
        allowed, incomplete = compact_allowed(
            engine.manifest,
            run_id,
            dataset,
            stale_after_seconds=config.batch_stale_seconds,
        )
        if not allowed:
            logging.getLogger(__name__).info(
                "Skipped staged %s from run %s: %d blocking batch(es) remain",
                dataset,
                run_id,
                incomplete,
            )
            continue
        result = engine.run_step("compact", shanghai_today(), run_id)
        if result.get("status") == "success":
            recovered.append(run_id)
            logging.getLogger(__name__).info(
                "Recovered staged %s from interrupted backfill run %s before retry",
                dataset,
                run_id,
            )
    return recovered


def _run_delisted_profile(cfg, since: date) -> dict:
    """Run the delisted profile through one manifest and compact path."""
    from cnequity.orchestrator.outcomes import step_outcome
    from cnequity.orchestrator.registry import get_step
    from cnequity.steps.delisted import backfill_delisted_bars

    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run(
        "delisted_backfill", {"since": since.isoformat(), "profile": "delisted"}
    )
    try:
        result = backfill_delisted_bars(cfg, run_id, since)
        engine._record_step_result(
            name="daily_bars",
            entry=get_step("daily_bars"),
            run_id=run_id,
            status=result.get("status", "success"),
            out=result,
        )
        compact_out = engine.run_step("compact", shanghai_today(), run_id)
    except (KeyboardInterrupt, SystemExit):
        engine.manifest.interrupt_run(run_id, error_message="delisted recovery interrupted")
        raise
    except Exception as exc:
        engine.manifest.finish_run(run_id, "failed", error_message=str(exc))
        raise
    complete = (
        result.get("status", "success") == "success"
        and compact_out.get("status", "success") == "success"
    )
    run_status = "success" if complete else "degraded"
    if compact_out.get("status") in {"failed", "blocked"} or step_outcome(
        result.get("status", "success"), result
    ).execution_status in {"failed", "interrupted"}:
        run_status = "failed"
    error_message = None if complete else "delisted recovery has unresolved targets"
    engine.manifest.finish_run(
        run_id,
        run_status,
        rows_read=result.get("rows_read", 0),
        rows_written=result.get("rows_written", 0),
        error_message=error_message,
    )
    payload = {
        "run_id": run_id,
        **result,
        "status": run_status,
        "compact": compact_out,
        **engine._public_outcome(run_id),
    }
    attach_revision_retention(cfg, payload)
    return payload


def _run_shfe_annual_archive(
    cfg,
    dataset: str,
    path: Path,
    year: int,
    *,
    start: date | None,
    end: date | None,
    source_url: str | None,
    downloaded_at: str | None = None,
) -> dict:
    """Keep an explicit partial-field import in the normal run/compact ledger."""
    from cnequity.steps.derivative_archive import import_shfe_annual

    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run(
        "shfe_annual_import",
        {
            "dataset": dataset,
            "year": year,
            "archive": str(path),
            "start": str(start) if start else None,
            "end": str(end) if end else None,
            "partial_fields_accepted": True,
        },
    )
    try:
        result = import_shfe_annual(
            cfg,
            run_id,
            dataset,
            path,
            year=year,
            start=start,
            end=end,
            source_url=source_url,
            downloaded_at=downloaded_at,
        )
        compact = engine.run_step("compact", shanghai_today(), run_id)
        status = result["status"]
        if compact.get("status") == "failed":
            status = "failed"
        elif _degraded(compact.get("status")) and status == "success":
            status = "degraded"
    except Exception as exc:
        engine.manifest.finish_run(run_id, "failed", error_message=str(exc))
        raise
    engine.manifest.finish_run(
        run_id,
        status,
        rows_read=result["rows_read"],
        rows_written=result["rows_written"],
        error_message="annual archive has unresolved members or rows"
        if status != "success"
        else None,
    )
    payload = {"run_id": run_id, **result, "status": status, "compact": compact}
    attach_revision_retention(cfg, payload)
    return payload


def _require_known_dataset(dataset: str) -> str:
    """Reject a mistyped name with the near misses, not a ``KeyError`` dump.

    `cne backfill` takes a dataset, and the registry lookup that rejects an
    unknown one raised straight through the CLI — so a typo printed a Python
    traceback instead of telling the operator what to type.
    """
    from cnequity.domain.datasets import DATASETS

    # Registry names are lower case, and command names are already
    # case-insensitive, so a dataset typed in caps should resolve the same way.
    # Returns the canonical spelling for the caller to use from here on.
    canonical = dataset.lower()
    if canonical in DATASETS:
        return canonical
    close = difflib.get_close_matches(canonical, sorted(DATASETS), n=3)
    hint = _("Did you mean: {value}? ").format(value=", ".join(close)) if close else ""
    raise click.ClickException(
        _("Unknown dataset {dataset!r}. {hint}`cne status --datasets` lists every dataset.").format(
            dataset=dataset, hint=hint
        )
    )


def _run_backfill(cfg, dataset: str, start: date | None, end: date | None) -> dict:
    """Backfill one window, dispatching exactly as `cne backfill` does.

    Shared so `cne verify --repair` cannot drift into a second, subtly
    different backfill path — the chunking rules below are not incidental
    (see `_backfill_symbol_chunked`).
    """
    if start is not None:
        set_backfill(cfg, start=start)
    if end is not None:
        set_backfill(cfg, end=end)
    spec = get_dataset(dataset)
    if spec.backfill.backfill_chunk_symbols and start and end:
        return _backfill_symbol_chunked(
            cfg, dataset, start, end, spec.backfill.backfill_chunk_symbols
        )
    if spec.backfill.backfill_chunk_days and start and end:
        return _backfill_chunked(cfg, dataset, start, end, spec.backfill.backfill_chunk_days)
    return _backfill_once(cfg, dataset)


def _backfill_once(cfg, dataset: str) -> dict:
    # CNINFO range steps also protect direct step invocations with an internal
    # 31-day window, but the CLI must make each window a separate run so the
    # compact boundary drains staging before the next window is fetched.  If
    # no explicit range was supplied, an omitted --end means today.
    # `regulatory_events` is chunked alongside it for the same compact bound,
    # though it no longer fetches: it derives from the announcements already
    # indexed and clamps each slice to their range, so a floor that predates
    # the lake's own history costs a skipped slice, not a failed sweep.
    if dataset in {"announcement_index", "regulatory_events"}:
        start = backfill_of(cfg).start or date(2010, 1, 1)
        end = backfill_of(cfg).end or shanghai_today()
        return _backfill_chunked(
            cfg, dataset, start, end, get_dataset(dataset).backfill.backfill_chunk_days
        )
    engine = JobEngine(cfg)
    _recover_compactable_backfill_staging(engine, dataset)
    # Do not finish_run until after compact — otherwise a kill between the two
    # leaves status=success with no compact batch, and `cne run clean` cannot reclaim
    # staging that never reached curated (same ordering as delisted CLI).
    result = engine.run_job("backfill", steps=[dataset], backfill=True, finalize_run=False)
    return _finish_backfill_run(engine, result)


def _backfill_symbol_chunked(cfg, dataset: str, start: date, end: date, chunk_symbols: int) -> dict:
    """Backfill a tip-paged dataset as compacted symbol slices over [start, end].

    TDX intraday locates old windows by offset before scanning their pages.
    Chunking by symbol pays that positioning cost once per name, bounds compact
    memory, and makes an interruption cost only the current symbol batch.
    """
    from cnequity.steps.intraday import (
        _filter_all_scope_to_listed_symbols,
        resolve_scope,
    )

    symbols = resolve_scope(cfg)
    if (cfg.minute_bars_scope or "").strip() == "all":
        symbols = _filter_all_scope_to_listed_symbols(cfg, symbols, start, end)
    if not symbols:
        raise click.ClickException(
            _("{dataset}: the scope resolved to 0 symbols; check [minute_bars].scope").format(
                dataset=dataset
            )
        )

    engine = JobEngine(cfg)
    _recover_compactable_backfill_staging(engine, dataset)
    chunks: list[dict] = []
    failed_scopes: list[dict] = []
    usable = False
    status = "success"
    rows_read = rows_written = 0
    original_scope = cfg.minute_bars_scope
    original_symbols = list(cfg.minute_bars_symbols)
    set_backfill(cfg, start=start, end=end)
    try:
        for index in range(0, len(symbols), chunk_symbols):
            chunk = symbols[index : index + chunk_symbols]
            cfg.minute_bars_scope = "watchlist"
            cfg.minute_bars_symbols = chunk
            click.echo(
                _(
                    "[{dataset}] symbols {value}..{value2}/{value3} ({value4}..{value5}) window {start}..{end}"
                ).format(
                    dataset=dataset,
                    value=index + 1,
                    value2=index + len(chunk),
                    value3=len(symbols),
                    value4=chunk[0],
                    value5=chunk[-1],
                    start=start,
                    end=end,
                ),
                err=True,
            )
            result = engine.run_job("backfill", steps=[dataset], backfill=True, finalize_run=False)
            if _run_had_step_failure(engine, result["run_id"]):
                result["status"] = "failed"
            result = _finish_backfill_run(engine, result)
            usable |= bool(
                result.get("usable_result", result["status"] == "success")
                or result.get("rows_written")
            )
            rows_read += int(result.get("rows_read", 0))
            rows_written += int(result.get("rows_written", 0))
            chunks.append(
                {
                    "symbols_from": index + 1,
                    "run_id": result["run_id"],
                    "symbols_to": index + len(chunk),
                    "first_symbol": chunk[0],
                    "last_symbol": chunk[-1],
                    "start": start,
                    "end": end,
                    "status": result["status"],
                    "rows_written": result.get("rows_written", 0),
                    "fallback": result.get("fallback", []),
                }
            )
            if result["status"] == "failed":
                if _source_limited_slice(engine, result["run_id"]):
                    failed_scopes.append(chunks[-1])
                    status = "degraded"
                    continue
                status = "failed"
                break
            if _degraded(result["status"]) and status == "success":
                status = "degraded"
            if _degraded(result["status"]):
                failed_scopes.append(chunks[-1])
    finally:
        cfg.minute_bars_scope = original_scope
        cfg.minute_bars_symbols = original_symbols

    return {
        "dataset": dataset,
        "status": status,
        "rows_read": rows_read,
        "rows_written": rows_written,
        "chunks": chunks,
        "failed_scopes": failed_scopes,
        "usable_result": usable,
        "fallback": [option for chunk in chunks for option in chunk["fallback"]],
        "result_schema_version": 2,
        "execution_status": "failed" if status == "failed" else "completed",
        "coverage_status": "unknown" if status == "success" else "partial",
        "publication_status": "partial"
        if status != "success" and usable
        else "published"
        if rows_written
        else "unchanged",
        "resume_from_symbol": (
            chunks[-1]["first_symbol"] if status == "failed" and chunks else None
        ),
    }


def _backfill_chunked(cfg, dataset: str, start: date, end: date, chunk_days: int) -> dict:
    """Run the backfill as a sequence of compacted date slices.

    One run for the whole window would stage more than compact can hold in
    memory (it reads every staging file of a run into one frame). Slicing also
    means a kill costs the current slice rather than the whole sweep: every
    earlier slice is already in curated.

    Do **not** use this for tip-paged intraday sources — see
    ``_backfill_symbol_chunked``.
    """
    engine = JobEngine(cfg)
    _recover_compactable_backfill_staging(engine, dataset)
    slices: list[dict] = []
    failed_scopes: list[dict] = []
    usable = False
    status = "success"
    rows_read = rows_written = 0
    cursor = start
    while cursor <= end:
        slice_end = min(cursor + timedelta(days=chunk_days - 1), end)
        set_backfill(cfg, start=cursor, end=slice_end)
        click.echo(
            _("[{dataset}] slice {cursor}..{slice_end}").format(
                dataset=dataset, cursor=cursor, slice_end=slice_end
            ),
            err=True,
        )
        result = engine.run_job("backfill", steps=[dataset], backfill=True, finalize_run=False)
        if _run_had_step_failure(engine, result["run_id"]):
            result["status"] = "failed"
        result = _finish_backfill_run(engine, result)
        usable |= bool(
            result.get("usable_result", result["status"] == "success") or result.get("rows_written")
        )
        rows_read += int(result.get("rows_read", 0))
        rows_written += int(result.get("rows_written", 0))
        slices.append(
            {
                "start": cursor,
                "run_id": result["run_id"],
                "end": slice_end,
                "status": result["status"],
                "rows_written": result.get("rows_written", 0),
                "fallback": result.get("fallback", []),
            }
        )
        if result["status"] == "failed":
            if _source_limited_slice(engine, result["run_id"]):
                failed_scopes.append(slices[-1])
                status = "degraded"
                cursor = slice_end + timedelta(days=1)
                continue
            status = "failed"
            break
        # `degraded` is an outcome, not a synonym for success: a slice the
        # source could not supply must not leave the sweep claiming it did.
        if _degraded(result["status"]) and status == "success":
            status = "degraded"
        if _degraded(result["status"]):
            failed_scopes.append(slices[-1])
        cursor = slice_end + timedelta(days=1)
    return {
        "dataset": dataset,
        "status": status,
        "rows_read": rows_read,
        "rows_written": rows_written,
        "slices": slices,
        "failed_scopes": failed_scopes,
        "usable_result": usable,
        "fallback": [option for part in slices for option in part["fallback"]],
        "result_schema_version": 2,
        "execution_status": "failed" if status == "failed" else "completed",
        "coverage_status": "unknown" if status == "success" else "partial",
        "publication_status": "partial"
        if status != "success" and usable
        else "published"
        if rows_written
        else "unchanged",
        "resume_from": slices[-1]["start"] if status == "failed" and slices else None,
    }


# --- Repairs and imports that run on the backfill machinery -------------------
#
@cli.group("import")
def import_group():
    """Import data from local files into the lake (offline)."""


@import_group.command("shfe-archive")
@click.argument("archive", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@config_option
@click.option(
    "--dataset",
    type=click.Choice(["futures_bars", "option_bars"]),
    required=True,
    help=N_("Which daily bars the annual package holds."),
)
@click.option(
    "--year", type=click.IntRange(2000, 2100), required=True, help=N_("Trading year it covers.")
)
@click.option(
    "--accept-partial-fields",
    is_flag=True,
    help=N_(
        "Accept that the annual package lacks fields only the daily files have; existing complete "
        "daily bars are not overwritten. Required."
    ),
)
@click.option("--url", default=None, help=N_("Optional: its original HTTPS URL on the SHFE site."))
@click.option(
    "--downloaded-at",
    default=None,
    help=N_("Optional: when it was downloaded, ISO 8601 with zone."),
)
@click.option("--start", "start_str", default=None, help=N_("Within --year: first day to import."))
@click.option("--end", "end_str", default=None, help=N_("Within --year: last day to import."))
@apply_option
def import_shfe_archive(
    archive,
    config_path,
    dataset,
    year,
    accept_partial_fields,
    url,
    downloaded_at,
    start_str,
    end_str,
    apply,
):
    """Import a Shanghai Futures Exchange annual ZIP of daily bars, offline and verified."""
    if not accept_partial_fields:
        raise click.ClickException(
            _(
                "The annual package lacks daily-file fields; --archive-year and --accept-partial-fields are required"
            )
        )
    if url:
        parsed_url = urlsplit(url)
        host = parsed_url.hostname or ""
        if parsed_url.scheme != "https" or not (
            host == "shfe.com.cn" or host.endswith(".shfe.com.cn")
        ):
            raise click.ClickException(_("--archive-url must be an HTTPS link on the SHFE website"))
    if downloaded_at:
        try:
            downloaded = datetime.fromisoformat(downloaded_at.replace("Z", "+00:00"))
        except ValueError as exc:
            raise click.ClickException(_("--archive-downloaded-at needs an ISO 8601 time")) from exc
        if downloaded.tzinfo is None:
            raise click.ClickException(_("--archive-downloaded-at must include a time zone"))
        downloaded_at = downloaded.isoformat()
    start = parse_date_option(start_str, "--start") if start_str else None
    end = parse_date_option(end_str, "--end") if end_str else None
    first, last = date(year, 1, 1), date(year, 12, 31)
    if (start and not first <= start <= last) or (end and not first <= end <= last):
        raise click.ClickException(_("--start/--end must fall inside --archive-year"))
    if start and end and start > end:
        raise click.ClickException(_("--start must not be after --end"))
    if not apply:
        emit_json(
            {
                "dataset": dataset,
                "archive": str(archive),
                "year": year,
                "start": str(start or first),
                "end": str(end or last),
                "mode": "offline_partial_fields",
                "existing_daily_rows": "protected",
                "network_requests": 0,
            },
            indent=2,
        )
        click.echo(_("Preview only; add --apply to run it."), err=True)
        return
    cfg = _cfg(config_path)
    attach_log_file(cfg, "shfe-annual-import")
    result = _run_shfe_annual_archive(
        cfg,
        dataset,
        archive,
        year,
        start=start,
        end=end,
        source_url=url,
        downloaded_at=downloaded_at,
    )
    emit_json(result, indent=2, default=str)
    if result["status"] != "success":
        raise click.ClickException(
            _(
                "The annual package has unverified members or rows; the valid slices and the gaps were saved"
            )
        )


@import_group.command("minute-bars")
@click.argument(
    "files",
    nargs=-1,
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
@config_option
@click.option(
    "--frequency",
    type=click.Choice(["1m", "5m"]),
    default="1m",
    show_default=True,
    help=N_("Bar frequency in the files: 1m goes to minute_bars, 5m to minute_bars_5m."),
)
@apply_option
def import_minute_bars_cmd(files, config_path, frequency, apply):
    """Import minute bars older than the source serves, from parquet or csv files.

    The files must follow `cne contract show minute_bars`: bars labelled by
    their closing minute (09:31 to 15:00), volume in shares, unadjusted
    prices. Each symbol-day is checked against daily_bars and accepted or
    rejected whole; days the source still serves and days the lake already
    holds are left alone. Without --apply this only reports what would happen.
    """
    from cnequity.steps.minute_import import ImportFileError, import_minute_bars

    cfg = _cfg(config_path)
    try:
        if apply:
            attach_log_file(cfg, "minute-import")
            result = _run_minute_import(cfg, list(files), frequency)
        else:
            result = import_minute_bars(cfg, None, list(files), frequency=frequency)
    except ImportFileError as exc:
        raise click.ClickException(str(exc)) from exc
    emit_json(result, indent=2, default=str)
    if result["status"] == "failed":
        raise click.ClickException(_("The import did not publish; see the run log"))
    if result["rejected_symbol_days"] or result["unkeyed_rows"]:
        click.echo(
            _(
                "{accepted} symbol-day(s) accepted, {rejected} rejected and {unkeyed} row(s) "
                "without a symbol or date; rejected_by_reason and rejected_samples say why."
            ).format(
                accepted=result["accepted_symbol_days"],
                rejected=result["rejected_symbol_days"],
                unkeyed=result["unkeyed_rows"],
            ),
            err=True,
        )
    if not apply:
        click.echo(_("Preview only; add --apply to run it."), err=True)


def _run_minute_import(cfg, files: list[Path], frequency: str) -> dict:
    """Stage what passes, then publish it through the normal compact step."""
    from cnequity.steps.minute_import import import_minute_bars

    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run(
        "minute_bars_import",
        {"frequency": frequency, "files": [str(path) for path in files]},
    )
    try:
        result = import_minute_bars(cfg, run_id, files, frequency=frequency)
        status = result["status"]
        compact = None
        if result["rows_written"]:
            compact = engine.run_step("compact", shanghai_today(), run_id)
            if compact.get("status") == "failed":
                status = "failed"
            elif _degraded(compact.get("status")) and status == "success":
                status = "degraded"
    except Exception as exc:
        engine.manifest.finish_run(run_id, "failed", error_message=str(exc))
        raise
    engine.manifest.finish_run(
        run_id,
        status,
        rows_read=result["rows_read"],
        rows_written=result["rows_written"],
        error_message="some symbol-days were rejected" if status == "warning" else None,
    )
    payload = {**result, "status": status, "compact": compact}
    attach_revision_retention(cfg, payload)
    return payload


def _backfill_financials_f10(config_path: str, request: BackfillRequest):
    """Fill the report periods from EastMoney's F10 statements, without the old reports.

    Only the facts the lake lacks are written (``steps.fundamentals._f10_backfill``);
    a plain backfill runs the results and DMSK reports first.
    """
    from cnequity.cli.ths_official_cmds import _staged_run
    from cnequity.datasets.financial_statement_items.eastmoney_legacy import _report_period_dates
    from cnequity.orchestrator.engine import JobEngine
    from cnequity.steps.fundamentals import _f10_backfill

    today = shanghai_today()
    end = request.end or today
    start = request.start or date(2001, 1, 1)
    if start > end:
        raise click.BadParameter(_("--start is after --end"), param_hint="--start")
    symbols = list(request.symbols) if request.symbols else None
    cfg = _cfg(config_path)
    authoritative = cfg.financial_statements_source == "f10"
    periods = _report_period_dates(end, start=start, end=end)
    if request.plan:
        emit_json(
            {
                "dataset": request.dataset,
                "source": "eastmoney_f10",
                "start": start.isoformat(),
                "end": end.isoformat(),
                "periods": len(periods),
                "items": "all" if authoritative else "items the old path lacks",
                "mode": "fill_missing_items",
            },
            indent=2,
        )
        return
    from cnequity.storage.free_space import require_free_space

    require_free_space(cfg)
    set_backfill(cfg, active=True, start=start, end=end, symbols=symbols, refetch=request.refetch)
    attach_log_file(cfg, "backfill-financial_statement_items-f10")
    with _staged_run(
        cfg,
        "eastmoney_f10_backfill",
        "f10-backfill",
        {"start": start.isoformat(), "end": end.isoformat()},
    ) as (run_id, outcome):
        result = _f10_backfill(cfg, today, run_id, authoritative=authoritative)
        outcome["result"] = result
    compact = None
    if int(result.get("rows_written", 0)) > 0 or result.get("context_updates"):
        compact = JobEngine(cfg).run_step(
            "compact", today, run_id, {"audit_findings": _findings_of(result)}
        )
    emit_json({"run_id": run_id, **result, "compact": compact}, indent=2, default=str)


def _findings_of(result: dict) -> list[dict]:
    return list((result.get("context_updates") or {}).get("audit_findings") or ())


def _backfill_financials_tdx_fin(config_path: str, request: BackfillRequest):
    """Fill the statement items the lake lacks from 通达信's quarterly packages."""
    from cnequity.cli.ths_official_cmds import _publish_staged, _staged_run
    from cnequity.datasets.financial_statement_items.tdx_fin import latest_periods
    from cnequity.steps.fundamentals import stage_financials_tdx_fin

    today = shanghai_today()
    end = request.end or today
    start = request.start or date(2001, 1, 1)
    if start > end:
        raise click.BadParameter(_("--start is after --end"), param_hint="--start")
    periods = latest_periods(end, count=4 * (end.year - start.year + 1))
    periods = sorted(p for p in periods if p >= f"{start.year}Q{(start.month - 1) // 3 + 1}")
    if request.plan:
        # It used to run here: `--source tdx_fin` was read before `--plan`.
        emit_json(
            {
                "dataset": request.dataset,
                "source": "tdx_fin",
                "start": start.isoformat(),
                "end": end.isoformat(),
                "periods": periods,
                "mode": "fill_missing_items",
            },
            indent=2,
        )
        return
    cfg = _cfg(config_path)
    attach_log_file(cfg, "backfill-financial_statement_items-tdx_fin")
    with _staged_run(
        cfg,
        "tdx_fin_backfill",
        "tdx-fin-backfill",
        {"start": start.isoformat(), "end": end.isoformat()},
    ) as (run_id, outcome):
        result = stage_financials_tdx_fin(cfg, run_id, today, periods=periods, gap_only=True)
        outcome["result"] = result
    compact = _publish_staged(cfg, run_id, result)
    emit_json({"run_id": run_id, **result, "compact": compact}, indent=2, default=str)
