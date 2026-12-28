"""Repairs of stored data, each published as a new retained revision."""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager

import click

from cnequity.cli import backfill_cmds
from cnequity.cli._root import cli
from cnequity.cli._shared import (
    _cfg,
    apply_option,
    attach_log_file,
    comma_option,
    comma_values,
    config_option,
    parse_date_option,
)
from cnequity.i18n import N_, _
from cnequity.orchestrator.backfill_request import REPAIRS, BackfillRequest
from cnequity.progress import step_scope
from cnequity.terminal_log import configured_log_secrets, redact_log_text

logger = logging.getLogger(__name__)


def _emit(value: dict) -> None:
    click.echo(json.dumps(value, indent=2, ensure_ascii=False, default=str))


@contextmanager
def _maintenance(config, *, apply: bool = True, wait: float = 0):
    """Hold the lake for a maintenance command, waiting up to *wait* seconds for its users."""
    if not apply:
        yield
        return
    from contextlib import ExitStack

    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.lock import LockUnavailable, lake_maintenance

    with ExitStack() as stack:
        try:
            stack.enter_context(lake_maintenance(lake_root(config), timeout=wait))
        except LockUnavailable as exc:
            raise click.ClickException(
                _(
                    "Another cne process is reading or writing this lake ({detail}). Stop "
                    "`cne serve`, `cne mcp` and any query or scheduled run using it, then run "
                    "this again; nothing was changed."
                ).format(detail=exc)
            ) from exc
        yield


@cli.command("migrate")
@config_option
@click.option(
    "--apply",
    is_flag=True,
    help=N_("Run the owed migrations and record each result in meta/lake.json."),
)
@comma_option(
    "--only",
    "only",
    help=N_(
        "Comma-separated migration ids; runs them even when already recorded. "
        "Default: every migration this lake still owes."
    ),
)
@click.option("--json", "as_json", is_flag=True, help=N_("Output machine-readable JSON."))
def migrate(config_path: str, apply: bool, only: str | None, as_json: bool):
    """Preview pending lake migrations or select migration IDs with --only.

    \b
    --apply runs the selected migrations in registry order and records the result.
    --only can select an already recorded migration. Individual migrations can
    contact providers or remove superseded files. Use `cne upgrade` for the usual
    upgrade of an older lake.

    """
    from cnequity.storage.migrations import (
        MIGRATIONS,
        affected,
        owed,
        read_lake,
        record,
        require_supported_lake,
    )

    cfg = _cfg(config_path)
    attach_log_file(cfg, "migrate")
    require_supported_lake(cfg)
    by_id = {m.id: m for m in MIGRATIONS}
    only = comma_values(only, "--only")
    if only:
        unknown = sorted(set(only) - set(by_id))
        if unknown:
            raise click.BadParameter(
                _("unknown migration(s): {names}; known: {known}").format(
                    names=", ".join(unknown), known=", ".join(by_id)
                ),
                param_hint="--only",
            )
        chosen = [m for m in MIGRATIONS if m.id in only]
    else:
        chosen = owed(cfg)
    results: list[dict] = []
    failed = False
    if not chosen and not as_json:
        record_ = read_lake(cfg)
        created = record_.get("created_with")
        if created and not record_.get("migrations"):
            message = _(
                "Nothing owed: this lake was built by {version} and needs no migration."
            ).format(version=created)
        else:
            message = _(
                "Nothing owed: every migration this lake needs is recorded in meta/lake.json."
            )
        click.echo(message)
        return
    with _maintenance(cfg, apply=apply):
        for migration in chosen:
            logger.info(
                "starting migration %s (apply=%s)", migration.id, apply, extra={"file_only": True}
            )
            if not as_json:
                note = " (" + _("reads") + f" {_(migration.reads)})" if migration.reads else ""
                click.echo(f"--- {migration.id}: {_(migration.title)}{note}", err=True)
            try:
                with step_scope(f"migration {migration.id}"):
                    report = migration.apply(cfg, apply=apply)
            except Exception as exc:  # noqa: BLE001 — report it and stop; later ones may depend on it
                failed = True
                reason = redact_log_text(str(exc), configured_log_secrets(cfg))
                logger.exception("migration %s failed", migration.id, extra={"file_only": True})
                results.append({"id": migration.id, "error": f"{type(exc).__name__}: {reason}"})
                if not as_json:
                    click.echo(_("  failed: {exc}").format(exc=reason), err=True)
                break
            count = affected(report)
            if apply:
                record(cfg, migration, report)
            results.append({"id": migration.id, "affected": count, "report": report})
            if not as_json:
                if apply:
                    line = (
                        _("  applied: {count} row(s)") if count else _("  nothing to do; recorded")
                    )
                else:
                    line = _("  would change {count} row(s)") if count else _("  nothing to do")
                click.echo(line.format(count=count), err=True)
    if as_json:
        click.echo(json.dumps({"applied": apply, "migrations": results}, default=str, indent=2))
    elif not apply and not failed:
        click.echo(_("Preview only. Run `cne migrate --apply` to apply and record them."))
    if failed:
        raise SystemExit(1)


_UPGRADE_STAGES = {"repair": N_("repairing")}


@cli.command("upgrade")
@config_option
@click.option(
    "--apply",
    is_flag=True,
    help=N_("Upgrade the lake. Without it, only show what the upgrade would do."),
)
@click.option(
    "--no-backup",
    is_flag=True,
    help=N_("Skip the copy of the lake's records that is taken before upgrading."),
)
@click.option("--json", "as_json", is_flag=True, help=N_("Output machine-readable JSON."))
def upgrade(config_path: str, apply: bool, no_backup: bool, as_json: bool):
    """Upgrade a lake built by an earlier version.

    \b
    Preview the pending migrations. With --apply, back up the lake's records by
    default and run the migrations in order. To resume, rerun the command after
    addressing the reported problem. A lake built before 0.25.0 is upgraded by
    cnequity 0.25.x only.

    """
    import time

    from cnequity.ops import upgrade as upgrading
    from cnequity.storage.migrations import MIGRATIONS, format_migrations

    cfg = _cfg(config_path)
    attach_log_file(cfg, "upgrade")
    plan = upgrading.plan(cfg)
    titles = {m.id: m.title for m in (*format_migrations(cfg), *MIGRATIONS)}
    if as_json and not apply:
        _emit({**plan, "applied": False})
        return
    if not plan["needed"]:
        if as_json:
            _emit({"needed": False, "applied": False, "version": plan["version"]})
        else:
            click.echo(
                _("This lake is up to date with cnequity {version}; nothing to upgrade.").format(
                    version=plan["version"]
                )
            )
        return
    say = (lambda *args, **kwargs: None) if as_json else click.echo
    if plan["created_with"]:
        say(
            _("This lake was built by {built}; cnequity {version} needs {count} step(s):").format(
                built=plan["created_with"], version=plan["version"], count=len(plan["migrations"])
            )
        )
    else:
        say(
            _(
                "This lake was built by an earlier version; cnequity {version} needs {count} step(s):"
            ).format(version=plan["version"], count=len(plan["migrations"]))
        )
    for index, name in enumerate(plan["migrations"], 1):
        say(f"  {index}. {name}: {_(titles[name])}")
    if not apply:
        say(
            _(
                "Upgrade preview complete. Review the plan and your backup before running `cne upgrade --apply`."
            )
        )
        return

    with _maintenance(cfg, wait=upgrading.READERS_WAIT_SECONDS):
        backup = None if no_backup else upgrading.back_up(cfg)
        if backup is not None:
            say(_("Backed up the lake's records to {path}").format(path=backup))

        def progress(migration: str, stage: str, dataset: str) -> None:
            say(f"  [{migration}] {_(_UPGRADE_STAGES.get(stage, stage))} {dataset}".rstrip())

        started = time.monotonic()
        result = upgrading.run(cfg, progress)
    elapsed = int(time.monotonic() - started)
    took = f"{elapsed // 60}m {elapsed % 60}s" if elapsed >= 60 else f"{elapsed}s"
    if as_json:
        _emit({**result, "applied": True, "backup": backup, "seconds": elapsed})
    failed = next((item for item in result["migrations"] if "error" in item), None)
    if failed is not None:
        say(
            _(
                "Stopped at {name} after {took}: {error}\nThe steps before it are done and "
                "recorded; what this step had not finished is unchanged. Fix the cause, then "
                "run `cne upgrade --apply` again."
            ).format(name=failed["id"], took=took, error=failed["error"])
        )
        raise SystemExit(1)
    say(_("Upgraded in {took}.").format(took=took))
    say(
        _(
            "Next: restart `cne serve` and any running `cne mcp`. Scheduled jobs continue "
            "on their next run."
        )
    )


@cli.group(short_help=N_("Repair stored data: previews unless you pass --apply."))
def repair():
    """Repair stored data: previews by default; --apply verifies, publishes, and keeps the old version."""


@repair.command("financial-originals")
@config_option
@comma_option("--symbols", help=N_("Comma-separated stock symbols."))
@click.option(
    "--all-stocks", is_flag=True, help=N_("Use the lake stock catalogue; choose this or --symbols.")
)
@click.option(
    "--after",
    help=N_("Resume from the previous next_cursor (YEAR:SYMBOL); retry failures without a cursor."),
)
@click.option(
    "--quarter",
    type=click.Choice(["Q1", "Q2", "Q3", "Q4"]),
    default="Q4",
    show_default=True,
    help=N_(
        "Report period: Q2 is half-year and Q4 annual; income and cash flow use year-to-date figures only."
    ),
)
@click.option("--start-year", type=click.IntRange(min=2001), default=2016, show_default=True)
@click.option("--end-year", type=click.IntRange(min=2001), default=2024, show_default=True)
@click.option("--max-reports", type=click.IntRange(min=1), default=16, show_default=True)
@click.option(
    "--reparse",
    is_flag=True,
    help=N_(
        "Reparse existing original reports; unchanged facts retain their original observation times."
    ),
)
@click.option(
    "--refresh-sources",
    is_flag=True,
    help=N_(
        "Fetch complete CNINFO announcement queries and original periodic reports; replay archived sources by default."
    ),
)
@click.option(
    "--apply",
    is_flag=True,
    help=N_(
        "Append verifiable current-year figures from original reports; retain existing vintages and honest observation times."
    ),
)
def financial_originals(
    config_path: str,
    symbols: str | None,
    all_stocks: bool,
    after: str | None,
    quarter: str,
    start_year: int,
    end_year: int,
    max_reports: int,
    reparse: bool,
    refresh_sources: bool,
    apply: bool,
):
    """Recover consolidated statement items from original periodic reports; does not use comparative-period figures, and does not pass off today's collection as a historical observation."""
    from cnequity.cli._shared import comma_values
    from cnequity.storage.repairs.financial_originals import repair_financial_originals

    try:
        _emit(
            repair_financial_originals(
                _cfg(config_path),
                symbols=comma_values(symbols, "--symbols") if symbols else None,
                all_stocks=all_stocks,
                after=after,
                quarter=int(quarter[-1]),
                start_year=start_year,
                end_year=end_year,
                max_reports=max_reports,
                reparse=reparse,
                refresh_sources=refresh_sources,
                apply=apply,
            )
        )
    except (ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc


@repair.command("mark-lost")
@config_option
@click.argument("dataset")
@click.option("--start", required=True, help=N_("First day of the window (YYYY-MM-DD)."))
@click.option(
    "--end", default=None, help=N_("Last day of the window (YYYY-MM-DD); default: --start.")
)
@comma_option(
    "--symbols", default=None, help=N_("Comma-separated symbols, for a dataset owed per symbol.")
)
@click.option(
    "--reason",
    default=None,
    help=N_("Why the data can no longer be had; required, and kept with the record."),
)
@click.option(
    "--withdraw",
    is_flag=True,
    help=N_("Take back an earlier mark: the cells are owed again."),
)
@click.option(
    "--apply",
    is_flag=True,
    help=N_("Record it in the lake; without it, only report."),
)
def mark_lost(config_path, dataset, start, end, symbols, reason, withdraw, apply):
    """Record that owed cells of a dataset can no longer be had, so they are not asked again.

    Only cells still owed are marked. The reason is kept in the lake's answer
    ledger; the audit and the dataset list show it. Rows that arrive later
    cover the cell as usual.
    """
    from datetime import date

    from cnequity.storage.repairs.mark_lost import mark_lost as run

    try:
        first = date.fromisoformat(start)
        last = date.fromisoformat(end) if end else first
        _emit(
            run(
                _cfg(config_path),
                dataset,
                first,
                last,
                reason=reason,
                symbols=comma_values(symbols, "--symbols"),
                apply=apply,
                withdraw=withdraw,
            )
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc


@repair.command("session-rows")
@config_option
@click.argument("dataset", type=click.Choice(["futures_bars", "option_bars"]))
@click.option("--start", default=None, help=N_("First session to check (YYYY-MM-DD)."))
@click.option("--end", default=None, help=N_("Last session to check (YYYY-MM-DD)."))
@click.option(
    "--apply",
    is_flag=True,
    help=N_("Drop the rows and publish; without it, only report."),
)
def session_rows(config_path, dataset, start, end, apply):
    """Drop published futures or option rows that a session's latest full read no longer lists.

    Publishing replaces rows by key, so a row the source stopped giving stays
    and keeps its session owed. A session is changed only when dropping such
    rows makes it match that read exactly; the dropped rows are archived.
    """
    from datetime import date

    from cnequity.storage.repairs.session_rows import drop_unlisted_session_rows

    try:
        _emit(
            drop_unlisted_session_rows(
                _cfg(config_path),
                dataset,
                date.fromisoformat(start) if start else None,
                date.fromisoformat(end) if end else None,
                apply=apply,
            )
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc


@repair.command("fund-no-print")
@config_option
@click.option(
    "--apply",
    is_flag=True,
    help=N_(
        "Approve fund auction-bar coverage evidence and retire corresponding debts without creating bars or halt rows."
    ),
)
@click.option(
    "--refresh-sources",
    is_flag=True,
    help=N_("Fetch historical SSE/SZSE fund reports; replays retained reports offline by default."),
)
@click.option(
    "--max-sessions",
    type=click.IntRange(min=1),
    default=32,
    show_default=True,
    help=N_("Maximum owed trading sessions to review per batch."),
)
def fund_no_print(config_path: str, apply: bool, refresh_sources: bool, max_sessions: int):
    """Check debts against explicit fund auction daily-bar coverage evidence from the Shanghai and Shenzhen exchanges; being tradable does not mean there was an auction trade that day."""
    from cnequity.storage.repairs.fund_no_print import repair_fund_no_print

    _emit(
        repair_fund_no_print(
            _cfg(config_path),
            apply=apply,
            refresh_sources=refresh_sources,
            max_sessions=max_sessions,
        )
    )


@repair.command("fund-no-trade")
@config_option
@click.option(
    "--apply",
    is_flag=True,
    help=N_("Record the sessions both sources leave out as answered; without it, only report."),
)
@click.option(
    "--max-funds",
    type=click.IntRange(min=1),
    default=500,
    show_default=True,
    help=N_("Maximum funds with owed sessions to check."),
)
def fund_no_trade(config_path: str, apply: bool, max_funds: int):
    """Answer owed fund sessions that neither TDX's daily K-line nor the exchange's day K lists: the fund did not trade. Needs the network."""
    from cnequity.storage.repairs.fund_no_print import repair_fund_no_trade

    _emit(repair_fund_no_trade(_cfg(config_path), apply=apply, max_funds=max_funds))


@repair.command("statement-dates")
@config_option
@apply_option
def statement_dates(config_path: str, apply: bool):
    """Date old financial statements by their own report where EastMoney gives the next year's.

    Offline. A figure moves only when the disclosure schedule or another statement of the same
    report shows the real day; restatements and periods without that evidence stay as they are.
    """
    from cnequity.storage.repairs.statement_dates import repair_statement_dates

    _emit(repair_statement_dates(_cfg(config_path), apply=apply))


@repair.command("adj-factors")
@config_option
@click.option(
    "--apply",
    is_flag=True,
    help=N_(
        "Publish supported factor corrections and retain old revisions; unresolved events remain advisory."
    ),
)
@click.option(
    "--refresh-sources",
    is_flag=True,
    help=N_("Fetch independent factor evidence; uses local caches only by default."),
)
@comma_option(
    "--symbols",
    default=None,
    help=N_("Comma-separated symbols; checks historical issues in bounded batches by default."),
)
@click.option(
    "--start",
    default=None,
    help=N_("Start of the event window (YYYY-MM-DD); cumulative effects continue afterward."),
)
@click.option(
    "--end",
    default=None,
    help=N_("End of the event window (YYYY-MM-DD); cumulative effects continue afterward."),
)
@click.option(
    "--max-symbols",
    default=100,
    type=click.IntRange(min=1),
    show_default=True,
    help=N_("Maximum symbols per batch; saves historical progress after applying."),
)
@click.option(
    "--plan",
    default=None,
    help=N_("Require the specified preview plan ID; changed inputs require a new preview."),
)
def adj_factors(config_path, apply, refresh_sources, symbols, start, end, max_symbols, plan):
    """Repair stock factors and ETF/LOF share conversions together; previews offline and saves a plan by default."""
    from cnequity.cli._shared import comma_values, parse_date_option
    from cnequity.storage.repairs.adj_factors import repair_adj_factors

    try:
        _emit(
            repair_adj_factors(
                _cfg(config_path),
                apply=apply,
                refresh_sources=refresh_sources,
                symbols=comma_values(symbols, "--symbols"),
                start=parse_date_option(start, "--start"),
                end=parse_date_option(end, "--end"),
                max_symbols=max_symbols,
                plan_id=plan,
            )
        )
    except (ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc


@repair.command("index-snapshots")
@config_option
@comma_option(
    "--indices",
    default=None,
    help=N_(
        "Comma-separated indices; defaults to every tracked index (SSE Composite, SSE 50, "
        "CSI 100/300/500/800/1000, STAR 50, Shenzhen Component, ChiNext)."
    ),
)
@click.option(
    "--apply",
    is_flag=True,
    help=N_(
        "Replace complete index snapshots using their actual file dates; retain old revisions."
    ),
)
@click.option(
    "--refresh-sources",
    is_flag=True,
    help=N_("Fetch official constituent and weight files; replay offline by default."),
)
def index_snapshots(config_path: str, indices: str | None, apply: bool, refresh_sources: bool):
    """Recover the official dated constituents and real weights that are obtainable; does not project backwards or fill weights across dates."""
    from cnequity.cli._shared import comma_values
    from cnequity.storage.repairs.index_snapshots import repair_index_snapshots

    try:
        _emit(
            repair_index_snapshots(
                _cfg(config_path),
                indices=comma_values(indices, "--indices"),
                apply=apply,
                refresh_sources=refresh_sources,
            )
        )
    except (ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc


@repair.command("index-history")
@config_option
@click.option(
    "--index-symbol",
    type=click.Choice(["399001.SZ", "000688.SH"]),
    default="399001.SZ",
    show_default=True,
    help=N_("Select a reviewed historical membership catalog."),
)
@click.option(
    "--apply",
    is_flag=True,
    help=N_(
        "Replace whole membership history within the reviewed range; retain official dated weights and old revisions."
    ),
)
@click.option(
    "--refresh-sources",
    is_flag=True,
    help=N_(
        "Archive missing official historical attachments from the catalog; replay offline by default."
    ),
)
def index_history(config_path: str, index_symbol: str, apply: bool, refresh_sources: bool):
    """Replay the verified historical announcements of the SZSE Component Index or STAR 50; each effective date stores the full list, with unknown historical weights left empty."""
    from cnequity.storage.repairs.index_history import repair_index_history

    try:
        _emit(
            repair_index_history(
                _cfg(config_path),
                index_symbol=index_symbol,
                apply=apply,
                refresh_sources=refresh_sources,
            )
        )
    except (ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc


# Each of these used to be a mode flag on `cne backfill`, valid for one dataset,
# which made its help a list of exceptions. Each builds a `BackfillRequest` with
# its `REPAIRS` mode and runs it through `run_backfill`, so it keeps the same
# machinery — the window, scope, lineage follow-up and `--plan` output — while
# following the repair convention: a preview by default, `--apply` to run.


def _run_repair(
    mode: str,
    config_path: str,
    apply: bool,
    *,
    start_str: str | None = None,
    end_str: str | None = None,
    symbols_str: str | None = None,
    **fields,
) -> None:
    """Run a ``REPAIRS`` mode on the backfill machinery; a preview unless *apply*."""
    request = BackfillRequest(
        dataset=REPAIRS[mode].dataset,
        start=parse_date_option(start_str, "--start"),
        end=parse_date_option(end_str, "--end"),
        symbols=backfill_cmds._symbol_tuple(symbols_str),
        plan=not apply,
        repair=mode,
        **fields,
    )
    backfill_cmds.run_backfill(config_path, request)
    if not apply:
        click.echo(_("Preview only; add --apply to run it."), err=True)


_window_options = (
    click.option("--start", "start_str", required=True, help=N_("Window start (YYYY-MM-DD).")),
    click.option("--end", "end_str", required=True, help=N_("Window end (YYYY-MM-DD).")),
)


def _with(*decorators):
    def wrap(func):
        for decorator in reversed(decorators):
            func = decorator(func)
        return func

    return wrap


@repair.command("payment-dates")
@config_option
@comma_option("--symbols", "symbols_str", required=True, help=N_("Comma-separated symbols."))
@_with(*_window_options)
@click.option(
    "--issuer-notices-only",
    is_flag=True,
    help=N_(
        "Use issuer implementation announcements only (reviewed list, CNINFO, BSE); unmatched "
        "events stay gaps and Baostock is not queried."
    ),
)
@apply_option
def repair_payment_dates(config_path, symbols_str, start_str, end_str, issuer_notices_only, apply):
    """Repair corporate_actions payment dates: reviewed issuer announcements first, then Baostock.

    A payment date earlier than the ex-date is treated as unknown. With --issuer-notices-only,
    reviewed bonus/transfer share terms are repaired too and Baostock is not queried.
    """
    _run_repair(
        "issuer-notices" if issuer_notices_only else "payment-dates",
        config_path,
        apply,
        symbols_str=symbols_str,
        start_str=start_str,
        end_str=end_str,
    )


@repair.command("delisted-actions")
@config_option
@click.option(
    "--source",
    type=click.Choice(["baostock", "ths"]),
    required=True,
    help=N_("baostock for delisted Shanghai/Shenzhen symbols; ths for delisted Beijing symbols."),
)
@comma_option("--symbols", "symbols_str", help=N_("Comma-separated symbols."))
@click.option("--start", "start_str", default=None, help=N_("Window start (YYYY-MM-DD)."))
@click.option("--end", "end_str", default=None, help=N_("Window end (YYYY-MM-DD)."))
@apply_option
def repair_delisted_actions(config_path, source, symbols_str, start_str, end_str, apply):
    """Fill historical dividends and ex-rights of delisted symbols from Baostock or THS."""
    _run_repair(
        f"{source}-actions",
        config_path,
        apply,
        symbols_str=symbols_str,
        start_str=start_str,
        end_str=end_str,
    )


@repair.command("ex-dates")
@config_option
@click.option(
    "--ex-dates", "ex_dates_str", required=True, help=N_("Comma-separated ex-dates, YYYY-MM-DD.")
)
@comma_option("--symbols", "symbols_str", help=N_("Comma-separated symbols."))
@apply_option
def repair_ex_dates(config_path, ex_dates_str, symbols_str, apply):
    """Request historical ex-rights rows from EastMoney for the given ex-dates, day by day.

    The backfill path's primary source is TDX; only EastMoney's per-day filter reaches rows
    before 2015-09-29. The request window is the named dates, so a 1990s ex-date is not
    refused by the default 2001 backfill floor.
    """
    raw_dates = [d.strip() for d in ex_dates_str.split(",") if d.strip()]
    dates = tuple(parse_date_option(value, "--ex-dates") for value in raw_dates)
    _run_repair(
        "ex-dates",
        config_path,
        apply,
        start_str=min(dates).isoformat(),
        end_str=max(dates).isoformat(),
        symbols_str=symbols_str,
        ex_dates=dates,
    )


@repair.command("bar-amounts")
@config_option
@_with(*_window_options)
@comma_option("--symbols", "symbols_str", help=N_("Comma-separated symbols."))
@apply_option
def repair_bar_amounts(config_path, start_str, end_str, symbols_str, apply):
    """Fill daily_bars turnover of Sina-filled rows from TDX, after checking OHLC and volume.

    Turnover is filled only when open/high/low/close match and volume differs by under one lot;
    codes TDX lacks keep their Sina rows. Stored prices and volumes are never touched.
    """
    _run_repair(
        "bar-amounts",
        config_path,
        apply,
        start_str=start_str,
        end_str=end_str,
        symbols_str=symbols_str,
    )


@repair.command("bar-turnover")
@config_option
@_with(*_window_options)
@comma_option("--symbols", "symbols_str", help=N_("Comma-separated symbols."))
@click.option(
    "--peer-review",
    is_flag=True,
    help=N_(
        "Review price conflicts against historical exchange prices, TDX and EastMoney; replace "
        "whole bars only with agreeing evidence."
    ),
)
@apply_option
def repair_bar_turnover(config_path, start_str, end_str, symbols_str, peer_review, apply):
    """Replace Shanghai/Shenzhen daily_bars rows whose turnover is missing, zero or misaligned.

    The whole same-day Baostock row replaces it when OHLC agree within half a cent; otherwise,
    or when Baostock has no row, the original values stay.
    """
    _run_repair(
        "bar-turnover",
        config_path,
        apply,
        start_str=start_str,
        end_str=end_str,
        symbols_str=symbols_str,
        peer_review=peer_review,
    )


@repair.command("ths-bars")
@config_option
@_with(*_window_options)
@comma_option("--symbols", "symbols_str", help=N_("Comma-separated symbols."))
@apply_option
def repair_ths_bars(config_path, start_str, end_str, symbols_str, apply):
    """Replace stored THS daily_bars rows that the session's saved Sina quotes contradict.

    THS can serve a bar that stops mid-session hours after the close. Each contradicted bar is
    fetched again and replaced only when it now matches Sina's close and volume.
    """
    _run_repair(
        "ths-bars",
        config_path,
        apply,
        start_str=start_str,
        end_str=end_str,
        symbols_str=symbols_str,
    )


@repair.command("bse-tip-turnover")
@config_option
@comma_option("--symbols", "symbols_str", required=True, help=N_("Comma-separated symbols."))
@click.option("--date", "day", required=True, help=N_("The session (YYYY-MM-DD)."))
@apply_option
def repair_bse_tip_turnover(config_path, symbols_str, day, apply):
    """Fill Beijing daily_bars turnover for the latest session from the BSE quote board.

    For when the board was unavailable during the daily update. The board is a current
    snapshot, so only the latest session qualifies; Sina is not refetched.
    """
    _run_repair(
        "bse-tip",
        config_path,
        apply,
        symbols_str=symbols_str,
        start_str=day,
        end_str=day,
    )


@repair.command("valuation-outage")
@config_option
@_with(*_window_options)
@apply_option
def repair_valuation_outage(config_path, start_str, end_str, apply):
    """Fill valuation_metrics for an EastMoney snapshot outage from the datacenter report.

    Covers the window after EastMoney's last complete day and before today; writes only when the
    whole market is retrieved.
    """
    _run_repair(
        "valuation-outage",
        config_path,
        apply,
        start_str=start_str,
        end_str=end_str,
    )


@repair.command("minute-bars")
@config_option
@click.option("--start", help=N_("First session (YYYY-MM-DD)."))
@click.option("--end", help=N_("Last session (YYYY-MM-DD)."))
@comma_option("--symbols", help=N_("Comma-separated symbols."))
@click.option(
    "--fetch-ticks",
    is_flag=True,
    help=N_("Verify only conflicting Beijing sessions on two TDX servers."),
)
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=200,
    show_default=True,
    help=N_("Maximum symbol-days to verify online."),
)
@click.option(
    "--undo", metavar="BATCH", help=N_("Reverse all unchanged rows in a published batch.")
)
@click.option("--history", is_flag=True, help=N_("List minute decision batches."))
@click.option("--show", metavar="BATCH", help=N_("Read interval values and evidence for a batch."))
@apply_option
def repair_minute_bars(
    config_path, start, end, symbols, fetch_ticks, limit, undo, history, show, apply
):
    """Review minute history, previewing offline unless explicitly asked to fetch or apply."""
    from cnequity.storage.minute_decisions import decode, events
    from cnequity.storage.repairs.minutes import review_minutes

    cfg = _cfg(config_path)
    lo, hi = parse_date_option(start, "--start"), parse_date_option(end, "--end")
    names = comma_values(symbols, "--symbols")
    if history or show:
        if apply or undo or fetch_ticks or (history and show) or (history and names):
            raise click.UsageError(_("Use --history or --show alone, without changing data."))
        rows = events(cfg, start=lo, end=hi, batch=show, summary=history)
        result = []
        for row in rows.iter_rows(named=True):
            if show:
                if row["batch"] != show:
                    continue
                changes = decode(row.pop("payload"))
                row["intervals"] = [
                    {**r, "evidence": json.loads(r["evidence"])}
                    for r in changes.to_dicts()
                    if not names or r["symbol"] in names
                ]
            result.append(row)
        _emit({"batches": result})
        return
    try:
        result = review_minutes(
            cfg,
            start=lo,
            end=hi,
            symbols=names,
            apply=apply,
            fetch_ticks=fetch_ticks,
            limit=limit,
            undo=undo,
        )
    except (ValueError, RuntimeError) as exc:
        raise click.ClickException(str(exc)) from exc
    if result["revisions"]:
        from cnequity.orchestrator.engine import JobEngine
        from cnequity.steps.minute_resamples import MINUTE_RESAMPLE_STEPS

        configured = {step for group in cfg.schedule_groups.values() for step in group.steps}
        steps = [step for step in MINUTE_RESAMPLE_STEPS if step in configured]
        if steps:
            result["followup"] = JobEngine(cfg).run_job(
                "derive:minute_bars", steps=steps, backfill=True
            )
    _emit(result)
