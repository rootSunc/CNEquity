"""`cne sync`: bring the lake up to date, or fill a window, from one command.

It does not fetch anything itself. Without a window it is the routine update
(`run daily`, after resuming an init whose process is gone); with
`--datasets` alone it catches those datasets up to the last trading day; with
a window or `--outstanding` it fills that window for each dataset, as
`cne backfill` does. Every path runs the same engine as the command it names,
so a dataset that moves to the coverage planner changes here without changing
the command anyone types.
"""

from __future__ import annotations

import click

from cnequity.cli._root import cli
from cnequity.cli._shared import comma_option, comma_values, config_option, parse_date_option
from cnequity.i18n import N_, _

#: Options that make a window: `sync` then fills it dataset by dataset.
#: `--plan` is a mode, not a window: it prints what would run and writes nothing.
_WINDOW = ("start_str", "end_str", "symbols_str", "refetch", "outstanding", "source")
#: Options of the routine update; none of them means anything for a window.
_ROUTINE = ("group_name", "pack_names", "no_events", "core_only", "stale_only", "stale_groups")


def _defaults(command: click.Command, config_path: str) -> dict:
    """*command*'s parameters as click would pass them with only ``--config``.

    Parsed by click itself, so every default goes through the same callbacks
    (comma lists, config resolution) a typed command's would.
    """
    ctx = command.make_context(command.name, ["--config", config_path])
    return dict(ctx.params)


def is_direct(name: str) -> bool:
    """Whether the running command is *name* itself, not ``sync`` acting through it."""
    ctx = click.get_current_context(silent=True)
    return ctx is not None and ctx.command.name == name


def suggest_sync(name: str, typed: str, replacement: str) -> None:
    """Tell someone who typed *typed* (command *name*) that ``sync`` does the same."""
    if is_direct(name):
        click.echo(
            _("Tip: `{replacement}` does the same; `{typed}` stays for now.").format(
                replacement=replacement, typed=typed
            ),
            err=True,
        )


@cli.command("sync", short_help=N_("Bring the lake up to date, or fill a date window."))
@config_option
@comma_option(
    "--datasets",
    "datasets_str",
    default=None,
    help=N_(
        "Datasets to sync (comma-separated). Without a window they are caught up to the last "
        "trading day; with --start/--end, --refetch or --outstanding that window is filled for each."
    ),
)
@click.option(
    "--start",
    "start_str",
    default=None,
    help=N_(
        "Backfill start date (YYYY-MM-DD), covering daily_bars, minute_bars, derivatives daily bars, date/report-period advancement and sector_bars. sector_bars defaults to 400 days back; ranges beyond the source's history depth are kept as gaps, while the available range is delivered as usual with guidance for filling the rest."
    ),
)
@click.option(
    "--end",
    "end_str",
    default=None,
    help=N_(
        "Backfill end date (YYYY-MM-DD, default today); with --start, bounds the historical window."
    ),
)
@comma_option(
    "--symbols",
    "symbols_str",
    default=None,
    help=N_(
        "Comma-separated symbols to restrict the scope: for scoped backfills of intraday, trading_status and corporate_actions, and scoped repairs of financial_statement_items, daily_bars and share_structure. trading_status records the exact scope in its checkpoint and coverage evidence; daily_bars writes this explicit scope into the backfill metadata."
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
    "--outstanding",
    is_flag=True,
    help=N_(
        "Repair only outstanding keys. For daily_bars, give both --start and --end to limit the repair to that window. Add --plan to preview those gaps."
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
    "--plan",
    is_flag=True,
    help=N_(
        "Print what would run: the day's update, a catch-up, or a window. Fetches no data and does not write the lake."
    ),
)
@click.option(
    "--trade-date",
    "trade_date_str",
    default=None,
    help=N_(
        "As-of trading day YYYY-MM-DD (default today). Use for catch-up runs on weekends / holidays."
    ),
)
@click.option(
    "--group",
    "group_name",
    default=None,
    help=N_(
        "Schedule groups: core, capital, signals, fundamentals, macro_risk, research, intraday, ticks"
    ),
)
@click.option(
    "--pack",
    "pack_names",
    multiple=True,
    type=click.Choice(["market", "fundamentals", "universe"]),
    help=N_(
        "Run only the daily schedule groups for these research packs, without the event streams. If omitted, all schedule groups and event streams still run. Repeatable."
    ),
)
@click.option(
    "--no-events",
    is_flag=True,
    help=N_(
        "When run without arguments, skip the event streams (announcements, regulatory events, news)."
    ),
)
@click.option(
    "--core-only",
    is_flag=True,
    help=N_("Run only the [[job.daily.waves]] core skeleton (the old no-argument behavior)."),
)
@click.option(
    "--stale-only",
    is_flag=True,
    help=N_(
        "Refetch only datasets still behind the last trading day. Run it a few hours after the main pipeline: once a snapshot dataset loses the day's window to a source outage, it cannot be recovered the next day."
    ),
)
@click.option(
    "--groups",
    "stale_groups",
    default=None,
    help=N_(
        "Restrict --stale-only to these daily or event schedule groups (comma- or space-separated)."
    ),
)
@click.option(
    "--snapshots-only",
    is_flag=True,
    help=N_(
        "With --stale-only: refetch only snapshot datasets, plus historical datasets of weekly groups that missed their due run; other historical datasets are filled by date in the next daily update."
    ),
)
@click.option(
    "--backfill",
    is_flag=True,
    help=N_(
        "Run with backfill semantics: skip the trading-day gate and each step's own incremental window, and fetch the window given by the backfill scope in the config instead. Used to rerun a day the schedule missed; scheduled runs never pass it."
    ),
)
@click.option(
    "--repair-gaps",
    is_flag=True,
    help=N_(
        "Before the daily / stale run, repair verified historical gaps that have an honest source."
    ),
)
@click.option(
    "--quiet", is_flag=True, help=N_("Show only warnings and above; no per-step progress.")
)
def sync(config_path: str, datasets_str: str | None, **options) -> None:
    """Bring the lake up to date, or fill a window: one command for daily, catch-up and backfill.

    \b
    cne sync                                   the day's update; resumes an unfinished init first
    cne sync --plan                            print the day's update; fetch nothing
    cne sync --datasets a,b                    catch these datasets up to the last trading day
    cne sync --datasets a,b --plan             print that catch-up
    cne sync --datasets a --start D [--end D]  fill a window (as `cne backfill`)
    cne sync --datasets a --outstanding        fill the keys tolerated gaps still owe
    cne sync --datasets a --refetch ...        ask again even what was answered

    """
    datasets = comma_values(datasets_str, "--datasets")
    window = [name for name in _WINDOW if options.get(name)] + (
        ["redo"] if options["redo"] != "gaps" else []
    )
    if options.get("plan"):
        _print_sync_plan(config_path, datasets, options, window)
        return
    if window:
        if not datasets:
            raise click.UsageError(
                _("A window (--start/--end, --refetch, --outstanding, ...) needs --datasets.")
            )
        if clash := [name for name in (*_ROUTINE, "backfill", "repair_gaps") if options.get(name)]:
            raise click.UsageError(
                _("{options} apply to the routine update, not to filling a window.").format(
                    options=", ".join(f"--{name.replace('_', '-')}" for name in clash)
                )
            )
        _fill(config_path, datasets, options)
        return
    from cnequity.cli.run_cmds import run_daily

    daily = _defaults(run_daily, config_path) | {
        "trade_date_str": options["trade_date_str"],
        "group_name": options["group_name"],
        "pack_names": options["pack_names"],
        "no_events": options["no_events"],
        "core_only": options["core_only"],
        "stale_only": options["stale_only"],
        "stale_groups": options["stale_groups"],
        "snapshots_only": options["snapshots_only"],
        "backfill": options["backfill"],
        "repair_gaps": options["repair_gaps"],
        "quiet": options["quiet"],
    }
    if datasets:
        # Catch these up: the stale catch-up, scoped to them.
        daily |= {"stale_only": True, "stale_datasets": ",".join(datasets)}
    else:
        _resume_init(config_path, quiet=options["quiet"], trade_date=options["trade_date_str"])
    run_daily.callback(**daily)


#: Window options a scope cannot express; with any of them each dataset is filled as asked.
_NOT_A_SCOPE = ("outstanding", "plan", "source", "refetch")


def _fill(config_path: str, datasets: list[str], options: dict) -> None:
    """Fill the window: as a scope when it is one, else each dataset in turn."""
    if options["start_str"] and not any(options.get(name) for name in _NOT_A_SCOPE):
        _fill_scope(config_path, datasets, options)
        return
    _fill_each(config_path, datasets, options)


def _fill_scope(config_path: str, datasets: list[str], options: dict) -> None:
    """Fill what the planner says the window owes, inputs first.

    One item per dataset that owes something, narrowed to the span it owes.
    A dataset that fails skips only the datasets built from it; the command
    fails at the end if any did.
    """
    from cnequity.cli._shared import _cfg
    from cnequity.cli.backfill_cmds import (
        BackfillRequest,
        _require_known_dataset,
        _symbol_tuple,
        run_backfill,
    )
    from cnequity.domain.market_time import shanghai_today
    from cnequity.orchestrator.deps import declared_reads
    from cnequity.orchestrator.scope import ScopeRequest, dependency_order, next_item, producer

    names = tuple(_require_known_dataset(name) for name in datasets)
    symbols = _symbol_tuple(options["symbols_str"])
    start = parse_date_option(options["start_str"], "--start")
    end = parse_date_option(options["end_str"], "--end") or shanghai_today()
    if start > end:
        raise click.ClickException(_("--start must be on or before --end"))
    request = ScopeRequest(
        names,
        start,
        end,
        options["redo"],
        symbols,
    )
    config = _cfg(config_path)
    failed: list[str] = []
    for name in dependency_order(names):
        step = producer(name)
        upstream = [other for other in failed if step and other in declared_reads(step)]
        if upstream:
            click.echo(
                _("--- {dataset}: skipped, built from {upstream}, which failed ---").format(
                    dataset=name, upstream=", ".join(upstream)
                ),
                err=True,
            )
            failed.append(name)
            continue
        item = next_item(config, request, name)
        if item is None:
            click.echo(
                _("--- {dataset}: nothing owed in {start}..{end} ---").format(
                    dataset=name, start=request.start, end=request.end
                ),
                err=True,
            )
            continue
        click.echo(
            _("--- {dataset}: {start}..{end} ---").format(
                dataset=item.dataset, start=item.start, end=item.end
            ),
            err=True,
        )
        try:
            run_backfill(
                config_path,
                BackfillRequest(
                    dataset=item.dataset,
                    start=item.start,
                    end=item.end,
                    symbols=symbols,
                    outstanding=False,
                    workers=1,
                    source=None,
                    refetch=False,
                    exchanges=(),
                    profile="default",
                    plan=False,
                    redo=request.redo,
                ),
            )
        except SystemExit as exc:
            if exc.code in (0, None):
                continue
            failed.append(item.dataset)
        except click.ClickException as exc:
            exc.show()
            failed.append(item.dataset)
    if failed:
        raise click.ClickException(_("Not filled: {datasets}.").format(datasets=", ".join(failed)))


def _fill_each(config_path: str, datasets: list[str], options: dict) -> None:
    """Fill the window for each dataset in turn; the first failure stops the rest."""
    from cnequity.cli.backfill_cmds import (
        BackfillRequest,
        _require_known_dataset,
        _symbol_tuple,
        run_backfill,
    )

    for dataset in datasets:
        if len(datasets) > 1:
            click.echo(f"--- {dataset} ---", err=True)
        run_backfill(
            config_path,
            BackfillRequest(
                dataset=_require_known_dataset(dataset),
                start=parse_date_option(options["start_str"], "--start"),
                end=parse_date_option(options["end_str"], "--end"),
                symbols=_symbol_tuple(options["symbols_str"]),
                outstanding=options["outstanding"],
                workers=1,
                source=options["source"],
                refetch=options["refetch"],
                exchanges=(),
                profile="default",
                plan=options["plan"],
                redo=options["redo"],
            ),
        )


def _print_sync_plan(
    config_path: str, datasets: list[str] | None, options: dict, window: list[str]
) -> None:
    """Print the plan for the request `--plan` names; fetch nothing."""
    if window:
        if not datasets:
            raise click.UsageError(
                _("A window (--start/--end, --refetch, --outstanding, ...) needs --datasets.")
            )
        if clash := [name for name in (*_ROUTINE, "backfill", "repair_gaps") if options.get(name)]:
            raise click.UsageError(
                _("{options} apply to the routine update, not to filling a window.").format(
                    options=", ".join(f"--{name.replace('_', '-')}" for name in clash)
                )
            )
        click.echo(_("Plan only: nothing is fetched and the lake is not written."))
        _fill(config_path, datasets, options)
        return
    from cnequity.cli._shared import _cfg

    cfg = _cfg(config_path)
    click.echo(_("Plan only: nothing is fetched and the lake is not written."))
    if datasets:
        _print_catchup_plan(cfg, datasets)
        return
    _print_daily_plan(cfg, options)


def _print_daily_plan(cfg, options: dict) -> None:
    """The groups and steps a bare `cne sync` would run."""
    from cnequity.domain.market_time import shanghai_today
    from cnequity.query.calendar import last_trading_day

    as_of = parse_date_option(options.get("trade_date_str"), "--trade-date") or last_trading_day(
        cfg, shanghai_today(), include_staging=True
    )
    click.echo(_("Daily update as of {day}").format(day=as_of.isoformat()))
    groups = dict(cfg.schedule_groups or {})
    if options.get("group_name"):
        name = options["group_name"]
        if name not in groups:
            known = ", ".join(sorted(groups)) or _("none")
            raise click.ClickException(
                _("Unknown schedule group: {group_name} (the config has: {known})").format(
                    group_name=name, known=known
                )
            )
        groups = {name: groups[name]}
    elif options.get("core_only"):
        click.echo(_("Core backbone only ([[job.daily.waves]])."))
        for wave in getattr(cfg, "daily_waves", None) or []:
            click.echo(f"  {wave.name}: {', '.join(wave.steps)}")
        return
    elif options.get("pack_names"):
        from cnequity.research.packs import groups_for

        selected = set(groups_for(options["pack_names"]))
        groups = {name: group for name, group in groups.items() if name in selected}
    if options.get("stale_only"):
        click.echo(_("Catch-up of datasets still behind the last trading day."))
    if not groups:
        click.echo(_("This config has no daily schedule groups."))
    for name, group in groups.items():
        click.echo(f"  {name}: {', '.join(group.steps)}")
    events = not (
        options.get("no_events")
        or options.get("group_name")
        or options.get("core_only")
        or options.get("stale_only")
        or options.get("pack_names")
    )
    if events:
        for name, group in (cfg.events_groups or {}).items():
            click.echo(
                _("  events {name}: {steps}").format(name=name, steps=", ".join(group.steps))
            )


def _print_catchup_plan(cfg, datasets: list[str]) -> None:
    """What catching *datasets* up would ask, from the lake as it stands."""
    from cnequity.cli.backfill_cmds import _require_known_dataset
    from cnequity.domain.market_time import shanghai_today
    from cnequity.quality.freshness import dataset_freshness
    from cnequity.query.calendar import last_trading_day
    from cnequity.query.reader import list_datasets

    names = [_require_known_dataset(name) for name in datasets]
    rows = {row["dataset"]: row for row in list_datasets(config=cfg).iter_rows(named=True)}
    anchor = last_trading_day(cfg, shanghai_today(), include_staging=True)
    click.echo(_("Catch-up as of {day}").format(day=anchor.isoformat()))
    for name in names:
        row = rows.get(name) or {"dataset": name, "has_data": False, "watermark": None}
        freshness = dataset_freshness(cfg, row, anchor)
        mark = row.get("watermark") or row.get("coverage_end") or "-"
        held = _("published") if row.get("has_data") else _("not published")
        click.echo(f"  {name}: {held}, {freshness}, watermark {mark}")


def _resume_init(config_path: str, *, quiet: bool, trade_date: str | None) -> None:
    """Finish an init whose process is gone before the day's update.

    A running init is left alone: the daily run waits on, or refuses, its lock
    as it always has. A lake no init ever started is `cne init`'s to build.
    """
    from cnequity.cli._shared import _cfg
    from cnequity.ops.preflight import incomplete_init

    pending = incomplete_init(_cfg(config_path))
    if pending is None or pending["running"]:
        return
    click.echo(
        _("Init run {run_id} did not finish; resuming it before the day's update.").format(
            run_id=pending["run_id"]
        ),
        err=True,
    )
    from cnequity.cli.setup_cmds import init

    init.callback(
        **(
            _defaults(init, config_path)
            | {
                "resume": True,
                "resume_run_id": str(pending["run_id"]),
                "quiet": quiet,
                "trade_date": trade_date,
            }
        )
    )
