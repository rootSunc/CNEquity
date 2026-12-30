"""Scheduled operation: `run maintain` and `schedule install|status|remove`.

One implementation of "keep this lake current" for every install. The timer is
the packaged one the dashboard already used (`cnequity.ops.scheduled`:
launchd, cron or Task Scheduler for the current user, checked once a minute),
and the work after the day's update — checking it, backing up the metadata,
previewing expiry — is `cne run maintain` rather than a shell script only a
repository checkout had.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import click

from cnequity.cli._root import cli, run
from cnequity.cli._shared import _cfg, attach_log_file, config_option, resolve_config_path
from cnequity.domain.market_time import shanghai_today
from cnequity.i18n import N_, Message, _
from cnequity.orchestrator.run_table import RUNS
from cnequity.progress import step_scope
from cnequity.sqlite_readonly import connect_readonly

logger = logging.getLogger(__name__)

#: (label, `cne` arguments, whether a failure makes the day unhealthy).
#: Probes, SLO and run evidence are observations about sources and history,
#: not about today's data, so they report without failing the run.
_CHECKS: tuple[tuple[str, tuple[str, ...], bool], ...] = (
    (N_("Freshness gate"), ("status", "--datasets", "--gate"), True),
    (N_("Source probes"), ("sources", "probe", "--stale-only"), False),
    (N_("Source SLO"), ("sources", "slo"), False),
    (N_("Run evidence, last 20 sessions"), ("verify", "--runs", "--days", "20"), False),
)

# launchd jobs of the removed scripts/scheduler; running both doubles every fetch.
_LEGACY_LAUNCHD = (
    "com.cnequity.daily",
    "com.cnequity.stale",
    "com.cnequity.events",
    "com.cnequity.events-news",
)


def _cne(*args: str) -> list[str]:
    return [sys.executable, "-u", "-X", "utf8", "-m", "cnequity", *args]


def _maintenance_check(label: str, argv: list[str]) -> int:
    started = time.monotonic()
    click.echo(f"--- {_(label)} ---", err=True)
    logger.info("starting maintenance phase %s", label, extra={"file_only": True})
    with step_scope(Message(label)):
        code = subprocess.run(argv, check=False).returncode
    logger.log(
        logging.WARNING if code else logging.INFO,
        "maintenance phase %s (exit=%d, elapsed=%.1fs)",
        label,
        code,
        time.monotonic() - started,
        extra={"file_only": True},
    )
    return code


def _scheduled_groups(cfg) -> list[str]:
    """The groups the scheduled update runs: its research packs', else all of them."""
    try:
        from cnequity.ops.scheduler import settings
        from cnequity.research.packs import groups_for

        packs = settings(cfg).get("daily_packs") or []
    except Exception:  # noqa: BLE001 — no timer settings means the plain daily update
        packs = []
    if packs:
        return [group for group in groups_for(packs) if group in cfg.schedule_groups]
    return list(cfg.schedule_groups)


def _group_failures(cfg, session) -> tuple[dict[str, str], set[str]]:
    """Failed groups (``group -> status``) and every group that ran for *session*.

    "Failed" is what fails the command (``orchestrator.verdict``): a group that
    did not get what was due. Older gaps are not counted.
    """
    from contextlib import closing

    from cnequity.orchestrator.outcomes import execution_exit_code
    from cnequity.orchestrator.verdict import stored_verdict

    path = Path(cfg.manifest_path)
    if not path.exists():
        return {}, set()
    latest: dict[str, str | None] = {}
    with closing(connect_readonly(path)) as conn:
        query = (
            f"SELECT run_id, job_name, status, reason_code, error_message FROM {RUNS} "
            "WHERE job_name LIKE 'daily:%' AND json_extract(metadata_json, '$.trade_date') = ? "
            "ORDER BY started_at"
        )
        names = ("run_id", "job_name", "status", "reason_code", "error_message")
        for values in conn.execute(query, (session.isoformat(),)).fetchall():
            row: dict[str, Any] = dict(zip(names, values, strict=True))
            group = row["job_name"].removeprefix("daily:")
            if group not in cfg.schedule_groups:
                continue
            if row["status"] in {"success", "degraded", "failed", "interrupted"}:
                verdict = stored_verdict(conn, row)
                latest[group] = None if verdict.ok else verdict.state.value
            else:
                failed = execution_exit_code(row["status"], row["reason_code"])
                latest[group] = row["status"] if failed else None
    return {g: state for g, state in latest.items() if state}, set(latest)


def _streak_path(cfg, group: str) -> Path:
    from cnequity.meta_layout import SOFT_STREAK

    return Path(cfg.meta_root) / SOFT_STREAK / group


def _bump_streak(cfg, group: str, session) -> int:
    """Consecutive failed sessions of *group*, counting *session* once.

    Same ``<date> <count>`` file the shell pipeline kept under
    ``<data root>/state/soft_streak``, which is read once when the new one is absent.
    """
    path = _streak_path(cfg, group)
    legacy = Path(cfg.data_root) / "state" / "soft_streak" / group
    source = path if path.exists() else legacy
    last_day, count = "", 0
    try:
        parts = source.read_text(encoding="utf-8").split()
        last_day, count = parts[0], int(parts[1])
    except (OSError, IndexError, ValueError):
        pass
    if last_day != session.isoformat():
        count += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{session.isoformat()} {count}\n", encoding="utf-8")
    return count


def _check_daily_groups(cfg) -> tuple[list[str], list[str]]:
    """(problems, notes) from the last closed session's daily group runs."""
    from cnequity.config.failure_policy import daily_group_streak
    from cnequity.domain.market_time import last_closed_session

    session = last_closed_session()
    if session is None:
        return [], []
    failed, seen = _group_failures(cfg, session)
    problems: list[str] = []
    notes: list[str] = []
    policy = daily_group_streak(cfg)
    for group in sorted(seen - set(failed)):
        _streak_path(cfg, group).unlink(missing_ok=True)
        (Path(cfg.data_root) / "state" / "soft_streak" / group).unlink(missing_ok=True)
    for group, status in sorted(failed.items()):
        if group in cfg.maintenance_gate_groups:
            problems.append(_("daily group {group} {status}").format(group=group, status=status))
            continue
        days = _bump_streak(cfg, group, session)
        label = _("daily group {group} failed {days} session(s) in a row").format(
            group=group, days=days
        )
        (problems if policy.reached(days) else notes).append(label)
    return problems, notes


def _owed_datasets(cfg) -> list[str]:
    """Datasets this lake keeps current, owed per key, that the planner says still owe some."""
    if getattr(cfg, "lake_profile", None) == "sample":
        return []
    from cnequity.domain.datasets import DATASETS
    from cnequity.domain.market_time import shanghai_today
    from cnequity.orchestrator import upkeep
    from cnequity.quality.planned_coverage import coverage_of, owed_cells

    today = shanghai_today()
    scheduled = upkeep.scheduled_outputs(cfg)
    return sorted(
        name
        for name, spec in DATASETS.items()
        if coverage_of(spec, today, cfg).entity is not None
        and upkeep.kept_current(cfg, name, scheduled=scheduled)
        and owed_cells(cfg, name, None, today)
    )


def _notify(title: str, message: str) -> None:
    """A desktop notification where the machine can show one; nothing elsewhere."""
    from cnequity.notify import desktop_notify

    desktop_notify(title, message)


def _run_due_full_audit(cfg, config_path: str, today) -> int | None:
    """Record a completed audit, including one that returned quality findings."""
    from cnequity.cli.quality_cmds import full_audit
    from cnequity.meta_layout import SCHEDULER
    from cnequity.ops.records import atomic_write
    from cnequity.orchestrator.run_window import FULL_AUDIT_JOB, marker_path, pending_full_audit
    from equitylake_core.lock import LockLevel, exclusive_lock

    if pending_full_audit(cfg, today) is None:
        return None
    with exclusive_lock(
        cfg.meta_root / SCHEDULER / "full-audit.lock", blocking=True, level=LockLevel.JOB
    ):
        due = pending_full_audit(cfg, today)
        if due is None:
            return None
        click.echo(f"--- {_('Whole-lake audit')} ---", err=True)
        result = full_audit(cfg, quality_only=True)
        atomic_write(
            marker_path(cfg.meta_root, FULL_AUDIT_JOB, due),
            {"date": today.isoformat(), "exit_code": result},
        )
        return result


@run.command("maintain")
@config_option
@click.option(
    "--groups",
    default=None,
    help=N_(
        "Schedule groups the freshness gate fails on (space- or comma-separated). Default: the "
        "groups the scheduled update runs."
    ),
)
@click.option(
    "--notify",
    is_flag=True,
    help=N_("On problems, also show a desktop notification (macOS, Linux desktops, Windows)."),
)
@click.option("--full-audit-only", is_flag=True, help=N_("Run only the due weekly full audit."))
def maintain(config_path: str, groups: str | None, notify: bool, full_audit_only: bool):
    """Check the daily update, apply catalog retention, and back up metadata.

    \b
    Checks daily group results, retries outstanding keys, applies the repairs the lake
    itself proves are needed (listing dates, traded status keys, fund volumes,
    misattributed and missing corporate actions), runs the audit and freshness
    gate, probes sources, and checks run evidence. If a catalog exists, maintenance
    merges small files of settled partitions, then applies retention and can delete
    expired snapshots and files. It also writes
    and rotates metadata backups, backs up each finished raw capture day once,
    packs raw-archive days older than
    [raw_archive].pack_after_days, deletes week-old lock files nobody holds,
    previews routine cleanup, and fails when free disk space is below [storage.free_space].warn_gb.
    The timer schedules the weekly whole-lake audit separately. Use --full-audit-only
    to run just the audit when it is due.

    """
    from cnequity.diagnostics.source_health import effective_vantage
    from cnequity.storage.meta_backup import backup_meta, backup_raw
    from cnequity.storage.staging_cleanup import LOCK_RETENTION_DAYS, clean_stale_lock_files

    cfg = _cfg(config_path)
    attach_log_file(cfg, "run-maintain")
    path = str(resolve_config_path(config_path).resolve())
    today = shanghai_today()
    if full_audit_only:
        result = _run_due_full_audit(cfg, path, today)
        if result:
            if notify:
                _notify(
                    _("cnequity maintenance"),
                    _("Problems: {names}").format(names=_("Whole-lake audit")),
                )
            raise SystemExit(result)
        return
    audit = (N_("Run audit"), ("audit",), True)
    gate_groups = groups if groups is not None else " ".join(_scheduled_groups(cfg))
    click.echo("--- " + _("Daily group runs") + " ---", err=True)
    problems, notes = _check_daily_groups(cfg)
    for line in [*problems, *notes]:
        click.echo(f"  {line}", err=True)
    # The daily run retries the last 45 days of owed keys; older ones (a key a
    # source could not answer yet, Baostock posts halts about a week late) are
    # asked here.
    for dataset in _owed_datasets(cfg):
        argv = _cne("sync", "--datasets", dataset, "--outstanding", "--config", path)
        if _maintenance_check(_("Outstanding keys: {dataset}").format(dataset=dataset), argv):
            notes.append(_("Outstanding keys: {dataset}").format(dataset=dataset))
    # Derivations a killed backfill recorded and did not finish; the audit
    # below sees the factors they bring up to date.
    from cnequity.cli.backfill_cmds import settle_owed_derivations

    click.echo("--- " + _("Owed derivations") + " ---", err=True)
    try:
        owed = settle_owed_derivations(cfg)
    except Exception as exc:  # noqa: BLE001 — reported; the record stays for next time
        owed = []
        line = _("Owed derivations: failed ({error})").format(error=f"{type(exc).__name__}: {exc}")
        notes.append(line)
        click.echo(f"  {line}", err=True)
    for item in owed:
        line = (
            _("{kind}: {count:,} symbols derived (owed since {since})")
            if item["settled"]
            else _("{kind}: {count:,} symbols still owed (since {since}); retried next time")
        ).format(kind=item["kind"], count=item["symbols"], since=item["owed_since"][:19])
        if item["settled"] and item.get("status") == "degraded":
            line += _(" (degraded)")
            notes.append(line)
        elif not item["settled"]:
            notes.append(line)
        click.echo(f"  {line}", err=True)
    if not owed:
        click.echo("  " + _("nothing owed"), err=True)
    # Repairs whose need the lake itself proves; the audit below sees their rows.
    from cnequity.storage.repairs.routine import run_routine_repairs

    click.echo("--- " + _("Routine repairs") + " ---", err=True)
    for outcome in run_routine_repairs(cfg, today):
        if outcome.get("error"):
            line = _("{repair}: failed ({error})").format(
                repair=outcome["repair"], error=outcome["error"]
            )
            notes.append(line)
        elif outcome["applied"] and outcome.get("removed"):
            line = _("{repair}: {rows} wrong rows removed").format(
                repair=outcome["repair"], rows=outcome["rows"]
            )
        elif outcome["applied"]:
            line = _("{repair}: {rows} rows published").format(
                repair=outcome["repair"], rows=outcome["rows"]
            )
        else:
            line = _("{repair}: nothing to repair").format(repair=outcome["repair"])
        click.echo(f"  {line}", err=True)
        if outcome.get("held"):
            line = _(
                "{repair}: {rows} suspect rows kept, evidence incomplete (see the log)"
            ).format(repair=outcome["repair"], rows=outcome["held"])
            click.echo(f"  {line}", err=True)
    # The rows filled above can be inputs of days already derived; the audit reads the result.
    from cnequity.cli.run_cmds import settle_after_repairs

    try:
        late = settle_after_repairs(cfg)
    except Exception as exc:  # noqa: BLE001 — reported; the next daily update derives them
        late = {"error": f"{type(exc).__name__}: {exc}"}
        click.echo(f"  {late['error']}", err=True)
    if late is not None and (late.get("error") or late["status"] != "success"):
        notes.append(
            _("Schedule group {name}: {status}").format(
                name="closing", status=late.get("error") or late["status"]
            )
        )
    for label, args, gating in (audit, *_CHECKS):
        argv = list(args)
        if args[0] == "status" and gate_groups:
            argv += ["--groups", gate_groups]
            if groups is None:
                argv.append("--core-only")
        if args[:2] == ("sources", "probe"):
            argv += ["--vantage", effective_vantage(cfg)]
        if _maintenance_check(label, _cne(*argv, "--config", path)):
            (problems if gating else notes).append(_(label))

    # A lake that has not been upgraded onto its catalog has none to keep.
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE

    if (lake_root(cfg) / CATALOG_FILE).exists():
        # Before retention: the files a merge replaces then go when their
        # revision ages out, like any other.
        if _maintenance_check(
            N_("Merging small files"),
            _cne("storage", "compact", "--apply", "--config", path),
        ):
            notes.append(_("Merging small files"))
        if _maintenance_check(
            N_("Lake catalog retention"),
            _cne("storage", "catalog-retention", "--apply", "--config", path),
        ):
            notes.append(_("Lake catalog retention"))

    click.echo(f"--- {_('Metadata backup')} ---", err=True)
    try:
        with step_scope(Message(N_("Metadata backup"))):
            result = backup_meta(
                cfg.meta_root,
                cfg.backup_root,
                retention_days=cfg.maintenance_backup_retention_days,
                retention_count=cfg.maintenance_backup_retention_count,
                catalog=lake_root(cfg) / CATALOG_FILE,
            )
        click.echo(
            _("Wrote {archive} ({size:,} bytes); {kept} archives kept, {removed} removed.").format(
                archive=result.archive,
                size=result.size_bytes,
                kept=result.kept,
                removed=len(result.removed),
            ),
            err=True,
        )
    except (OSError, ValueError) as exc:
        click.echo(_("Metadata backup failed: {exc}").format(exc=exc), err=True)
        problems.append(_("Metadata backup"))
    # Before packing: a day is copied in whatever form it has, once.
    try:
        with step_scope(Message(N_("Raw archive backup"))):
            raw = backup_raw(cfg.meta_root, cfg.backup_root)
        if raw.busy:
            click.echo(_("Raw archive backup skipped: packing is running."), err=True)
        else:
            click.echo(
                _("Backed up {days} raw capture day(s) ({size:,} bytes); {kept} kept.").format(
                    days=len(raw.written), size=raw.size_bytes, kept=raw.kept
                ),
                err=True,
            )
    except OSError as exc:
        click.echo(_("Raw archive backup failed: {exc}").format(exc=exc), err=True)
        problems.append(_("Raw archive backup"))

    if cfg.raw_archive_pack_after_days and _maintenance_check(
        N_("Raw archive packing"), _cne("storage", "raw-pack", "--apply", "--config", path)
    ):
        notes.append(_("Raw archive packing"))

    # Every run and every cached answer leaves an empty lock file behind. Each is deleted under its own
    # lock, so one that a process holds stays.
    click.echo(f"--- {_('Lock files')} ---", err=True)
    try:
        removed = clean_stale_lock_files(cfg.meta_root, retention_days=LOCK_RETENTION_DAYS)
        click.echo(
            _("Deleted {count} lock files older than {days} days that no process holds.").format(
                count=removed, days=LOCK_RETENTION_DAYS
            ),
            err=True,
        )
    except OSError as exc:
        click.echo(_("Deleting lock files failed: {exc}").format(exc=exc), err=True)
        notes.append(_("Lock files"))

    if _maintenance_check(
        N_("Expiry preview"), _cne("run", "clean", "--dry-run", "--config", path)
    ):
        notes.append(_("Expiry preview"))

    click.echo(f"--- {_('Free space')} ---", err=True)
    from cnequity.storage.free_space import free_space

    space = free_space(cfg)
    click.echo(
        _("{free:.1f} GB free of {total:.1f} GB.").format(
            free=space.free_bytes / 1e9, total=space.total_bytes / 1e9
        ),
        err=True,
    )
    if space.critical:
        click.echo(
            _(
                "Below [storage.free_space].stop_gb ({stop:g} GB): runs, backfills, derives and "
                "repairs refuse to start. `cne storage usage` shows where the space goes."
            ).format(stop=space.stop_bytes / 1e9),
            err=True,
        )
        problems.append(_("Free space"))
    elif space.low:
        click.echo(
            _(
                "Below [storage.free_space].warn_gb ({warn:g} GB): retention keeps replaced "
                "revisions for one day. `cne storage usage` shows where the space goes."
            ).format(warn=space.warn_bytes / 1e9),
            err=True,
        )
        problems.append(_("Free space"))

    if notes:
        click.echo(_("Reported, not failing: {names}").format(names=", ".join(notes)), err=True)
    if problems:
        summary = ", ".join(problems)
        click.echo(_("Maintenance found problems: {names}").format(names=summary), err=True)
        if notify:
            _notify(_("cnequity maintenance"), _("Problems: {names}").format(names=summary))
        raise SystemExit(1)
    click.echo(_("Maintenance OK."), err=True)


@cli.group()
def schedule():
    """Install, inspect or remove this lake's scheduled daily update.

    \b
    The timer belongs to the current user (launchd on macOS, cron on Linux, Task Scheduler
    on Windows) and checks once a minute. Each trading day, once [job.daily].run_at
    (Beijing time) has passed, it runs `cne sync`, then `cne run maintain`; after
    [job.stale].run_at it retries the snapshots the day missed. It is the same timer the
    dashboard's operations page manages, so either place shows and changes it.

    """


def _service(config_path: str):
    from cnequity.ops.catalog import OpsError
    from cnequity.ops.scheduler import ScheduleService

    try:
        return ScheduleService(_cfg(config_path))
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None


def _describe_schedule(spec) -> str:
    line = _("Event group {group} every {minutes} minutes").format(
        group=spec.group or _("(all)"), minutes=spec.every_minutes
    )
    if spec.jitter_seconds:
        line += _(", up to {seconds}s later at random").format(seconds=spec.jitter_seconds)
    if spec.quiet_hours:
        line += _(", every {minutes} minutes during {hours} Beijing time").format(
            minutes=max(spec.every_minutes, spec.quiet_every_minutes), hours=spec.quiet_hours
        )
    return line


def _legacy_jobs() -> list[str]:
    if sys.platform != "darwin":
        return []
    agents = Path.home() / "Library" / "LaunchAgents"
    return [name for name in _LEGACY_LAUNCHD if (agents / f"{name}.plist").exists()]


@schedule.command("status")
@config_option
@click.option("--json", "as_json", is_flag=True, help=N_("Output machine-readable JSON."))
def schedule_status(config_path: str, as_json: bool):
    """Show whether the timer is installed and active, what it runs, and when it last checked."""
    from cnequity.ops.catalog import OpsError
    from equitylake_core.app.install import installed_from

    try:
        service = _service(config_path)
        home = service.home()
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None
    legacy = _legacy_jobs()
    # The code the installed timer runs: a pinned commit, or this install.
    code = (
        installed_from(service.backend.argv[0], "cnequity")
        if (home.get("native") or {}).get("installed")
        else None
    )
    if as_json:
        keys = ("backend", "enabled", "daily", "stale", "daily_run_at", "stale_run_at")
        payload = {key: home.get(key) for key in keys}
        payload.update(
            events=home.get("events"),
            events_group=home.get("events_group"),
            event_schedules=home.get("event_schedules"),
            daily_packs=home.get("daily_packs"),
            timer_health=home.get("timer_health"),
            last_tick=home.get("last_tick"),
            native=home.get("native"),
            code=code,
            legacy_jobs=legacy,
        )
        click.echo(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
        return
    native = home.get("native") or {}
    if not native.get("available"):
        click.echo(
            _("This user cannot use the system scheduler ({backend}).").format(
                backend=home.get("backend")
            )
        )
    state = _("enabled") if home.get("enabled") else _("not enabled")
    click.echo(
        _("Scheduled update: {state} ({backend})").format(state=state, backend=home.get("backend"))
    )
    if code:
        click.echo(_("  Runs cnequity {code}").format(code=code))
    if home.get("daily"):
        click.echo(
            _("  Daily update after {at} Beijing time, then maintenance").format(
                at=home.get("daily_run_at")
            )
        )
    if home.get("stale"):
        click.echo(_("  Snapshot catch-up after {at}").format(at=home.get("stale_run_at")))
    if home.get("daily_packs"):
        click.echo(_("  Research packs: {packs}").format(packs=", ".join(home["daily_packs"])))
    if home.get("events") and home.get("event_schedules"):
        from cnequity.config import EventSchedule

        for entry in home["event_schedules"]:
            click.echo("  " + _describe_schedule(EventSchedule(**entry)))
    elif home.get("events"):
        click.echo(
            _("  Event group {group} every {minutes} minutes").format(
                group=home.get("events_group"), minutes=home.get("events_interval_minutes")
            )
        )
    tick = home.get("last_tick") or {}
    if tick:
        click.echo(
            _("  Last check: {at} ({status})").format(at=tick.get("at"), status=tick.get("status"))
        )
    if home.get("enabled") and home.get("timer_health") == "stale":
        click.echo(
            _(
                "  The timer has not checked in for over 20 minutes; is the machine asleep or the user logged out?"
            )
        )
    if home.get("warning"):
        click.echo(f"  {home['warning']}")
    if legacy:
        click.echo(
            _(
                "Legacy scripts/scheduler jobs are also installed: {names}. Unload them "
                "(launchctl bootout gui/$(id -u)/<name>) and delete their plists in "
                "~/Library/LaunchAgents so the lake is not updated twice."
            ).format(names=", ".join(legacy))
        )


@schedule.command("install")
@config_option
@click.option(
    "--pack",
    "packs",
    multiple=True,
    type=click.Choice(["market", "fundamentals", "universe"]),
    help=N_(
        "Update only these research packs' schedule groups, without event streams. Repeatable. "
        "Default: keep the current selection (every schedule group on a first install)."
    ),
)
@click.option(
    "--no-stale", is_flag=True, help=N_("Do not retry missed snapshots after [job.stale].run_at.")
)
@click.option(
    "--events-group",
    default=None,
    help=N_("Also run this event-stream group (announcements, news) on its own interval."),
)
@click.option(
    "--events-every",
    type=click.IntRange(1, 1440),
    default=60,
    show_default=True,
    help=N_("With --events-group: minutes between runs."),
)
@click.option(
    "--events/--no-events",
    "events_switch",
    default=None,
    help=N_(
        "Run the config's [[job.events.schedules]] (or turn them off). Default: keep the current "
        "setting; on when the config defines schedules and nothing is set yet."
    ),
)
@click.option("--yes", "-y", is_flag=True, help=N_("Install without asking for confirmation."))
def schedule_install(
    config_path: str,
    packs: tuple[str, ...],
    no_stale: bool,
    events_group: str | None,
    events_every: int,
    events_switch: bool | None,
    yes: bool,
):
    """Install (or update) the current user's timer for this lake."""
    from cnequity.ops.catalog import OpsError
    from cnequity.ops.scheduler import settings

    service = _service(config_path)
    cfg = service.config
    # Whatever this command has no flag for — or was not given one for — keeps
    # its current value, so installing from here never undoes a backup or event
    # schedule set up on the dashboard.
    saved = settings(cfg)
    if cfg.event_schedules and events_group is not None:
        raise click.UsageError(
            _(
                "This config defines [[job.events.schedules]]; edit them there instead of --events-group."
            )
        )
    if events_switch is not None:
        events = events_switch
    elif cfg.event_schedules and "events" not in saved:
        events = True
    else:
        events = events_group is not None or bool(saved.get("events"))
    try:
        preview = service.preview(
            daily=True,
            stale=not no_stale,
            daily_run_at=cfg.daily_run_at,
            stale_run_at=cfg.stale_run_at,
            backup=bool(saved.get("backup")),
            backup_run_at=saved.get("backup_run_at", "23:00"),
            backup_datasets=saved.get("backup_datasets"),
            backup_root=saved.get("backup_root"),
            events=events,
            events_group=events_group or saved.get("events_group"),
            events_interval_minutes=(
                events_every
                if events_group is not None
                else saved.get("events_interval_minutes", events_every)
            ),
            daily_packs=list(packs) if packs else list(saved.get("daily_packs") or []),
        )
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None
    click.echo(_("System scheduler: {backend}").format(backend=preview["backend"]))
    click.echo(
        _("Daily update after {at} Beijing time, then `cne run maintain`").format(
            at=cfg.daily_run_at
        )
    )
    if not no_stale:
        click.echo(_("Snapshot catch-up after {at}").format(at=cfg.stale_run_at))
    if preview.get("events") and cfg.event_schedules:
        for spec in cfg.event_schedules:
            click.echo(_describe_schedule(spec))
    elif preview.get("events"):
        click.echo(
            _("Event group {group} every {minutes} minutes").format(
                group=preview.get("events_group"), minutes=preview.get("events_interval_minutes")
            )
        )
    if preview.get("backup"):
        click.echo(_("Snapshot backup after {at}").format(at=preview.get("backup_run_at")))
    click.echo(preview["confirmation"])
    legacy = _legacy_jobs()
    if legacy:
        click.echo(
            _(
                "Legacy scripts/scheduler jobs are installed ({names}); unload them first "
                "(launchctl bootout gui/$(id -u)/<name>) and delete their plists in "
                "~/Library/LaunchAgents, or the lake is updated twice."
            ).format(names=", ".join(legacy)),
            err=True,
        )
    if not yes and not click.confirm(_("Install it?"), default=True):
        raise SystemExit(1)
    try:
        service.apply(preview["token"], acknowledged=True, requested_by="cli")
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None
    click.echo(_("Installed. `cne schedule status` shows when it last checked."))


@schedule.command("remove")
@config_option
@click.option("--yes", "-y", is_flag=True, help=N_("Remove without asking for confirmation."))
def schedule_remove(config_path: str, yes: bool):
    """Stop scheduled runs for this lake and unregister its timer. Running jobs finish."""
    from cnequity.ops.catalog import OpsError

    service = _service(config_path)
    cfg = service.config
    try:
        preview = service.preview(
            daily=False,
            stale=False,
            daily_run_at=cfg.daily_run_at,
            stale_run_at=cfg.stale_run_at,
        )
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None
    if not yes and not click.confirm(_("Remove the scheduled update for this lake?"), default=True):
        raise SystemExit(1)
    try:
        service.apply(preview["token"], acknowledged=True, requested_by="cli")
    except OpsError as exc:
        raise click.ClickException(str(exc)) from None
    click.echo(_("Removed. Nothing runs on a schedule for this lake now."))
