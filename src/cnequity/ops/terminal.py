"""Terminal commands that write the lake take their turn in its job queue.

A `cne sync`, `cne backfill`, `cne run …` typed at a terminal becomes a job
of the lake (:func:`turn`): it waits behind conflicting work the way a console
or timer job does, instead of failing on a busy lock, then runs right here,
in this process, with this terminal's output, prompts and environment. It is
listed in the console while it waits and runs, and can be cancelled there.

``--detach`` hands the same command to the lake's executor instead
(:func:`detach`): it returns at once, and the work goes on after the
terminal closes.

Every command is listed below, queued (with the lock class it needs for its
arguments) or direct; a test keeps the list whole, so a new command cannot
slip past the queue unnoticed.
"""

from __future__ import annotations

import contextlib
import os
import shlex
import sys
from collections.abc import Callable, Iterator
from contextvars import ContextVar
from pathlib import Path
from typing import Any

import click

from cnequity.config.trial import TRIAL_PROFILES
from cnequity.i18n import N_, _

#: Set inside a job (an executor's worker, or a terminal command that took its
#: turn) and inherited by the processes it starts: they are part of that job.
LAUNCH_ENV = "CNE_LAUNCH_ID"
#: Who launched the job a run belongs to: ``serve`` (console or timer) or ``terminal``.
LAUNCH_SOURCE_ENV = "CNE_LAUNCH_SOURCE"
#: Run commands directly, outside the queue (the test suite).
DIRECT_ENV = "CNE_RUN_DIRECT"

#: The arguments `cne` was started with, for ``--detach`` to hand on.
_ARGS: ContextVar[list[str] | None] = ContextVar("cne_args", default=None)

Rule = Callable[[dict[str, Any], Any], str | None]


def _always(lock_class: str) -> Rule:
    return lambda params, config: lock_class


def _when_applied(params: dict[str, Any], config) -> str | None:
    return "lake-write" if params.get("apply") or params.get("apply_changes") else None


def _catch_up(datasets: list[str], config) -> str:
    """Catching datasets up: the events lock for event streams only, else the daily one."""
    from cnequity.domain.datasets import DATASETS

    event_steps = {step for group in config.events_groups.values() for step in group.steps}
    events = [
        name
        for name in datasets
        if name in event_steps or (name in DATASETS and DATASETS[name].session_scope == "calendar")
    ]
    if events and len(events) == len(datasets):
        return "ingest-events"
    return "lake-write" if events else "ingest-daily"


def _names(value) -> list[str]:
    if not value:
        return []
    if isinstance(value, str):
        return [part.strip() for part in value.split(",") if part.strip()]
    return [str(part) for part in value]


def _sync(params: dict[str, Any], config) -> str | None:
    if params.get("plan"):
        return None
    if params.get("start_str") or params.get("refetch") or params.get("outstanding"):
        return "lake-write"
    datasets = _names(params.get("datasets_str"))
    return _catch_up(datasets, config) if datasets else "ingest-daily"


def _run_daily(params: dict[str, Any], config) -> str | None:
    datasets = _names(params.get("stale_datasets"))
    return _catch_up(datasets, config) if datasets else "ingest-daily"


def _retry(params: dict[str, Any], config) -> str | None:
    run_id = params.get("run_id")
    if not run_id:
        return "ingest-daily"
    from cnequity.orchestrator.engine import job_family
    from cnequity.orchestrator.manifest import Manifest

    record = Manifest(config.manifest_path).get_run(run_id)
    if record is None:
        return "lake-write"
    family = job_family(str(record["job_name"]))
    return {"daily": "ingest-daily", "events": "ingest-events", "init": "init"}.get(
        family, "lake-write"
    )


def _init(params: dict[str, Any], config) -> str | None:
    # A demo or sample builds a lake of its own, not the one *config* names.
    return None if params.get("profile") in TRIAL_PROFILES else "init"


QUEUED: dict[str, Rule] = {
    "init": _init,
    "sync": _sync,
    "backfill": lambda params, config: None if params.get("plan") else "lake-write",
    "derive": lambda params, config: "lake-write" if params.get("name") else None,
    "import shfe-archive": _when_applied,
    "import minute-bars": _when_applied,
    "migrate": _when_applied,
    "upgrade": _when_applied,
    "run daily": _run_daily,
    "run events": _always("ingest-events"),
    "run maintain": _always("ingest-daily"),
    "run retry": _retry,
    "run compact": _always("lake-write"),
    "run clean": lambda params, config: None if params.get("dry_run") else "lake-write",
    "snapshot create": _always("lake-write"),
    "snapshot restore": _always("lake-write"),
    "storage catalog-retention": _when_applied,
    "storage compact": _when_applied,
    "storage raw-pack": _when_applied,
    "ths-official backfill": _always("lake-write"),
    "ths-official repair-bars": _when_applied,
    "ths-official resource-sectors": _when_applied,
    "repair adj-factors": _when_applied,
    "repair bar-amounts": _when_applied,
    "repair bar-turnover": _when_applied,
    "repair bse-tip-turnover": _when_applied,
    "repair delisted-actions": _when_applied,
    "repair ex-dates": _when_applied,
    "repair financial-originals": _when_applied,
    "repair fund-no-print": _when_applied,
    "repair fund-no-trade": _when_applied,
    "repair mark-lost": _when_applied,
    "repair minute-bars": _when_applied,
    "repair session-rows": _when_applied,
    "repair statement-dates": _when_applied,
    "repair index-history": _when_applied,
    "repair index-snapshots": _when_applied,
    "repair payment-dates": _when_applied,
    "repair ths-bars": _when_applied,
    "repair valuation-outage": _when_applied,
}

#: Commands that run directly: they read, write only outside the lake's data
#: (config, schedule, snapshot store, holds, reports), or serve.
DIRECT = frozenset(
    {
        "audit",
        "check",
        "config create",
        "config diff",
        "config path",
        "config show",
        "config upgrade",
        "config validate",
        "contract diff",
        "contract layers",
        "contract show",
        "contract validate",
        "decision-data cash-rights",
        "decision-data payment-gaps",
        "decision-data stock-terms",
        "delisted status",
        "doctor",
        "locks",
        "mcp",
        "profile list",
        "profile show",
        "query",
        "quote",
        "realtime record",
        "schedule install",
        "schedule remove",
        "schedule status",
        "serve",
        "snapshot delete",
        "snapshot export",
        "snapshot import",
        "snapshot verify",
        "sources limits",
        "sources policy",
        "sources probe",
        "sources resilience",
        "sources slo",
        "sources substitutes",
        "stats rebuild",
        "stats show",
        "status",
        "storage explain",
        "storage export",
        "storage hold",
        "storage import",
        "storage inspect",
        "storage plan",
        "storage raw-external",
        "storage release",
        "storage usage",
        "storage verify-catalog",
        "ths-official capture",
        "verify",
    }
)


def remember_args(args: list[str]) -> None:
    """Keep the arguments `cne` was started with (see ``--detach``)."""
    _ARGS.set(list(args))


def command_name(ctx: click.Context) -> str:
    """``run daily`` for ``cne run daily``: the command path without the program."""
    return " ".join(ctx.command_path.split()[1:])


def queued(name: str) -> bool:
    return name in QUEUED


def _inside_a_job() -> bool:
    return bool(os.environ.get(LAUNCH_ENV)) or os.environ.get(DIRECT_ENV) == "1"


def _lake_config(ctx: click.Context):
    """The command's config when its lake exists; None runs the command directly."""
    from cnequity.cli._shared import _cfg

    config_path = ctx.params.get("config_path")
    if not config_path or not Path(str(config_path)).expanduser().exists():
        # `cne init` on a new machine writes its config first; nothing else
        # can be working on a lake that has no config yet.
        return None
    try:
        config = _cfg(str(config_path))
    except click.ClickException:
        return None  # the command reports it
    if not Path(config.meta_root).exists():
        return None
    return config


def lock_class(ctx: click.Context, config) -> str | None:
    rule = QUEUED.get(command_name(ctx))
    return None if rule is None else rule(dict(ctx.params), config)


@contextlib.contextmanager
def turn(ctx: click.Context) -> Iterator[None]:
    """Run the command as its own job when it writes the lake; directly otherwise."""
    name = command_name(ctx)
    detaching = bool(ctx.meta.get(DETACH_KEY))
    if name not in QUEUED or _inside_a_job():
        if detaching and name in QUEUED:
            raise click.UsageError(_("--detach cannot be used inside a job."))
        yield
        return
    config = _lake_config(ctx)
    exclusion = None if config is None else lock_class(ctx, config)
    if exclusion is None:
        if detaching:
            raise click.UsageError(_("--detach only applies when the command writes the lake."))
        yield
        return
    if detaching:
        detach(ctx, config, exclusion)
        ctx.exit(0)
    with _own_job(ctx, config, exclusion, name):
        yield


def _command_line(name: str) -> str:
    args = _ARGS.get()
    return "cne " + (shlex.join(args) if args is not None else name)


@contextlib.contextmanager
def _own_job(ctx: click.Context, config, exclusion: str, name: str) -> Iterator[None]:
    from cnequity.i18n import current_language
    from cnequity.ops.environment import code_version
    from cnequity.ops.executor import CNMarket
    from cnequity.ops.records import COMMAND_KIND, job_priority, job_slot, jobs_for, lock_dir
    from equitylake_core.app.executor import JobCancelled, run_here

    table = jobs_for(config)
    market = CNMarket(config, jobs_path=table.path)
    line = _command_line(name)
    payload = {
        "op": "terminal",
        "title": line,
        "title_en": line,
        "command": line,
        "argv": _ARGS.get(),
        "config_path": str(config.config_path),
        "lock_class": exclusion,
        "language": current_language(),
        "cwd": os.getcwd(),
    }

    def waiting(job, ahead, held) -> None:
        from cnequity.ops.preflight import waits

        reasons = waits(config, exclusion, ahead) or [_("Another job is ahead of it in the queue.")]
        click.echo(
            _("Waiting for its turn (Ctrl-C to cancel): {reasons}").format(
                reasons=" ".join(reasons)
            ),
            err=True,
        )

    try:
        session = run_here(
            table,
            lock_dir(config),
            COMMAND_KIND,
            payload,
            conflicts=market.conflicts,
            blocked=market.blocked,
            waiting=waiting,
            exclusion=exclusion,
            priority=job_priority(_ARGS.get()),
            requested_by="terminal",
            code_version=code_version(),
        )
        job = session.__enter__()
    except JobCancelled:
        raise click.ClickException(_("Cancelled from the console before it started.")) from None
    except KeyboardInterrupt:
        click.echo(_("Cancelled before it started."), err=True)
        ctx.exit(130)
    saved = {key: os.environ.get(key) for key in (LAUNCH_ENV, LAUNCH_SOURCE_ENV)}
    os.environ[LAUNCH_ENV] = job.job_id
    os.environ[LAUNCH_SOURCE_ENV] = "terminal"
    error: BaseException | None = None
    try:
        with job_slot(exclusion, config, _ARGS.get()):
            yield
    except BaseException as exc:
        error = exc
        raise
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        outcome = _outcome(error)
        if outcome is not None and _turned_down(error, config, job.job_id, name):
            outcome["state"] = "refused"
        if outcome is not None:
            table.report(job.job_id, outcome)
        exc_info = (type(error), error, error.__traceback__) if error else (None, None, None)
        session.__exit__(*exc_info)


#: Commands that record a run before they do any work.
_RECORDS_A_RUN = frozenset(
    {"init", "sync", "backfill", "derive", "run daily", "run events", "run retry"}
)


def _at_a_terminal() -> bool:
    return sys.stderr.isatty()


def _turned_down(error: BaseException | None, config, job_id: str, name: str) -> bool:
    """Whether a person at a terminal was told no before anything ran.

    A mistyped dataset is not a job that needs a look: the console counted each
    one, and hid the failures among them. A timer or a script has nobody
    reading its terminal, so its refusals still count.
    """
    if not isinstance(error, click.ClickException) or not _at_a_terminal():
        return False
    if isinstance(error, click.UsageError):
        return True
    if name not in _RECORDS_A_RUN:
        return False
    from cnequity.orchestrator.manifest import Manifest

    return not Manifest(config.manifest_path).launch_started_a_run(job_id)


def _outcome(error: BaseException | None) -> dict[str, Any] | None:
    """What the console shows for a terminal job; None for Ctrl-C or a cancel (interrupted)."""
    if error is None:
        return {"state": "complete", "exit_code": 0, "message": None}
    if isinstance(error, KeyboardInterrupt | click.Abort):
        return None
    if isinstance(error, click.exceptions.Exit):
        code = error.exit_code
    elif isinstance(error, SystemExit):
        code = error.code if isinstance(error.code, int) else int(error.code is not None)
    elif isinstance(error, click.ClickException):
        return {"state": "error", "exit_code": error.exit_code, "message": error.format_message()}
    else:
        return {"state": "error", "exit_code": 1, "message": f"{type(error).__name__}: {error}"}
    if code == 0:
        return {"state": "complete", "exit_code": 0, "message": None}
    return {"state": "failed", "exit_code": code, "message": None}


# -- --detach -------------------------------------------------------------------------

DETACH_KEY = "cne.detach"


def _store_detach(ctx: click.Context, param: click.Parameter, value: bool) -> bool:
    if value:
        ctx.meta[DETACH_KEY] = True
    return value


def detach_option() -> click.Option:
    return click.Option(
        ["--detach"],
        is_flag=True,
        expose_value=False,
        is_eager=False,
        callback=_store_detach,
        help=N_(
            "Queue it for the lake's executor and return at once; it keeps running after this terminal closes."
        ),
    )


def detach(ctx: click.Context, config, exclusion: str) -> None:
    """Hand the command to the lake's executor and say where to follow it."""
    import secrets

    from cnequity.i18n import current_language
    from cnequity.ops import executor
    from cnequity.ops.environment import code_version, command_environment
    from cnequity.ops.records import COMMAND_KIND, job_priority, jobs_for, lock_dir, logs_dir
    from equitylake_core.app.jobs import write_job_env

    args = [arg for arg in (_ARGS.get() or []) if arg != "--detach"]
    if not args:
        raise click.UsageError(_("--detach needs the command's own arguments."))
    job_id = secrets.token_hex(16)
    logs = logs_dir(config)
    logs.mkdir(parents=True, exist_ok=True)
    out = logs / f"cne-terminal-job-{job_id}.out.log"
    err = logs / f"cne-terminal-job-{job_id}.err.log"
    line = "cne " + shlex.join(args)
    payload = {
        "op": "terminal",
        "title": line,
        "title_en": line,
        "command": line,
        "argv": args,
        "config_path": str(config.config_path),
        "lock_class": exclusion,
        "result_kind": "plain",
        "language": current_language(),
        "cwd": os.getcwd(),
    }
    table = jobs_for(config)
    write_job_env(lock_dir(config), job_id, command_environment())
    table.submit(
        COMMAND_KIND,
        payload,
        exclusion=exclusion,
        priority=job_priority(args),
        requested_by="terminal",
        code_version=code_version(),
        launcher=executor.launcher(str(config.config_path), None),
        logs=(str(out), str(err)),
        job_id=job_id,
    )
    executor.start(config, str(config.config_path))
    click.echo(
        _(
            "Queued as job {job_id}. Output: {out} (log: {err}); `cne serve` shows it under Operations."
        ).format(job_id=job_id, out=out, err=err)
    )
