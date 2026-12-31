"""Config resolution and the small pieces every command group needs.

`config_option` exists because `--config` was declared 34 separate times, each
free to drift in default or help text. One decorator makes the contract single.
"""

from __future__ import annotations

import logging
import os
import re
import shlex
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime, timezone
from pathlib import Path

import click

from cnequity.config import load_config
from cnequity.config.errors import ConfigError
from cnequity.config.locate import (
    CONFIG_ENV_VAR,
    PROJECT_CONFIG,
    TRIAL_CONFIGS,
    default_config_path,
    find_config,
    find_trial_config,
    user_config_path,
)
from cnequity.config.logging import DEFAULT_LOGGING, logging_settings
from cnequity.i18n import N_, _
from cnequity.terminal_log import LOG_FORMAT as LOG_FORMAT
from cnequity.terminal_log import RedactedFormatter, configured_log_secrets, diagnostic_formatter

USER_CONFIG = PROJECT_CONFIG.as_posix()
EXAMPLE_CONFIG = "configs/cnequity.example.toml"
DEMO_CONFIG = TRIAL_CONFIGS["demo"].as_posix()
DEMO_DATA_ROOT = "data/cnequity-demo"
SAMPLE_CONFIG = TRIAL_CONFIGS["sample"].as_posix()
SAMPLE_DATA_ROOT = "data/cnequity-sample"
DEFAULT_CONFIG = USER_CONFIG


def ingest_scope_label(universe: str) -> str:
    """Human-readable ingest scope without overstating configured coverage."""
    return {
        "all_a": _("all A shares in Shanghai, Shenzhen and Beijing"),
        "all_a_sh_sz": _("Shanghai and Shenzhen A shares (config excludes Beijing)"),
        "all_instruments": _("every exchange-traded instrument in instruments (including ETF/LOF)"),
    }.get(universe, _("configured scope {universe}").format(universe=universe))


def config_option(func):
    """Attach the standard `--config` option.

    Equivalent to the hand-written option it replaces, including the parameter
    name (`config_path`) every command body already reads.
    """
    return click.option(
        "--config",
        "config_path",
        # Resolved in the callback, not here: the default depends on which
        # files exist when the command runs (see `cnequity.config.locate`).
        # The parameter source stays DEFAULT, which is what lets `cne init`
        # tell an implicit config it may create from a mistyped explicit one.
        default=None,
        callback=_implicit_config,
        # Static on purpose: the generated CLI reference must not carry the
        # path of whichever machine rendered it. Windows uses %APPDATA%.
        show_default=f"{USER_CONFIG}, else ~/.config/cnequity/config.toml",
        help=N_("Path to the config file."),
        # The shell pipelines already read `CNE_CONFIG` and passed it through
        # as `--config`; the CLI itself did not, so a cron line that forgot its
        # `cd` failed with "Config not found" instead of using the config the
        # environment already named.
        envvar=CONFIG_ENV_VAR,
        show_envvar=True,
    )(func)


def _root_config(ctx: click.Context | None) -> str | None:
    if ctx is None:
        return None
    root_obj = ctx.find_root().obj
    if isinstance(root_obj, dict):
        value = root_obj.get("config_path")
        if isinstance(value, str) and value:
            return value
    return None


def _implicit_config(ctx: click.Context, param: click.Parameter, value: str | None) -> str:
    source = ctx.get_parameter_source(param.name or "config_path")
    if source is click.core.ParameterSource.COMMANDLINE and value is not None:
        return value
    root_cfg = _root_config(ctx)
    if root_cfg is not None:
        return root_cfg
    if value is not None:
        return value
    if ctx.info_name in TRIAL_READERS and ctx.parent is not None and ctx.parent.parent is None:
        trial = trial_config_fallback()
        if trial is not None:
            return trial
    return str(default_config_path())


# Top-level commands that only look at a lake. Right after `cne init --profile
# demo` the demo lake is the only one there is, so these open it without
# --config. Commands that fetch or write still ask for the config by name.
TRIAL_READERS = frozenset({"query", "status", "check", "serve", "doctor"})


def trial_config_fallback() -> str | None:
    """The trial config a bare read opens when no other config exists, announced on stderr."""
    if find_config() is not None:
        return None
    trial = find_trial_config()
    if trial is None:
        return None
    profile, path = trial
    click.echo(
        _(
            "Using the {profile} lake ({config}): there is no other config yet. `cne init` builds the full lake."
        ).format(profile=profile, config=path.as_posix()),
        err=True,
    )
    return path.as_posix()


def config_argument(config: Path) -> str:
    """`` --config X`` for a printed read command, or nothing where the bare command opens *config*."""
    trial = find_trial_config()
    if (
        not os.environ.get(CONFIG_ENV_VAR)
        and find_config() is None
        and trial is not None
        and trial[1].resolve() == Path(config).resolve()
    ):
        return ""
    return f" --config {shell_path(config)}"


def config_is_implicit() -> bool:
    """Whether the running command got its config from neither --config nor CNE_CONFIG."""
    ctx = click.get_current_context(silent=True)
    return (
        ctx is not None
        and _root_config(ctx) is None
        and ctx.get_parameter_source("config_path") is click.core.ParameterSource.DEFAULT
    )


def resolve_config_path(config_path: str):
    path = Path(config_path).expanduser()
    if config_is_implicit() and not path.exists():
        # `cne init --profile demo` writes the demo config, not the user one, so every
        # command it points at afterwards ("if this fails, run `cne sources
        # probe ...`") used to die here on a second, unrelated error — at
        # exactly the moment the user was already trying to recover. Reads fall
        # back to it and say so (`TRIAL_READERS`); everything else names it:
        # `cne init` against a demo data_root is destructive enough that the
        # choice has to stay the user's.
        hint = ""
        trial = find_trial_config()
        if trial is not None:
            hint = _(
                "\nFound {config}, written by `cne init --profile {profile}`. To work on that lake, add `--config {config}`."
            ).format(config=trial[1].as_posix(), profile=trial[0])
        raise click.ClickException(
            _(
                "No config found: looked for {project} in the current directory and {user}. On first use, just run `cne init`: it writes {user} and starts initializing. To only write the config, use `cne config create`. A config elsewhere is named with --config or CNE_CONFIG.{hint}"
            ).format(project=USER_CONFIG, user=user_config_path(), hint=hint)
        )
    if not path.exists():
        raise click.ClickException(_("Config not found: {path}").format(path=path))
    return path


# tomllib ends every decode error with "(at line N, column M)".
_TOML_POSITION = re.compile(r"\(at line (\d+), column (\d+)\)")


def _cfg(config: str):
    path = resolve_config_path(config)
    try:
        cfg = load_config(path)
    except ConfigError as exc:
        raise click.ClickException(
            _("Could not load config {path}: {reason}").format(path=path, reason=exc)
        ) from None
    except (ValueError, TypeError, OSError) as exc:
        # Parser messages may contain a literal token/proxy from the TOML.
        # Keep the path and error type, never echo the configuration text —
        # but do say where: "TOMLDecodeError" alone sent people reading the
        # whole file for one missing quote.
        at = _TOML_POSITION.search(str(exc))
        where = (
            _(" at line {line}, column {column}").format(line=at.group(1), column=at.group(2))
            if at
            else ""
        )
        raise click.ClickException(
            _(
                "Could not load config {path} ({name}{where}); check the TOML syntax, value types, and that rate limits are finite and non-negative."
            ).format(path=path, name=type(exc).__name__, where=where)
        ) from None
    try:
        cfg._validate_source_limits()
    except ValueError as exc:
        raise click.ClickException(str(exc).split("; got", 1)[0]) from None
    _apply_logging_settings(cfg)
    return cfg


def _join_repeats(
    ctx: click.Context, param: click.Parameter, values: tuple[str, ...]
) -> str | None:
    return ",".join(values) if values else None


def comma_option(*param_decls: str, **attrs):
    """A comma-separated option that also accepts repeats: `--only a --only b`.

    A plain option keeps only its last occurrence, so a repeated flag used to
    narrow a scope to the final value without a word; here the occurrences are
    joined and every comma-separated form means the same thing.
    """
    default = attrs.pop("default", None)
    attrs["default"] = (default,) if default is not None else None
    return click.option(*param_decls, multiple=True, callback=_join_repeats, **attrs)


def shell_path(path: Path | str) -> str:
    """*path* as one argument of a command printed for the reader to paste."""
    text = str(path)
    if sys.platform != "win32":
        return shlex.quote(text)
    return f'"{text}"' if " " in text else text


def python_path(path: Path | str) -> str:
    """*path* as the inside of a double-quoted Python string printed to be pasted."""
    return Path(path).as_posix().replace("\\", "\\\\").replace('"', '\\"')


def comma_values(value: str | None, flag: str) -> list[str] | None:
    """An explicit empty scope must never become an unscoped network sweep."""
    if value is None:
        return None
    parts = list(dict.fromkeys(part.strip() for part in value.split(",") if part.strip()))
    if not parts:
        raise click.BadParameter(
            _("Give at least one item; an empty string or only commas is not allowed"),
            param_hint=flag,
        )
    return parts


def terminal_formatter(stream) -> RedactedFormatter:
    """The short, translated view for a person at a terminal; the log format otherwise.

    Output that is redirected — a scheduler capturing stderr, CI, a pipe into
    `tee` — is a log someone reads later, and keeps dates, levels and logger
    names in English like the log file.
    """
    isatty = getattr(stream, "isatty", None)
    try:
        interactive = bool(isatty and isatty())
    except (OSError, ValueError):
        interactive = False
    if interactive:
        from cnequity.terminal_log import TerminalFormatter

        formatter = TerminalFormatter()
        formatter.secrets = configured_log_secrets()
        return formatter
    return diagnostic_formatter()


_CONSOLE = "cne_console"
_FILE = "cne_file"
_QUIET_LOGGERS = ("httpx", "httpcore", "urllib3", "curl_cffi")
# Our loggers: the package and the core it runs on (lock waits log there).
_PACKAGE_LOGGERS = ("cnequity", "equitylake_core")


def _apply_logging_settings(config) -> None:
    ctx = click.get_current_context(silent=True)
    if ctx is None:
        return
    settings = logging_settings(config)
    ctx.meta["cne.logging.settings"] = settings
    secrets = configured_log_secrets(config)
    ctx.meta["cne.logging.secrets"] = secrets
    root = logging.getLogger()
    owned = [h for h in root.handlers if getattr(h, _CONSOLE, False) or getattr(h, _FILE, False)]
    if not owned:
        return
    quiet = ctx.meta.get("cne.logging.quiet", False)
    for handler in owned:
        if isinstance(handler.formatter, RedactedFormatter):
            handler.formatter.secrets = secrets
        if getattr(handler, _CONSOLE, False):
            handler.setLevel(settings.console_threshold(quiet=quiet))
    _enable_package_logging(owned, settings.heartbeat_seconds)


def _enable_package_logging(handlers, interval: int) -> None:
    from cnequity.progress import start_heartbeat

    threshold = min(h.level for h in handlers)
    for name in _PACKAGE_LOGGERS:
        logging.getLogger(name).setLevel(threshold)
    start_heartbeat(interval if threshold <= logging.INFO else 0)


def close_command_logging(ctx: click.Context) -> None:
    """Scope our handlers and heartbeat to a CLI invocation, including when embedded."""
    root = logging.getLogger()
    original = tuple(root.handlers)
    root_level = root.level
    package_levels = {name: logging.getLogger(name).level for name in _PACKAGE_LOGGERS}
    external_levels = {name: logging.getLogger(name).level for name in _QUIET_LOGGERS}

    def close():
        from cnequity.progress import stop_heartbeat

        if ctx.meta.get("cne.logging.owned"):
            stop_heartbeat()
        for handler in root.handlers[:]:
            if handler not in original and (
                getattr(handler, _CONSOLE, False) or getattr(handler, _FILE, False)
            ):
                root.removeHandler(handler)
                handler.close()
        if ctx.meta.get("cne.logging.owned"):
            root.setLevel(root_level)
            for name, level in package_levels.items():
                logging.getLogger(name).setLevel(level)
            for name, level in external_levels.items():
                logging.getLogger(name).setLevel(level)

    ctx.call_on_close(close)


def _progress_logging(quiet: bool = False, *, take_over: bool = True) -> bool:
    """Install the command's stderr handler without replacing an embedding app's handlers."""
    root = logging.getLogger()
    if not take_over and root.handlers:
        return False
    ctx = click.get_current_context(silent=True)
    settings = ctx.meta.get("cne.logging.settings", DEFAULT_LOGGING) if ctx else DEFAULT_LOGGING
    threshold = settings.console_threshold(quiet=quiet)
    handler = logging.StreamHandler()
    setattr(handler, _CONSOLE, True)
    handler.setLevel(threshold)
    formatter = terminal_formatter(handler.stream)
    if ctx is not None:
        formatter.secrets = ctx.meta.get("cne.logging.secrets", formatter.secrets)
    handler.setFormatter(formatter)
    handler.addFilter(
        lambda record: (
            not (getattr(record, "echoed_by_click", False) or getattr(record, "file_only", False))
        )
    )
    if ctx is None:
        logging.basicConfig(level=threshold, handlers=[handler], force=True)
    else:
        ctx.meta["cne.logging.owned"] = True
        ctx.meta["cne.logging.quiet"] = quiet
        for previous in root.handlers[:]:
            if getattr(previous, _CONSOLE, False):
                root.removeHandler(previous)
                previous.close()
        root.addHandler(handler)
        if not any(h is not handler and not getattr(h, _FILE, False) for h in root.handlers):
            root.setLevel(threshold)
    for noisy in _QUIET_LOGGERS:
        logging.getLogger(noisy).setLevel(logging.WARNING)
    from cnequity.progress import enable_stack_dumps

    enable_stack_dumps()
    _enable_package_logging(
        [handler, *(h for h in root.handlers if getattr(h, _FILE, False))],
        settings.heartbeat_seconds,
    )
    return True


def attach_log_file(cfg, command: str) -> Path | None:
    """Tee this run's log into the lake, and say where.

    Progress on the terminal only helps someone watching it. A run that took
    hours and then failed left nothing to read afterwards and nothing to attach
    to a bug report: `CNE_LOG_DIR` was read by the pipeline shell scripts and by
    nothing in the CLI, so `cne init` run by hand wrote no file at all.

    Failing to open the file is never worth failing the run over — `cne init`
    in particular is what creates the directory tree this would live in.
    """
    ctx = click.get_current_context(silent=True)
    if ctx is not None and "cne.logging.file_path" in ctx.meta:
        return ctx.meta["cne.logging.file_path"]
    env_dir = os.environ.get("CNE_LOG_DIR")
    data_root = getattr(cfg, "data_root", None)
    if not env_dir and data_root is None:
        # Nothing to write into and nothing worth failing over: a caller with
        # no lake root is not running the kind of job this file is for.
        return None
    log_dir = Path(env_dir) if env_dir else Path(data_root) / "logs"
    path = (
        log_dir / f"cne-{command}-{datetime.now(timezone.utc):%Y%m%d-%H%M%S-%f}-{os.getpid()}.log"
    )
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(path, encoding="utf-8")
    except OSError as exc:
        logging.getLogger(__name__).warning("no log file at %s: %s", path, exc)
        return None
    settings = logging_settings(cfg)
    handler.setFormatter(diagnostic_formatter(cfg))
    handler.setLevel(settings.file_threshold)
    setattr(handler, _FILE, True)
    root = logging.getLogger()
    root.addHandler(handler)
    _enable_package_logging(
        [handler, *(h for h in root.handlers if getattr(h, _CONSOLE, False))],
        settings.heartbeat_seconds,
    )
    if ctx is not None:
        ctx.meta["cne.logging.file_path"] = path
        ctx.meta["cne.logging.owned"] = True
        from cnequity.progress import current_step, step_scope

        if current_step() is None:
            ctx.find_root().with_resource(step_scope(ctx.command_path))
    launch = os.environ.get("CNE_LAUNCH_ID", "")
    logger = logging.getLogger("cnequity.command")
    logger.info(
        "started %s (task=%s, config=%s)",
        command,
        launch if re.fullmatch(r"[0-9a-f]{32}", launch) else "direct",
        getattr(cfg, "config_path", None) or "built-in",
        extra={"file_only": True},
    )
    click.echo(_("Log written to {path}").format(path=path), err=True)
    return path


def finish_command_logging(ctx: click.Context, elapsed: float, exc: BaseException | None) -> None:
    if "cne.logging.file_path" not in ctx.meta:
        return
    code = (
        exc.code if isinstance(exc, SystemExit) else getattr(exc, "exit_code", int(exc is not None))
    )
    if not isinstance(code, int):
        code = int(code is not None)
    logging.getLogger("cnequity.command").log(
        logging.WARNING if code else logging.INFO,
        "finished (exit=%d, elapsed=%.1fs)",
        code,
        elapsed,
        extra={"file_only": True},
    )


def parse_date_option(value: str | None, flag: str) -> date | None:
    """Parse an ISO date option the way Click reports every other bad input.

    `date.fromisoformat` raises a bare ``ValueError``, and the thirteen call
    sites that used it directly let that reach the operator as a Python
    traceback — for something as ordinary as a typo in ``--start``.
    """
    if value is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise click.BadParameter(
            _("{value!r} is not an ISO date (YYYY-MM-DD)").format(value=value), param_hint=flag
        ) from None


#: Set while a command publishes in many passes: retention waits for its end.
#: Holds whether a pass asked for it, and the config it asked with.
_RETENTION_DEFERRED: ContextVar[dict | None] = ContextVar("retention_deferred", default=None)


@contextmanager
def retention_once(config) -> Iterator[dict]:
    """Apply revision retention once, when a command of many publishing passes ends.

    Retention walks every file of the lake's catalog; after each monthly or
    sliced pass it cost about half a minute, more than most passes themselves.
    The passes inside skip it, and it runs at the end if any of them asked.
    The yielded dict gets the one report, for the command's payload. Nested
    uses leave it to the outermost.
    """
    outer = _RETENTION_DEFERRED.get()
    asked: dict = {} if outer is None else outer
    token = _RETENTION_DEFERRED.set(asked)
    report: dict = {}
    try:
        yield report
    finally:
        _RETENTION_DEFERRED.reset(token)
        if outer is None and "config" in asked:
            attach_revision_retention(asked["config"], report)


def attach_revision_retention(config, payload: dict) -> None:
    """Expire catalog snapshots beyond ``[storage.retention].keep_generations`` after a publish.

    On by default (keep 5); 0 turns it off. A failure is written onto *payload*
    and stderr; it does not change the publish that already completed. Inside
    :func:`retention_once` it waits for the command's end.
    """
    from cnequity.storage.revisions import apply_configured_revision_retention

    deferred = _RETENTION_DEFERRED.get()
    if deferred is not None:
        deferred["config"] = config
        return
    report = apply_configured_revision_retention(config)
    if report is None:
        return
    payload["revision_retention"] = report
    if report["status"] != "ok":
        click.echo(
            _(
                "Revision retention did not finish: {error}. Published data is unchanged; the next backfill or daily run tries again."
            ).format(error=report["error"]),
            err=True,
        )
        return
    if report["removed"]:
        click.echo(
            _(
                "Kept the latest {keep} revisions per dataset, expired {removed} older catalog snapshots, and released {freed_bytes} bytes."
            ).format(
                keep=report["keep"],
                removed=report["removed"],
                freed_bytes=report["freed_bytes"],
            ),
            err=True,
        )


def _run_status_exit_code(status: str, reason: str | None = None) -> int:
    """Coverage limitations remain visible without failing usable execution."""
    from cnequity.orchestrator.outcomes import execution_exit_code

    return execution_exit_code(status, reason)


def _result_exit_code(result: dict) -> int:
    """The exit code of a daily or event run: 0 when it got what was due.

    Older gaps never count (``orchestrator.verdict``); a run that was skipped,
    or that ended before it had a verdict, answers by its status.
    """
    if result.get("run_state") and result.get("status") != "skipped":
        return 0 if result["run_state"] == "ok" else 1
    return _run_status_exit_code(result["status"], result.get("reason_code"))


STAR_URL = "https://github.com/rootSunc/CNEquity"


def star_hint_once(cfg) -> None:
    """After a lake's first successful build, ask for a star — once, on a terminal.

    A marker under ``meta/state`` keeps it to one line per lake; logs, pipes
    and scheduled runs never see it.
    """
    import sys

    if not sys.stderr.isatty():
        return
    marker = Path(cfg.meta_root) / "star-hint-shown"
    if marker.exists():
        return
    try:
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()
    except OSError:
        return
    click.echo(
        _(
            "\nFind it useful? A Star at {STAR_URL} helps, or share it with others maintaining A-share data."
        ).format(STAR_URL=STAR_URL),
        err=True,
    )


def emit_json(payload, **dumps_options) -> None:
    """Print a command's JSON result, and hand it to the dashboard job too.

    Prints ``json.dumps(payload, **dumps_options)`` exactly as the command did.
    A dashboard job sets ``CNE_RESULT_PATH``; the same payload is then written
    there, so the job reads the result instead of scraping the last JSON object
    out of everything the command printed. The last call wins, as the last
    printed object did.
    """
    import json
    import os

    click.echo(json.dumps(payload, **dumps_options))
    target = os.environ.get("CNE_RESULT_PATH")
    if target:
        from equitylake_core.files import write_json_atomic

        write_json_atomic(Path(target), payload, default=str, ensure_ascii=False)


#: ``--apply`` for commands that preview by default (the repairs, ``import``).
apply_option = click.option(
    "--apply", is_flag=True, help=N_("Run it; without this only the plan is printed.")
)
