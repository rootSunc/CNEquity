"""The `cne` command group itself.

It lives apart from `main` so command modules can hang themselves off it
(`@cli.command()`) while `main` imports those modules to register them. Putting
the group in `main` instead makes that a cycle.

The group is sectioned. A flat alphabetical list of nineteen entries tells a
newcomer nothing about which one to type first, and it put `audit`, `verify`
and `status` side by side as if choosing between them were obvious. The
sections are the order a lake is actually used: set up, run, check, consume,
and the low-frequency governance surface underneath.
"""

from __future__ import annotations

import contextlib
import logging

import click

from cnequity.i18n import N_, _, translate_help
from equitylake_core.app import cli as core

# Section title -> commands, in the order a lake is used rather than in the
# order the commands were written. `SECTIONS` is the whole contract: a command
# missing from it shows up under "Other" in `--help`, and a test fails.
# Where a command that no sections list would land. Named so the test that
# forbids leftovers and the formatter cannot drift apart.
LEFTOVER_SECTION = N_("Other")

SECTIONS: list[tuple[str, tuple[str, ...]]] = [
    (N_("Start here"), ("config", "doctor", "init", "upgrade")),
    (
        N_("Run the pipeline"),
        ("sync", "run", "schedule", "backfill", "import", "derive", "migrate", "realtime"),
    ),
    # Recovery tools for one source incident or an older lake's state; the
    # routine path (sync, maintenance) needs none of them.
    (N_("Advanced recovery"), ("repair",)),
    (N_("Check the lake"), ("check", "status", "locks", "verify", "audit", "decision-data")),
    (N_("Use the lake"), ("query", "quote", "serve", "mcp")),
    (
        N_("Governance and inspection"),
        (
            "snapshot",
            "storage",
            "contract",
            "profile",
            "stats",
            "sources",
            "delisted",
            "ths-official",
        ),
    ),
]

# Commands that used to exist at this spelling. Click's own answer for an
# unknown name is "No such command", which for a rename is the one thing the
# caller already knows. A dict of replacements costs nothing to carry and,
# unlike a hidden alias, cannot quietly outlive its deprecation — `cne servers`
# was scheduled for removal in 0.9.0 and was still shipping in 0.10.
MOVED: dict[str, str] = {
    "verify-bars": "cne verify --bars --start <date>",
    "stability": "cne verify --runs",
    "retry": "cne run retry",
    "compact": "cne run compact",
    "clean": "cne run clean",
    "demo": "cne init --profile demo",
    "servers": "cne sources probe --only tdx_protocol",
}


class LocalizedCommand(core.LocalizedHelpOption, core.TranslatedHelp, click.Command):
    """A leaf command whose help follows the process language."""


class LocalizedGroup(core.LocalizedHelpOption, core.TranslatedHelp, click.Group):
    """The base for a subgroup that needs its own class; plain `click.Group` help stays English."""

    command_class = LocalizedCommand
    group_class = type


def moved_hints(mapping: dict[str, str], base: type[click.Group] = LocalizedGroup) -> type:
    """A `click.Group` class that answers an old command name with its new one."""
    return core.moved_hints(mapping, base)


logger = logging.getLogger("cnequity.cli")

# Click prints a ClickException or UsageError itself right after this record is
# logged; the terminal handler skips records carrying this mark so the message
# is not shown twice. Log files and other handlers still get them.
ECHOED_BY_CLICK = core.ECHOED_BY_CLICK

# The skeleton's own words (help chrome, failure records, renamed commands) are
# English in the core; listed here so the catalog keeps their translations.
_CORE_TEXT = (
    N_("Usage: "),
    N_("Options"),
    N_("Show this message and exit."),
    N_("`{command_path} {name}` has been renamed; use `{value}` instead."),
    N_("%s: aborted"),
    N_("%s: interrupted"),
    N_("%s: unhandled error"),
)
core.use_translation(help=translate_help, text=_)


def _interrupt_hint(command: str) -> str | None:
    """What a Ctrl-C left behind, for the commands that write the lake."""
    if command == "init":
        return _("Stopped. Run `cne init` again to resume; finished batches are kept.")
    if command.split(" ", 1)[0] in {"sync", "run", "backfill", "derive", "repair"}:
        return _(
            "Stopped. Finished batches are kept and the run is recorded as interrupted; run the same command again to continue, and `cne status` shows what it finished."
        )
    return None


def _expected_failure(exc: Exception) -> str | None:
    """The message of a failure that is the lake's state, not a bug in the CLI.

    A dataset that was never built (`ReaderError`) or a derive whose input is
    absent (`InputUnavailableError`) reach the top of a command the same way a
    defect does, and used to print a full traceback. Imported here because both
    modules pull in the data stack, which `--help` must not pay for. The core
    adds its own (a held run lock, an owed migration, a missing extension).
    """
    from cnequity.orchestrator.outcomes import InputUnavailableError
    from cnequity.query.reader import ReaderError
    from cnequity.storage.lake_record import LakeMigrationRequired
    from cnequity.storage.lifecycle import LifecycleError
    from cnequity.storage.revisions import DiskSpaceError

    if isinstance(
        exc,
        ReaderError
        | InputUnavailableError
        | LifecycleError
        | DiskSpaceError
        | LakeMigrationRequired,
    ):
        return str(exc)
    return None


class CneCommand(core.MarketCommand):
    """The class every leaf command is built with (see `SectionedGroup`)."""

    # `mcp` speaks JSON-RPC on stdout and `serve` hands logging to uvicorn.
    unscoped = frozenset({"mcp", "serve"})

    @contextlib.contextmanager
    def scope(self, ctx: click.Context):
        from cnequity.ops.terminal import command_name, queued, turn
        from cnequity.progress import step_scope
        from cnequity.query.views import views_follow_publishes

        outages: contextlib.AbstractContextManager = contextlib.nullcontext()
        if queued(command_name(ctx)):
            from cnequity.sources.network import wait_out_outages

            outages = wait_out_outages()
        # Its turn in the lake's job queue first: the progress scope is the command's.
        with turn(ctx), step_scope(ctx.command_path), outages, views_follow_publishes():
            yield

    def get_params(self, ctx: click.Context) -> list[click.Parameter]:
        from cnequity.ops.terminal import command_name, detach_option, queued

        params = super().get_params(ctx)
        if queued(command_name(ctx)):
            params = [*params, detach_option()]
        return params


class SectionedGroup(core.MarketGroup):
    """The `cne` group: the core skeleton with CNEquity's sections, logging and words."""

    command_class = CneCommand
    sections = SECTIONS
    leftover_section = LEFTOVER_SECTION
    moved = MOVED
    logger = logger
    # Two commands own their logging and must keep it. `mcp` speaks JSON-RPC on
    # stdout and holds stderr at WARNING; `serve` hands logging to uvicorn.
    OWNS_ITS_LOGGING = frozenset({"mcp", "serve"})
    owns_logging = OWNS_ITS_LOGGING

    def wire_logging(self, ctx: click.Context) -> None:
        """Give every command the pipeline's own INFO records on stderr.

        `take_over=False`: a root logger somebody else configured is theirs.
        """
        from cnequity.cli._shared import _progress_logging

        _progress_logging(take_over=False)

    def begin(self, ctx: click.Context) -> None:
        from cnequity.cli._shared import close_command_logging

        close_command_logging(ctx)

    def end(self, ctx: click.Context, seconds: float, error: BaseException | None) -> None:
        from cnequity.cli._shared import finish_command_logging

        finish_command_logging(ctx, seconds, error)

    def interrupt_hint(self, command: str) -> str | None:
        return _interrupt_hint(command)

    def main(self, args=None, *rest, **options):
        import sys

        from cnequity.ops.terminal import remember_args

        remember_args(list(sys.argv[1:] if args is None else args))
        return super().main(args, *rest, **options)

    def expected_failure(self, exc: Exception) -> str | None:
        message = _expected_failure(exc)
        return message if message is not None else super().expected_failure(exc)


# Click consults this before deciding a name is unknown, so one setting makes
# commands, subcommands, options and `Choice` values agree on case. Without it
# `cne STATUS` was a dead end: Click's suggestions run on edit distance, and an
# all-caps spelling is too far from its own lowercase to be offered, so the
# error named no way forward. Lowercase typos still get the usual suggestion.
CONTEXT_SETTINGS = {"token_normalize_func": str.lower, "help_option_names": ["-h", "--help"]}


@click.group(cls=SectionedGroup, context_settings=CONTEXT_SETTINGS)
@click.version_option(package_name="cnequity", help=N_("Show the version and exit."))
@click.option(
    "--config",
    "-c",
    "root_config_path",
    default=None,
    help=N_("Path to the config file."),
)
@click.pass_context
def cli(ctx: click.Context, root_config_path: str | None):
    """cnequity: a CLI for collecting China A-share data."""
    if root_config_path is not None:
        ctx.ensure_object(dict)["config_path"] = root_config_path


@cli.group()
def run():
    """Run the pipeline, and repair runs that did not finish.

    \b
    Schedulers run `daily` and `events`. The other three get things back on track by hand after a failure:
    `retry` re-runs, `compact` publishes the data a crashed run left in staging,
    and `clean` clears staging that has already been compacted. Every schedule group
    has its own `compact` step, so a normal day needs none of the three.

    """
