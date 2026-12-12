"""The command-line skeleton a market builds its command on (click).

A market makes one root group with :class:`MarketGroup` (or a subclass) and
hangs its commands off it. The group gives every market the same behaviour:

* ``--help`` in sections, in the order a lake is used (:data:`STANDARD_SECTIONS`
  unless the market lists its own); a command no section names is listed
  under "Other", never hidden;
* a renamed command answers with its new spelling (``moved``);
* every failure becomes one log record: a usage error as a warning, a failure
  that is the lake's state (:meth:`MarketGroup.expected_failure`) as an error
  without a traceback, anything else with its traceback; Ctrl-C gets the
  market's hint on what was kept;
* command names are case-insensitive and ``-h`` is ``--help``.

The standard command names (:data:`STANDARD_COMMANDS`) are the surface both
markets share; :func:`missing` lists the ones a market does not have yet.

Text is English. A market that shows another language installs its
translation once with :func:`use_translation`: help text, option help and
click's chrome are then read through it when shown, not when imported.
"""

from __future__ import annotations

import contextlib
import logging
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from functools import cache
from typing import Any

import click

from equitylake_core.files import raise_open_file_limit

__all__ = [
    "CONTEXT_SETTINGS",
    "ECHOED_BY_CLICK",
    "LocalizedHelpOption",
    "MarketCommand",
    "MarketGroup",
    "moved_hints",
    "public_surface",
    "run",
    "TranslatedHelp",
    "use_translation",
]

#: The commands every market is expected to offer, in the order they are learned.
STANDARD_COMMANDS = (
    "init",
    "update",
    "backfill",
    "status",
    "load",
    "query",
    "verify",
    "clean",
    "doctor",
    "sources",
    "schedule",
    "upgrade",
)

#: Section title -> commands, for a market that lists no sections of its own.
STANDARD_SECTIONS: list[tuple[str, tuple[str, ...]]] = [
    ("Start here", ("config", "doctor", "init", "upgrade")),
    ("Run the pipeline", ("update", "backfill", "schedule", "repair", "clean")),
    ("Check the lake", ("status", "verify", "sources")),
    ("Use the lake", ("load", "query")),
]

LEFTOVER_SECTION = "Other"

#: Marks a log record that click itself prints right after, so a terminal
#: handler can skip it; log files still get it.
ECHOED_BY_CLICK = {"echoed_by_click": True}

# Click consults this before deciding a name is unknown, so commands, options
# and choices agree on case: `STATUS` is `status`.
CONTEXT_SETTINGS = {"token_normalize_func": str.lower, "help_option_names": ["-h", "--help"]}


# A market that configures no logging still gets click's own messages once:
# without a handler, Python's last-resort handler would print each record too.
logging.getLogger("equitylake.cli").addHandler(logging.NullHandler())


# -- translation ---------------------------------------------------------------------

_translate_help: Callable[[str | None], str | None] = lambda text: text  # noqa: E731
_translate_text: Callable[[str], str] = lambda text: text  # noqa: E731


def use_translation(
    *, help: Callable[[str | None], str | None], text: Callable[[str], str]
) -> None:
    """Read help through *help* and the skeleton's own words through *text*."""
    global _translate_help, _translate_text
    _translate_help = help
    _translate_text = text


def _(text: str) -> str:
    return _translate_text(text)


class TranslatedText:
    """An attribute that stores help text as written and reads it translated.

    Click assigns ``help``, ``short_help`` and ``epilog`` in its constructors
    and reads them while rendering; translating on every read uses the
    language in force when help is shown.
    """

    def __set_name__(self, owner: type, name: str) -> None:
        self.name = name

    def __get__(self, obj: object, objtype: type | None = None):
        if obj is None:
            return self
        return _translate_help(obj.__dict__.get(self.name))

    def __set__(self, obj: object, value: str | None) -> None:
        obj.__dict__[self.name] = value


@cache
def _translated_param_class(cls: type[click.Parameter]) -> type[click.Parameter]:
    return type(cls.__name__, (cls,), {"help": TranslatedText(), "__module__": cls.__module__})


def _translated_param(param: click.Parameter) -> click.Parameter:
    """Make an option's help translate when read, whatever class built it."""
    if "help" in param.__dict__ and not isinstance(
        type(param).__dict__.get("help"), TranslatedText
    ):
        param.__class__ = _translated_param_class(type(param))
    return param


class TranslatedHelp:
    """Render command help, option help and click's help chrome translated."""

    help = TranslatedText()
    short_help = TranslatedText()
    epilog = TranslatedText()

    def get_params(self, ctx: click.Context) -> list[click.Parameter]:
        return [_translated_param(param) for param in super().get_params(ctx)]  # type: ignore[misc]

    def format_usage(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        pieces = self.collect_usage_pieces(ctx)  # type: ignore[attr-defined]
        formatter.write_usage(ctx.command_path, " ".join(pieces), prefix=_("Usage: "))

    def format_options(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        records = [
            record for param in self.get_params(ctx) if (record := param.get_help_record(ctx))
        ]
        if records:
            with formatter.section(_("Options")):
                formatter.write_dl(records)
        if isinstance(self, click.Group):
            self.format_commands(ctx, formatter)


class LocalizedHelpOption:
    """Give ``-h/--help`` a translatable description on every command and group."""

    def get_help_option(self, ctx: click.Context):
        option = super().get_help_option(ctx)  # type: ignore[misc]
        if option is not None:
            option.help = "Show this message and exit."
        return option


# -- renamed commands ------------------------------------------------------------------


def moved_hints(mapping: Mapping[str, str], base: type[click.Group] = click.Group) -> type:
    """A group class that answers an old command name with its new one."""

    class _Moved(base):  # type: ignore[valid-type, misc]
        def resolve_command(self, ctx: click.Context, args: list[str]):
            name = args[0] if args else ""
            if name in mapping and self.get_command(ctx, name) is None:
                ctx.fail(
                    _("`{command_path} {name}` has been renamed; use `{value}` instead.").format(
                        command_path=ctx.command_path, name=name, value=mapping[name]
                    )
                )
            return super().resolve_command(ctx, args)

    return _Moved


# -- the group -------------------------------------------------------------------------


class MarketCommand(LocalizedHelpOption, TranslatedHelp, click.Command):
    """The class every leaf command is built with."""

    #: Commands that must run outside :meth:`scope` (they own their output).
    unscoped: frozenset[str] = frozenset()

    def scope(self, ctx: click.Context) -> contextlib.AbstractContextManager:
        """What the command runs inside (a market's progress scope); nothing by default."""
        return contextlib.nullcontext()

    def invoke(self, ctx: click.Context):
        if self.name in self.unscoped:
            return super().invoke(ctx)
        with self.scope(ctx):
            return super().invoke(ctx)


class MarketGroup(LocalizedHelpOption, TranslatedHelp, click.Group):
    """A market's root group: sections, renamed commands, and one record per failure.

    Nested groups get the same behaviour (``group_class = type``), so the
    command named in a failure record is the one that failed (``run daily``).
    Usage errors are the caller's and logged as warnings; a non-zero exit is
    not a failure (``status`` exits 1 on a stale dataset) and is not logged.
    """

    group_class = type
    command_class = MarketCommand

    #: Section title -> command names, for the top level's ``--help``.
    sections: Sequence[tuple[str, tuple[str, ...]]] = STANDARD_SECTIONS
    leftover_section: str = LEFTOVER_SECTION
    #: Old name -> what to type now.
    moved: Mapping[str, str] = {}
    #: Where failure records go.
    logger: logging.Logger = logging.getLogger("equitylake.cli")
    #: Commands that set up their own logging (a server, a JSON-RPC speaker).
    owns_logging: frozenset[str] = frozenset()
    #: The market's exceptions that are the lake's state, not a bug.
    expected: tuple[type[BaseException], ...] = ()

    # -- hooks a market overrides ------------------------------------------------

    def wire_logging(self, ctx: click.Context) -> None:
        """Set up the process's logging for a command (not for ``owns_logging`` ones)."""

    def begin(self, ctx: click.Context) -> None:
        """Before the root group runs a command."""

    def end(self, ctx: click.Context, seconds: float, error: BaseException | None) -> None:
        """After the root group ran a command, however it ended."""

    def interrupt_hint(self, command: str) -> str | None:
        """What to tell someone who pressed Ctrl-C in *command* (``run daily``)."""
        return None

    def expected_failure(self, exc: Exception) -> str | None:
        """The message of a failure that is the lake's state; None for a defect."""
        from equitylake_core.extensions import ExtensionUnavailableError
        from equitylake_core.lock import LockTimeout
        from equitylake_core.records import LakeMigrationRequired
        from equitylake_core.runs import RunLockError

        known = (
            RunLockError,
            LakeMigrationRequired,
            ExtensionUnavailableError,
            LockTimeout,
            *self.expected,
        )
        return str(exc) if isinstance(exc, known) else None

    # -- renamed commands -------------------------------------------------------

    def resolve_command(self, ctx: click.Context, args: list[str]):
        name = args[0] if args else ""
        if name in self.moved and self.get_command(ctx, name) is None:
            ctx.fail(
                _("`{command_path} {name}` has been renamed; use `{value}` instead.").format(
                    command_path=ctx.command_path, name=name, value=self.moved[name]
                )
            )
        return super().resolve_command(ctx, args)

    # -- failure records ---------------------------------------------------------

    @staticmethod
    def _failed_command(ctx: click.Context) -> str:
        """The command that failed, e.g. ``run daily``.

        By the time this group sees the exception click has popped the child's
        context, so the path is this group's own chain plus the child.
        """
        parts: list[str] = []
        node: click.Context | None = ctx
        while node is not None and node.parent is not None:
            parts.append(node.info_name or "")
            node = node.parent
        parts.reverse()
        if ctx.invoked_subcommand:
            parts.append(ctx.invoked_subcommand)
        return " ".join(p for p in parts if p) or (ctx.find_root().info_name or "")

    def _already_logged(self, ctx: click.Context) -> bool:
        """One record per failure, written by the innermost group that saw it."""
        meta = ctx.find_root().meta
        if meta.get("equitylake.failure_logged"):
            return True
        meta["equitylake.failure_logged"] = True
        return False

    def make_context(self, info_name, args, parent=None, **extra):
        """Also record a failure in this group's own options (``--bogus``)."""
        try:
            return super().make_context(info_name, args, parent=parent, **extra)
        except click.UsageError as exc:
            if not extra.get("resilient_parsing"):
                self.logger.warning(
                    "%s: %s", info_name or self.name, exc.format_message(), extra=ECHOED_BY_CLICK
                )
            raise

    def invoke(self, ctx: click.Context):
        root = ctx.parent is None
        if root:
            # A lake read or write opens a file per partition; launchd and many
            # shells start a process at 256 open files, which a large table exceeds.
            raise_open_file_limit()
            self.begin(ctx)
        started = time.monotonic()
        if root and ctx.invoked_subcommand not in self.owns_logging:
            self.wire_logging(ctx)
        try:
            return super().invoke(ctx)
        except click.UsageError as exc:
            if not self._already_logged(ctx):
                self.logger.warning(
                    "%s: %s", self._failed_command(ctx), exc.format_message(), extra=ECHOED_BY_CLICK
                )
            raise
        except click.ClickException as exc:
            if not self._already_logged(ctx):
                self.logger.error(
                    "%s: %s", self._failed_command(ctx), exc.format_message(), extra=ECHOED_BY_CLICK
                )
            raise
        except click.Abort:
            if not self._already_logged(ctx):
                self.logger.warning("%s: aborted", self._failed_command(ctx))
            raise
        except KeyboardInterrupt:
            if not self._already_logged(ctx):
                command = self._failed_command(ctx)
                self.logger.warning("%s: interrupted", command, extra=ECHOED_BY_CLICK)
                hint = self.interrupt_hint(command)
                if hint:
                    click.echo(hint, err=True)
            raise
        except click.exceptions.Exit:
            # `--help` and `--version` leave this way (a RuntimeError): not a failure.
            raise
        except Exception as exc:
            message = self.expected_failure(exc)
            if message is not None:
                if not self._already_logged(ctx):
                    self.logger.error(
                        "%s: %s", self._failed_command(ctx), message, extra=ECHOED_BY_CLICK
                    )
                raise click.ClickException(message) from exc
            if not self._already_logged(ctx):
                self.logger.exception("%s: unhandled error", self._failed_command(ctx))
            raise
        finally:
            if root:
                self.end(ctx, time.monotonic() - started, sys.exc_info()[1])

    # -- sectioned help ----------------------------------------------------------

    def format_commands(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        if ctx.parent is not None:
            # Sections describe the top level; a subgroup lists its own commands.
            super().format_commands(ctx, formatter)
            return
        listed = self.list_commands(ctx)
        remaining = set(listed)
        sections: list[tuple[str, list[tuple[str, str]]]] = []
        for title, names in self.sections:
            rows: list[tuple[str, str]] = []
            for name in names:
                if name not in remaining:
                    continue
                remaining.discard(name)
                command = self.get_command(ctx, name)
                if command is None or command.hidden:
                    continue
                rows.append((name, command.get_short_help_str(limit=68)))
            if rows:
                sections.append((title, rows))
        # Never drop a command nobody assigned a section.
        leftovers: list[tuple[str, str]] = []
        for name in listed:
            if name not in remaining:
                continue
            command = self.get_command(ctx, name)
            if command is None or command.hidden:
                continue
            leftovers.append((name, command.get_short_help_str(limit=68)))
        if leftovers:
            sections.append((self.leftover_section, leftovers))
        for title, rows in sections:
            with formatter.section(_(title)):
                formatter.write_dl(rows)


def missing(group: click.Group, standard: Sequence[str] = STANDARD_COMMANDS) -> list[str]:
    """The standard command names *group* does not offer yet."""
    with click.Context(group) as ctx:
        have = set(group.list_commands(ctx))
    return [name for name in standard if name not in have]


def run(group: click.Command, argv: Sequence[str] | None = None, **extra: Any) -> int:
    """Run *group* on *argv* as a program does, and return its exit code.

    Errors are printed as click prints them, Ctrl-C as ``Aborted!`` (exit 1);
    a command's return value, when an int, is the exit code.
    """
    extra.setdefault("prog_name", group.name)
    try:
        result = group.main(
            args=list(argv) if argv is not None else None, standalone_mode=False, **extra
        )
    except click.exceptions.Exit as exc:
        return exc.exit_code
    except click.ClickException as exc:
        exc.show()
        return exc.exit_code
    except click.Abort:
        click.echo("Aborted!", err=True)
        return 1
    return result if isinstance(result, int) else 0


# --- the public surface a market pins ------------------------------------------


def _params(path: str, command: click.Command) -> list[str]:
    lines = []
    for param in command.params:
        if getattr(param, "hidden", False):
            continue
        if isinstance(param, click.Option):
            lines.append(f"{path} {' / '.join(sorted(param.opts + param.secondary_opts))}")
        else:
            lines.append(f"{path} <{param.name}>")
    return lines


def public_surface(cli: click.Command, prog: str, modules: Sequence[str] = ()) -> list[str]:
    """What a market promises not to change without notice, one line per item, sorted.

    Every command a user can type (hidden ones left out) with each of its
    options and arguments, and each name the *modules* list in ``__all__``. A
    market keeps the list in a file and a test compares it, so adding or
    removing any of it is a deliberate change with a changelog entry.
    """
    import importlib

    lines: list[str] = []

    def walk(path: str, command: click.Command, ctx: click.Context) -> None:
        lines.append(path)
        lines.extend(_params(path, command))
        if isinstance(command, click.Group):
            for name in command.list_commands(ctx):
                child = command.get_command(ctx, name)
                if child is None or child.hidden:
                    continue
                walk(f"{path} {name}", child, click.Context(child, parent=ctx, info_name=name))

    walk(prog, cli, click.Context(cli, info_name=prog))
    for module_name in modules:
        module = importlib.import_module(module_name)
        lines.extend(f"{module_name}.{name}" for name in getattr(module, "__all__", ()))
    return sorted(lines)
