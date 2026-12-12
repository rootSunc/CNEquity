"""The command-line skeleton (`equitylake_core.app.cli`) with a toy market."""

from __future__ import annotations

import logging
import sys

import click
import pytest

from equitylake_core.app import cli as core
from equitylake_core.runs import RunLockError


class ToyGroup(core.MarketGroup):
    moved = {"refresh": "toy update"}
    logger = logging.getLogger("toy.cli")

    def interrupt_hint(self, command):
        return f"stopped {command}; run it again" if command == "status" else None


@click.group(cls=ToyGroup, context_settings=core.CONTEXT_SETTINGS)
def toy():
    """A toy market."""


@toy.command()
def update():
    """Bring every dataset up to date."""
    click.echo("updated")


@toy.command()
@click.option("--fail", type=click.Choice(["lock", "bug", "interrupt", "usage"]))
def status(fail):
    """What each dataset holds."""
    if fail == "lock":
        raise RunLockError("update is running")
    if fail == "bug":
        raise ZeroDivisionError("oops")
    if fail == "interrupt":
        raise KeyboardInterrupt
    if fail == "usage":
        raise click.UsageError("bad")
    return 3


@toy.command()
def extra():
    """A market command no section lists."""


def test_help_is_sectioned_and_nothing_is_hidden(capsys):
    assert core.run(toy, ["--help"]) == 0
    out = capsys.readouterr().out
    assert out.index("Run the pipeline:") < out.index("update") < out.index("Check the lake:")
    assert "Other:\n  extra" in out


def test_names_are_case_insensitive_and_a_rename_names_the_new_spelling(capsys):
    assert core.run(toy, ["UPDATE"]) == 0
    assert capsys.readouterr().out == "updated\n"
    assert core.run(toy, ["refresh"]) == 2
    assert "`toy refresh` has been renamed; use `toy update` instead." in capsys.readouterr().err


def test_a_return_value_is_the_exit_code():
    assert core.run(toy, ["status"]) == 3


def test_the_lakes_state_is_one_record_without_a_traceback(capsys, caplog):
    caplog.set_level(logging.WARNING, "toy.cli")
    assert core.run(toy, ["status", "--fail", "lock"]) == 1
    assert "Error: update is running" in capsys.readouterr().err
    (record,) = caplog.records
    assert record.getMessage() == "status: update is running" and record.exc_info is None
    assert record.echoed_by_click


def test_a_defect_is_recorded_with_its_traceback(caplog):
    caplog.set_level(logging.WARNING, "toy.cli")
    with pytest.raises(ZeroDivisionError):
        core.run(toy, ["status", "--fail", "bug"])
    (record,) = caplog.records
    assert record.getMessage() == "status: unhandled error" and record.exc_info


def test_ctrl_c_gets_the_markets_hint(capsys, caplog):
    caplog.set_level(logging.WARNING, "toy.cli")
    assert core.run(toy, ["status", "--fail", "interrupt"]) == 1
    assert [r.getMessage() for r in caplog.records] == ["status: interrupted"]
    # Click adds a blank line before it turns Ctrl-C into an abort.
    assert capsys.readouterr().err == "stopped status; run it again\n\nAborted!\n"


def test_usage_errors_are_warnings(caplog):
    caplog.set_level(logging.WARNING, "toy.cli")
    assert core.run(toy, ["status", "--fail", "usage"]) == 2
    assert core.run(toy, ["--bogus"]) == 2
    assert [r.levelno for r in caplog.records] == [logging.WARNING, logging.WARNING]


def test_missing_lists_the_standard_commands_a_market_lacks():
    assert core.missing(toy) == [
        name for name in core.STANDARD_COMMANDS if name not in {"update", "status"}
    ]


def test_a_translation_reads_help_and_chrome_when_shown(capsys):
    installed = (core._translate_help, core._translate_text)  # a market's, if loaded
    shout = lambda text: text.upper() if text else text  # noqa: E731
    core.use_translation(help=shout, text=shout)
    try:
        core.run(toy, ["--help"])
        out = capsys.readouterr().out
        assert "USAGE: " in out and "RUN THE PIPELINE:" in out and "A TOY MARKET." in out
        assert "SHOW THIS MESSAGE AND EXIT." in out
    finally:
        core.use_translation(help=installed[0], text=installed[1])


@pytest.mark.skipif(sys.platform == "win32", reason="no RLIMIT_NOFILE on Windows")
def test_a_command_starts_with_the_open_file_limit_raised():
    """A scheduled run starts at launchd's 256 open files; a large table needs more."""
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (256, hard))
    try:
        assert toy.main(["update"], standalone_mode=False) is None
        assert resource.getrlimit(resource.RLIMIT_NOFILE)[0] > 256
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


def test_the_public_surface_lists_commands_options_and_names():
    found = core.public_surface(toy, "toy", ["equitylake_core.app.cli"])
    assert "toy update" in found and "toy status --fail" in found
    assert "equitylake_core.app.cli.public_surface" in found
    assert found == sorted(found)
