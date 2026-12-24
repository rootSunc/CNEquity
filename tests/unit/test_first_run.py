"""The first minutes with an install: a trial lake opens without --config, and clients get a pasteable config."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from click.testing import CliRunner

from cnequity.cli import consume_cmds
from cnequity.cli._root import SECTIONS
from cnequity.cli.main import cli
from cnequity.query.reader import ReaderError, resolve_config
from cnequity.serve.lake import LakeView
from cnequity.serve.storage import StorageMaintenance


@pytest.fixture
def newcomer(tmp_path, monkeypatch):
    """No config anywhere, and an empty working directory."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.setenv("APPDATA", str(tmp_path / "xdg"))
    monkeypatch.delenv("CNE_CONFIG", raising=False)
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    return work


@pytest.fixture
def sample(newcomer):
    result = CliRunner().invoke(cli, ["init", "--profile", "sample", "--days", "3"])
    assert result.exit_code == 0, result.output
    assert "cne serve " in result.output
    assert "cne query --sql" in result.output
    return newcomer


def test_reads_open_the_sample_lake_and_say_so(sample):
    result = CliRunner().invoke(cli, ["query", "--sql", "SELECT DISTINCT source FROM daily_bars"])
    assert result.exit_code == 0, result.output
    assert "mock" in result.stdout
    assert "Using the sample lake (configs/cnequity.sample.toml)" in result.stderr
    assert "Using the sample lake" not in result.stdout


def test_exporting_an_absent_dataset_says_how_to_fetch_it(sample):
    config = "configs/cnequity.sample.toml"
    argv = ["storage", "export", "trading_status", "--config", config, "--out", "out"]
    result = CliRunner().invoke(cli, argv)
    assert result.exit_code == 1
    assert "This lake has no trading_status data yet" in result.output
    assert f"cne backfill trading_status --config {config}" in result.output
    assert "cne upgrade" not in result.output


def test_doctor_checks_the_trial_lake(sample):
    result = CliRunner().invoke(cli, ["doctor"])
    assert "Using the sample lake (configs/cnequity.sample.toml)" in result.stderr
    assert "No config loaded" not in result.output


def test_a_real_config_always_wins_over_a_trial_one(sample, tmp_path):
    user = tmp_path / "xdg" / "cnequity" / "config.toml"
    user.parent.mkdir(parents=True)
    user.write_text(f'[data]\nroot = "{(tmp_path / "real").as_posix()}"\n', encoding="utf-8")
    result = CliRunner().invoke(cli, ["query", "--sql", "SELECT 1 FROM daily_bars"])
    assert "Using the sample lake" not in result.output
    assert result.exit_code != 0


@pytest.mark.parametrize(
    "argv", [["sync"], ["derive", "adj_factors"], ["mcp"], ["storage", "usage"]]
)
def test_everything_else_still_asks_for_the_config(sample, argv):
    result = CliRunner().invoke(cli, argv)
    assert result.exit_code != 0
    assert "add `--config configs/cnequity.sample.toml`" in result.output


def test_python_names_the_trial_lake_without_opening_it(sample):
    with pytest.raises(ReaderError, match="A sample lake is here"):
        resolve_config()


@pytest.mark.parametrize("client", consume_cmds.MCP_CLIENTS)
def test_print_config_is_pasteable(sample, client):
    result = CliRunner().invoke(cli, ["mcp", "--print-config", client])
    assert result.exit_code == 0, result.output
    config = str((sample / "configs" / "cnequity.sample.toml").resolve())
    if client in ("claude-code", "codex"):
        program = client.split("-")[0]
        assert result.stdout.startswith(f"{program} mcp add cnequity -- ")
        assert config in result.stdout
        return
    servers = json.loads(result.stdout)["servers" if client == "vscode" else "mcpServers"]
    server = servers["cnequity"]
    assert Path(server["command"]).is_absolute()
    assert server["args"][-3:] == ["mcp", "--config", config]


def test_print_config_rejects_http(sample):
    result = CliRunner().invoke(cli, ["mcp", "--print-config", "cursor", "--http"])
    assert result.exit_code == 2


def test_a_browser_opens_only_for_someone_at_this_machine(monkeypatch):
    for name in ("CI", "SSH_CONNECTION", "SSH_TTY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True, raising=False)
    assert consume_cmds._can_open_browser()
    monkeypatch.setenv("SSH_CONNECTION", "10.0.0.1 22")
    assert not consume_cmds._can_open_browser()
    monkeypatch.delenv("SSH_CONNECTION")
    monkeypatch.setattr(sys.stdout, "isatty", lambda: False, raising=False)
    assert not consume_cmds._can_open_browser()


@pytest.mark.parametrize(("flag", "opened"), [("--open", 1), ("--no-open", 0), (None, 0)])
def test_serve_opens_the_sample_lake(sample, monkeypatch, flag, opened):
    urls: list[str] = []
    states: list[bool] = []
    # No server runs here, so nothing would end the threads that warm its pages.
    monkeypatch.setattr(LakeView, "start_watcher", lambda _view: None)
    monkeypatch.setattr(StorageMaintenance, "warm", lambda _maintenance: None)
    monkeypatch.setattr(consume_cmds, "_open_browser", urls.append)
    monkeypatch.setattr(
        consume_cmds, "_run_server", lambda app, *_a, **_k: states.append(app.state.setup)
    )
    result = CliRunner().invoke(cli, ["serve", "--port", "0", *([flag] if flag else [])])
    assert result.exit_code == 0, result.output
    assert states == [False]
    assert len(urls) == opened


def test_the_command_overview_is_never_cut_off():
    import click

    with click.Context(cli) as ctx:
        for _title, names in SECTIONS:
            for name in names:
                command = cli.get_command(ctx, name)
                assert command is not None
                assert not command.get_short_help_str(limit=68).endswith("..."), name


@pytest.mark.usefixtures("chinese_output")
@pytest.mark.parametrize("group", ["config", "storage", "delisted", "ths-official"])
def test_groups_with_their_own_class_are_translated(group):
    result = CliRunner().invoke(cli, [group, "--help"])
    assert "用法" in result.output
