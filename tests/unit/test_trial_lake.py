"""A demo or sample lake: what its page offers, and the commands printed for it."""

import shlex
from types import SimpleNamespace

import pytest
from click.testing import CliRunner

from cnequity.cli import _shared
from cnequity.cli.main import cli
from cnequity.cli.maintain_cmds import _exit_if_derive_degraded, _partial_inputs_message
from cnequity.config import load_config
from cnequity.ops.catalog import describe
from cnequity.ops.preflight import schedule_view


@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    root = tmp_path_factory.mktemp("my lakes")
    config = root / "configs" / "sample.toml"
    result = CliRunner().invoke(
        cli,
        [
            "init",
            "--profile",
            "sample",
            "--data-root",
            str(root / "sample"),
            "--config-out",
            str(config),
        ],
    )
    assert result.exit_code == 0, result.output
    return config, result.output


def test_the_page_does_not_offer_a_daily_update_the_command_refuses(sample):
    config = load_config(sample[0])
    cards = {card["id"]: card for card in describe(config, setup=False)}
    for op in ("daily.full", "daily.group", "daily.stale"):
        assert not cards[op]["available"]
        assert "cne init" in cards[op]["unavailable_reason_en"]
    assert cards["backfill.run"]["available"]
    view = schedule_view(config)
    assert view["daily_off"] and view["daily_pending"] is None


def test_the_printed_mcp_command_survives_a_space_in_the_path(sample, monkeypatch):
    config, output = sample
    line = next(line for line in output.splitlines() if "claude mcp add" in line)
    monkeypatch.setattr(_shared.sys, "platform", "win32")
    assert _shared.shell_path(r"C:\Users\Li Lei\c.toml") == r'"C:\Users\Li Lei\c.toml"'
    monkeypatch.undo()
    if _shared.sys.platform != "win32":
        assert shlex.split(line)[-1] == str(config.resolve())


def test_a_derive_from_incomplete_inputs_says_which(capsys):
    inputs = {
        "daily_bars": {"coverage_status": "unknown"},
        "corporate_actions": {"coverage_status": "partial"},
    }
    message = _partial_inputs_message("adj_factors", inputs)
    assert "corporate_actions" in message and "daily_bars" not in message
    with pytest.raises(SystemExit):
        _exit_if_derive_degraded({"status": "degraded", "error_message": message})
    assert "corporate_actions" in capsys.readouterr().err


def test_sync_refuses_a_window_that_ends_before_it_starts(sample):
    window = ["--start", "2024-06-20", "--end", "2024-06-01"]
    result = CliRunner().invoke(
        cli, ["sync", "--config", str(sample[0]), "--datasets", "daily_bars", *window]
    )
    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit), result.exception
    assert "--start" in result.output


def test_a_trial_lake_given_a_schedule_is_a_lake_like_any_other():
    from cnequity.config.trial import refuses_daily_update

    assert refuses_daily_update(SimpleNamespace(lake_profile="demo"))
    assert not refuses_daily_update(SimpleNamespace(lake_profile="demo", schedule_groups={"a": 1}))
    assert not refuses_daily_update(SimpleNamespace(lake_profile=None))
