"""`cne sync` sends each request to the path that owns it, and only there."""

from __future__ import annotations

from datetime import date

import pytest
from click.testing import CliRunner

from cnequity.cli.main import cli
from cnequity.config.bootstrap import path_for_toml


@pytest.fixture
def calls(monkeypatch, tmp_path):
    """Record what each path was asked, instead of running it."""
    from cnequity.cli import backfill_cmds, run_cmds, setup_cmds

    seen: list[tuple[str, dict]] = []
    monkeypatch.setattr(run_cmds.run_daily, "callback", lambda **kw: seen.append(("daily", kw)))
    monkeypatch.setattr(setup_cmds.init, "callback", lambda **kw: seen.append(("init", kw)))
    monkeypatch.setattr(
        backfill_cmds,
        "run_backfill",
        lambda config_path, request: seen.append(("backfill", {"request": request})),
    )
    monkeypatch.setattr("cnequity.ops.preflight.incomplete_init", lambda cfg: None)
    config = tmp_path / "c.toml"
    config.write_text(f'[data]\nroot = "{path_for_toml(tmp_path / "data")}"\n', encoding="utf-8")
    seen.append(("config", {"path": str(config)}))
    return seen


def _run(calls, *args):
    config = calls.pop(0)[1]["path"]
    result = CliRunner().invoke(cli, ["sync", "--config", config, *args])
    return result


def test_bare_sync_is_the_days_update(calls):
    result = _run(calls)
    assert result.exit_code == 0, result.output
    ((name, kw),) = calls
    assert name == "daily"
    assert kw["stale_only"] is False and kw["pack_names"] == () and kw["no_events"] is False


def test_bare_sync_resumes_an_init_whose_process_is_gone_first(calls, monkeypatch):
    monkeypatch.setattr(
        "cnequity.ops.preflight.incomplete_init",
        lambda cfg: {"run_id": "r7", "status": "failed", "running": False},
    )
    result = _run(calls, "--quiet")
    assert result.exit_code == 0, result.output
    assert [name for name, _ in calls] == ["init", "daily"]
    assert calls[0][1]["resume"] is True and calls[0][1]["resume_run_id"] == "r7"
    assert calls[0][1]["profile"] == "quick"  # init's own default, not None


def test_a_running_init_is_left_to_its_lock(calls, monkeypatch):
    monkeypatch.setattr(
        "cnequity.ops.preflight.incomplete_init",
        lambda cfg: {"run_id": "r7", "status": "running", "running": True},
    )
    assert _run(calls).exit_code == 0
    assert [name for name, _ in calls] == ["daily"]


def test_bare_plan_prints_the_daily_update_and_fetches_nothing(calls):
    result = _run(calls, "--plan")
    assert result.exit_code == 0, result.output
    assert calls == []
    assert "daily" in result.output.lower() or "日更" in result.output or "Daily" in result.output


def test_dataset_plan_prints_the_catch_up_and_fetches_nothing(calls):
    result = _run(calls, "--datasets", "daily_bars", "--plan")
    assert result.exit_code == 0, result.output
    assert calls == []
    assert "daily_bars" in result.output


def test_window_plan_asks_backfill_to_plan_only(calls):
    result = _run(calls, "--datasets", "daily_bars", "--start", "2024-01-02", "--plan")
    assert result.exit_code == 0, result.output
    ((name, kw),) = calls
    assert name == "backfill"
    assert kw["request"].plan is True
    assert kw["request"].dataset == "daily_bars"


def test_datasets_alone_catch_those_datasets_up(calls):
    result = _run(calls, "--datasets", "daily_bars,margin_trading")
    assert result.exit_code == 0, result.output
    ((name, kw),) = calls
    assert name == "daily"
    assert kw["stale_only"] is True
    assert kw["stale_datasets"] == "daily_bars,margin_trading"


def test_a_window_fills_each_dataset_like_backfill(calls):
    result = _run(
        calls,
        "--datasets",
        "daily_bars,trading_status",
        "--start",
        "2024-01-02",
        "--end",
        "2024-01-31",
        "--symbols",
        "600519.sh",
    )
    assert result.exit_code == 0, result.output
    requests = {kw["request"].dataset: kw["request"] for name, kw in calls}
    # A scope: inputs first (halts are read to plan daily bars).
    assert list(requests) == ["trading_status", "daily_bars"]
    bars = requests["daily_bars"]
    assert bars.start == date(2024, 1, 2) and bars.end == date(2024, 1, 31)
    assert bars.symbols == ("600519.SH",)


def test_a_failed_dataset_skips_only_what_is_built_from_it(calls, monkeypatch):
    from cnequity.cli import backfill_cmds

    asked: list[str] = []

    def fill(config_path, request):
        asked.append(request.dataset)
        if request.dataset == "daily_bars":
            raise SystemExit(1)

    monkeypatch.setattr(backfill_cmds, "run_backfill", fill)
    result = _run(
        calls,
        "--datasets",
        "adj_factors,daily_bars,margin_trading",
        "--start",
        "2024-01-02",
        "--end",
        "2024-01-31",
    )
    assert result.exit_code == 1
    assert "daily_bars" in asked and "margin_trading" in asked
    assert "adj_factors" not in asked
    assert "adj_factors" in result.output


def test_a_refetch_fills_each_dataset_as_asked(calls):
    result = _run(
        calls, "--datasets", "daily_bars,trading_status", "--start", "2024-01-02", "--refetch"
    )
    assert result.exit_code == 0, result.output
    assert [kw["request"].dataset for name, kw in calls] == ["daily_bars", "trading_status"]


def test_outstanding_is_a_window_too(calls):
    assert _run(calls, "--datasets", "daily_bars", "--outstanding").exit_code == 0
    assert calls[0][1]["request"].outstanding is True


@pytest.mark.parametrize(
    "args",
    [["--start", "2024-01-02"], ["--datasets", "daily_bars", "--refetch", "--group", "core"]],
)
def test_a_window_refuses_what_it_cannot_honour(calls, args):
    result = _run(calls, *args)
    assert result.exit_code == 2
    assert calls == []


def test_older_commands_point_at_sync_only_when_typed(monkeypatch, tmp_path):
    from cnequity.cli import backfill_cmds

    monkeypatch.setattr(backfill_cmds, "run_backfill", lambda config_path, request: None)
    config = tmp_path / "c.toml"
    config.write_text(f'[data]\nroot = "{path_for_toml(tmp_path / "data")}"\n', encoding="utf-8")
    typed = CliRunner().invoke(cli, ["backfill", "daily_bars", "--config", str(config)])
    assert "cne sync --datasets daily_bars" in typed.stderr
    via_sync = CliRunner().invoke(
        cli, ["sync", "--datasets", "daily_bars", "--outstanding", "--config", str(config)]
    )
    assert "cne sync" not in via_sync.stderr
