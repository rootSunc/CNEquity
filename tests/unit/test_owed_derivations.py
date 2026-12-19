"""A backfill killed during its downstream derivation leaves the scope for the next command."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import date

import pytest
from click.testing import CliRunner
from test_lineage import _config, _months, _stub_daily_bars_backfill

from cnequity.cli.main import cli
from cnequity.config import load_config
from cnequity.derive import owed

SPAN = (date(2024, 1, 1), date(2024, 3, 1), date(2024, 6, 28))


def test_a_finished_derivation_leaves_no_record(config):
    with owed.owe(config, "daily_bars", ["600001.SH"], [SPAN]) as debt:
        assert [d.symbols for d in owed.pending(config)] == [["600001.SH"]]
        # Its owner is working on it: nobody else takes it.
        assert owed.abandoned(config) == []
        debt.settled = True
    assert owed.pending(config) == []
    assert list(owed.directory(config).iterdir()) == []


def test_an_interrupted_derivation_stays_owed_with_its_scope(config):
    with pytest.raises(KeyboardInterrupt):
        with owed.owe(config, "daily_bars", ["600002.SH", "600001.SH"], [SPAN]):
            raise KeyboardInterrupt
    [debt] = owed.abandoned(config)
    assert debt.kind == "daily_bars"
    assert debt.symbols == ["600001.SH", "600002.SH"]
    assert debt.spans == [SPAN]
    with owed.claim(debt) as taken:
        assert taken is not None
        taken.settled = True
    assert owed.pending(config) == []


def test_a_claimed_record_is_not_taken_twice(config):
    with pytest.raises(RuntimeError):
        with owed.owe(config, "corporate_actions", ["600001.SH"]):
            raise RuntimeError("killed")
    [debt] = owed.abandoned(config)
    with owed.claim(debt) as first:
        assert first is not None
        assert owed.abandoned(config) == []
        with owed.claim(debt) as second:
            assert second is None
    # Not settled: still owed for the next command.
    assert [d.kind for d in owed.abandoned(config)] == ["corporate_actions"]


def test_a_record_whose_owner_was_killed_is_abandoned(config, tmp_path):
    script = (
        "import os, sys; from cnequity.config import load_config; from cnequity.derive import owed\n"
        "cfg = load_config(sys.argv[1])\n"
        "with owed.owe(cfg, 'daily_bars', ['600001.SH'], []):\n"
        "    print('owing', flush=True); os.kill(os.getpid(), 9)\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", script, str(config.config_path)], capture_output=True, text=True
    )
    assert "owing" in done.stdout
    assert [d.symbols for d in owed.abandoned(config)] == [["600001.SH"]]


@pytest.mark.usefixtures("chinese_output")
def test_the_rerun_of_a_killed_backfill_finishes_the_derivation(tmp_path, monkeypatch):
    path = _config(tmp_path)
    after = _months([("600000.SH", date(2024, 1, 1), 1), ("600001.SH", date(2024, 1, 1), 7)])
    _, _, suspensions = _stub_daily_bars_backfill(
        monkeypatch, after=after, suspend=KeyboardInterrupt()
    )
    killed = CliRunner().invoke(cli, ["backfill", "daily_bars", "--config", path])
    assert killed.exit_code != 0
    cfg = load_config(path)
    assert [d.symbols for d in owed.abandoned(cfg)] == [["600001.SH"]]

    # The rerun fetches nothing new, so its own fingerprints show no change.
    same = _months([("600000.SH", date(2024, 1, 1), 1), ("600001.SH", date(2024, 1, 1), 2)])
    _, derive_calls, suspensions = _stub_daily_bars_backfill(monkeypatch, after=same)
    rerun = CliRunner().invoke(cli, ["backfill", "daily_bars", "--config", path])

    assert rerun.exit_code == 0, rerun.output
    assert derive_calls == [{"realign_symbols": ["600001.SH"]}]
    assert len(suspensions) == 1
    payload = json.loads(rerun.stdout[rerun.stdout.index("{") :])
    assert payload["owed_derivations"][0]["settled"] is True
    assert owed.pending(cfg) == []


def test_a_derive_that_raises_stays_owed(tmp_path, monkeypatch):
    path = _config(tmp_path)
    after = _months([("600000.SH", date(2024, 1, 1), 5), ("600001.SH", date(2024, 1, 1), 2)])
    _stub_daily_bars_backfill(monkeypatch, after=after, suspend=RuntimeError("bars unreadable"))
    CliRunner().invoke(cli, ["backfill", "daily_bars", "--config", path])
    cfg = load_config(path)
    assert [d.symbols for d in owed.abandoned(cfg)] == [["600000.SH"]]

    from cnequity.cli.backfill_cmds import settle_owed_derivations

    _stub_daily_bars_backfill(monkeypatch, after=after)
    [outcome] = settle_owed_derivations(cfg)
    assert outcome["settled"] is True
    assert owed.pending(cfg) == []
