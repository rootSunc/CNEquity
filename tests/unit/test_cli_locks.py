"""`cne locks` lists what the kernel says is held."""

from __future__ import annotations

import json

from click.testing import CliRunner

from cnequity.cli.main import cli
from equitylake_core.lock import LockLevel, exclusive_lock


def test_cne_locks_lists_a_held_run_lock(config, tmp_path):
    root = config.data_root
    lock = config.meta_root / "locks" / "run-1.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    (root / "lake").mkdir(parents=True, exist_ok=True)
    (root / "lake" / "maintenance.lock").touch()
    with exclusive_lock(lock, record_holder=True, level=LockLevel.DATA):
        out = CliRunner().invoke(cli, ["locks", "--json", "--config", str(tmp_path / "test.toml")])
        text = CliRunner().invoke(cli, ["locks", "--config", str(tmp_path / "test.toml")])
    assert out.exit_code == 0, out.output
    [row] = json.loads(out.output)
    assert row["path"] == "meta/locks/run-1.lock"
    assert "holder:" in text.output

    free = CliRunner().invoke(cli, ["locks", "--config", str(tmp_path / "test.toml")])
    assert free.exit_code == 0
    assert "No locks are held." in free.output
