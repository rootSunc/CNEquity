"""Holds (`equitylake_core.holds`): names, entries, last days, and the file they live in."""

from __future__ import annotations

import json
from datetime import date, timedelta

import pytest

from equitylake_core.holds import (
    HoldStore,
    entry,
    held_snapshots,
    lapsed,
    revision_object,
    snapshot_object,
)


def test_names_and_the_snapshots_among_them():
    assert revision_object("bars", "12-3") == "revision/bars/12-3"
    assert snapshot_object(7) == "snapshot/7"
    assert held_snapshots(["snapshot/7", "revision/bars/12-3", "snapshot/x", "artifact/a"]) == {7}


def test_an_entry_needs_a_reason_and_a_last_day_not_past():
    with pytest.raises(ValueError, match="reason"):
        entry(" ")
    with pytest.raises(ValueError, match="past"):
        entry("why", until=date.today() - timedelta(days=1))
    made = entry("why", until=date(2099, 1, 1))
    assert made["reason"] == "why" and made["expires_at"] == "2099-01-01" and "created_at" in made
    assert not lapsed(made, date(2099, 1, 1)) and lapsed(made, date(2099, 1, 2))
    assert not lapsed(entry("forever"), date(9999, 1, 1))


def test_the_store_keeps_other_keys_and_ignores_lapsed_entries(tmp_path):
    path = tmp_path / "registry.json"
    path.write_text(json.dumps({"lake_id": "x", "holds": {"old": [{"expires_at": "2000-01-01"}]}}))
    store = HoldStore(path)
    store.hold("snapshot/3", "before the upgrade")
    assert store.held() == {"snapshot/3"}
    assert json.loads(path.read_text())["lake_id"] == "x"
    assert store.release("snapshot/3")[0]["reason"] == "before the upgrade"
    assert store.held() == set()
    assert HoldStore(tmp_path / "none.json").held() == set()
