"""A lane's saved state is read through the core, which knows its file names and its day."""

from __future__ import annotations

import time

import pytest

from equitylake_core.rate_limit import (
    STATE_KINDS,
    read_state,
    state_file_name,
    todays_state,
    write_state,
)


@pytest.mark.parametrize("kind", sorted(STATE_KINDS))
def test_only_todays_state_counts(tmp_path, kind):
    path = tmp_path / f"{STATE_KINDS[kind]}{state_file_name('ths pages')}.json"
    today = time.strftime("%Y-%m-%d", time.localtime())
    write_state(path, {"policy_day": "2000-01-01", "limit": 1})
    assert todays_state(tmp_path, "ths pages", kind) == {}
    write_state(path, {"policy_day": today, "limit": 2})
    assert todays_state(tmp_path, "ths pages", kind)["limit"] == 2


def test_an_unreadable_state_file_is_empty(tmp_path):
    (tmp_path / "x.json").write_text("{not json", encoding="utf-8")
    assert read_state(tmp_path / "x.json") == {}
    assert read_state(tmp_path / "missing.json") == {}
