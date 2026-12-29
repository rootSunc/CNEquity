"""Small deterministic tests for batch admission, inherited slots and accounting."""

import os
import sys
import threading
from types import SimpleNamespace

import pytest

from equitylake_core.app import batch


def test_recursive_accounting_visits_each_child_once(monkeypatch):
    children = {101: [102, 103], 102: [104], 103: [104]}
    monkeypatch.setattr(batch, "_children", lambda pid: children.get(pid, []))
    assert sorted(batch._tree(101)) == [101, 102, 103, 104]


@pytest.mark.skipif(sys.platform == "win32", reason="advisory locks require fcntl")
def test_pressure_and_busy_lock_reject_before_start(tmp_path, monkeypatch):
    monkeypatch.setattr(batch, "_lock_file", lambda: tmp_path / "slot")
    monkeypatch.setattr(batch, "_pressure", lambda: 2)
    with pytest.raises(TimeoutError), batch._acquire(0):
        pytest.fail("unexpected admission")
    monkeypatch.setattr(batch, "_pressure", lambda: 1)
    with batch._acquire(0), pytest.raises(TimeoutError), batch._acquire(0):
        pytest.fail("overlap")
    with batch._acquire(0):
        pass


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS footprint counters")
def test_slot_nesting_and_release_after_error(tmp_path, monkeypatch):
    monkeypatch.setattr(batch, "_lock_file", lambda: tmp_path / "slot")
    monkeypatch.setattr(batch, "_pressure", lambda: 1)
    monkeypatch.delenv(batch._OWNER, raising=False)
    monkeypatch.delenv(batch._SWITCH, raising=False)
    assert min(batch._memory(os.getpid())) > 0
    with pytest.raises(RuntimeError, match="test failure"):
        with batch.batch_slot(timeout=0), batch.batch_slot(timeout=0):
            assert os.environ[batch._OWNER] == str(os.getpid())
            raise RuntimeError("test failure")
    assert batch._OWNER not in os.environ
    with batch._acquire(0):
        pass


def test_the_switch_runs_without_a_slot(monkeypatch):
    monkeypatch.setenv(batch._SWITCH, "0")
    monkeypatch.delenv(batch._OWNER, raising=False)
    monkeypatch.setattr(batch, "_acquire", lambda timeout: pytest.fail("slot taken"))
    with batch.batch_slot():
        assert batch._OWNER not in os.environ


def test_budget_interrupts_own_process(monkeypatch):
    notified = []
    monkeypatch.setattr(batch, "_memory", lambda pid: (25, 45))
    monkeypatch.setattr(batch, "_pressure", lambda: 1)
    monkeypatch.setattr(batch.os, "kill", lambda *args: notified.append(args))
    batch._watch(1000, 40, threading.Event())
    assert notified == [(1000, batch.signal.SIGINT)]


@pytest.mark.parametrize("levels", [(4,), (2, 1, 2, 2, 2)])
def test_system_pressure_interrupts_even_below_budget(monkeypatch, levels):
    notified = []
    timeline = iter(levels)
    clock = iter((0, 0, 5, 5, 6, 7))
    monkeypatch.setattr(batch, "_pressure", lambda: next(timeline))
    monkeypatch.setattr(batch, "_memory", lambda pid: (3, 5))
    monkeypatch.setattr(batch, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    monkeypatch.setattr(batch.os, "kill", lambda *args: notified.append(args))
    batch._watch(1000, 40, threading.Event())
    assert notified == [(1000, batch.signal.SIGINT)]
    assert list(timeline) == []
