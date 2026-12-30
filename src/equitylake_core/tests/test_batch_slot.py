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
    monkeypatch.setattr(batch, "_pressure", lambda: 4)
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


@pytest.mark.skipif(sys.platform == "win32", reason="advisory locks require fcntl")
def test_a_small_job_runs_beside_a_large_one_but_not_beside_another(tmp_path, monkeypatch):
    monkeypatch.setattr(batch, "_lock_file", lambda: tmp_path / "slot.lock")
    monkeypatch.setattr(batch, "_pressure", lambda: 1)
    monkeypatch.setattr(batch, "_memory_mib", lambda: 8000)
    with batch._acquire(0, limit_mib=4000), batch._acquire(0, limit_mib=1000):
        for limit in (None, 1001, 1000):
            with pytest.raises(TimeoutError), batch._acquire(0, limit_mib=limit):
                pytest.fail("overlap")


def test_a_small_job_gives_way_sooner(monkeypatch):
    waited = {}
    for name, grace in (("large", batch._GRACE), ("small", batch._SMALL_GRACE)):
        clock = iter(range(1000))
        polls = []
        monkeypatch.setattr(batch, "_pressure", lambda polls=polls: polls.append(4) or 4)
        monkeypatch.setattr(batch, "_memory", lambda pid: (3, 5))
        monkeypatch.setattr(batch, "time", SimpleNamespace(monotonic=lambda c=clock: next(c)))
        monkeypatch.setattr(batch.os, "kill", lambda *args: None)
        batch._watch(1000, 40, threading.Event(), grace)
        waited[name] = len(polls)
    assert waited["small"] < waited["large"]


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


@pytest.mark.skipif(sys.platform == "win32", reason="advisory locks require fcntl")
def test_a_warning_delays_the_start_and_does_not_refuse_it(tmp_path, monkeypatch):
    monkeypatch.setattr(batch, "_lock_file", lambda: tmp_path / "slot")
    monkeypatch.setattr(batch, "_pressure", lambda: 2)
    now, naps = [0.0], []
    monkeypatch.setattr(
        batch,
        "time",
        SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda s: (naps.append(s), now.__setitem__(0, now[0] + s)),
        ),
    )
    with batch._acquire(3600, patience=60):
        assert sum(naps) == 60
    naps.clear()
    with batch._acquire(0):
        assert naps == []


@pytest.mark.parametrize(
    ("levels", "interrupted"),
    [((4, 4, 4), True), ((2, 2, 2, 2), False), ((4, 2, 4, 2), False)],
)
def test_only_lasting_critical_pressure_interrupts(monkeypatch, levels, interrupted):
    notified = []
    stop = threading.Event()
    timeline = list(levels)
    clock = iter(range(0, 1000, 6))

    def pressure():
        level = timeline.pop(0)
        if not timeline and not interrupted:
            stop.set()
        return level

    monkeypatch.setattr(batch, "_pressure", pressure)
    monkeypatch.setattr(batch, "_memory", lambda pid: (3, 5))
    monkeypatch.setattr(batch, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    monkeypatch.setattr(batch.os, "kill", lambda *args: notified.append(args))
    batch._watch(1000, 40, stop)
    assert notified == ([(1000, batch.signal.SIGINT)] if interrupted else [])


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS batch slot")
def test_a_running_job_states_its_budget_and_takes_it_back(monkeypatch, tmp_path):
    monkeypatch.setattr(batch, "_lock_file", lambda: tmp_path / "slot.lock")
    monkeypatch.setattr(batch, "_pressure", lambda: 1)
    monkeypatch.delenv("EQUITYLAKE_BATCH_OWNER", raising=False)
    monkeypatch.delenv("EQUITYLAKE_BATCH_SLOT", raising=False)
    with batch.batch_slot(timeout=0, limit_mib=6144):
        assert os.environ["EQUITYLAKE_BATCH_LIMIT_MIB"] == "6144"
    assert "EQUITYLAKE_BATCH_LIMIT_MIB" not in os.environ
