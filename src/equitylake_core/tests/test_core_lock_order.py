"""Every thread takes locks in one order, so no two can wait on each other."""

from __future__ import annotations

import logging
import threading

import pytest

from equitylake_core import lock
from equitylake_core.lock import (
    LockLevel,
    LockOrderError,
    exclusive_lock,
    file_lock,
    lake_files,
    lake_operation,
)
from equitylake_core.rate_limit import SourceConcurrencyLimiter


@pytest.mark.parametrize("take", [exclusive_lock, file_lock, lock.exclusive])
def test_a_lock_without_a_level_is_refused(tmp_path, take):
    with pytest.raises(TypeError, match="level"):
        with take(tmp_path / "new.lock"):
            pass
    assert not (tmp_path / "new.lock").exists()


def test_an_inner_lock_may_be_waited_for_under_an_outer_one(tmp_path):
    with (
        exclusive_lock(tmp_path / "job.lock", level=LockLevel.JOB),
        lake_operation(tmp_path / "lake"),
        exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA),
        SourceConcurrencyLimiter("sina", 1, tmp_path / "rate_limits").slot(),
        exclusive_lock(tmp_path / "meter.lock", level=LockLevel.LEAF),
    ):
        pass


def test_waiting_for_an_outer_lock_under_an_inner_one_raises(tmp_path):
    with exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA):
        with pytest.raises(LockOrderError, match=r"job\.lock \(JOB\) while holding cache\.lock"):
            with exclusive_lock(tmp_path / "job.lock", level=LockLevel.JOB):
                pass


def test_a_lake_lock_waited_for_inside_a_source_slot_raises(tmp_path):
    with SourceConcurrencyLimiter("sina", 1, tmp_path / "rate_limits").slot():
        with pytest.raises(LockOrderError, match=r"\(LAKE\) while holding concurrency-sina"):
            with lake_operation(tmp_path / "lake"):
                pass


def test_two_exclusive_locks_of_one_level_raise(tmp_path):
    with exclusive_lock(tmp_path / "a.lock", level=LockLevel.DATA):
        with pytest.raises(LockOrderError):
            with exclusive_lock(tmp_path / "b.lock", level=LockLevel.DATA):
                pass


def test_a_try_that_does_not_wait_is_not_checked(tmp_path):
    with exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA):
        with exclusive_lock(tmp_path / "job.lock", blocking=False, level=LockLevel.JOB):
            pass
        with file_lock(tmp_path / "other.lock", timeout=0, level=LockLevel.JOB):
            pass


def test_shared_locks_of_one_level_and_shared_reentry_pass(tmp_path):
    with lake_operation(tmp_path / "a"), lake_operation(tmp_path / "b"):
        with (
            exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA),
            lake_operation(tmp_path / "a"),
        ):
            pass


def test_pins_stay_outside_the_order_but_never_wait_exclusively(tmp_path):
    lake = tmp_path / "lake"
    with exclusive_lock(tmp_path / "meter.lock", level=LockLevel.LEAF):
        with lake_files(lake, shared=True):
            pass
    with lake_files(lake, shared=False, timeout=0):
        pass
    with pytest.raises(LockOrderError, match="an exclusive pin must not wait"):
        with lake_files(lake, shared=False, timeout=1):
            pass


def test_the_order_is_per_thread(tmp_path):
    errors: list[BaseException] = []

    def other() -> None:
        try:
            with exclusive_lock(tmp_path / "job.lock", level=LockLevel.JOB):
                pass
        except BaseException as exc:  # noqa: BLE001 - reported to the main thread
            errors.append(exc)

    with exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA):
        worker = threading.Thread(target=other)
        worker.start()
        worker.join(5)
    assert errors == []


def test_outside_strict_mode_an_out_of_order_wait_warns_once(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(lock, "_STRICT_ORDER", False)
    monkeypatch.setattr(lock, "_WARNED_ORDER", set())
    caplog.set_level(logging.WARNING, logger="equitylake_core.lock")
    for _ in range(2):
        with exclusive_lock(tmp_path / "cache.lock", level=LockLevel.DATA):
            with exclusive_lock(tmp_path / "job.lock", level=LockLevel.JOB):
                pass
    warnings = [r for r in caplog.records if "this order can deadlock" in r.getMessage()]
    assert len(warnings) == 1
