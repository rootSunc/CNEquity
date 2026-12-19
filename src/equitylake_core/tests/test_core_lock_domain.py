"""Lock domain: which kernel used a data root, and whether locks work there."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone

from equitylake_core import lock_domain
from equitylake_core.lock import LockLevel, exclusive_lock, holder_path
from equitylake_core.lock_domain import (
    filesystem_type,
    kernel_id,
    overlapping_kernels,
    record_kernel,
    self_test,
)

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _as(monkeypatch, kernel: str) -> None:
    monkeypatch.setattr(lock_domain, "kernel_id", lambda: kernel)


def test_one_kernel_after_another_does_not_overlap(tmp_path, monkeypatch):
    """A reboot starts a new kernel after the old one stopped."""
    _as(monkeypatch, "before-reboot")
    record_kernel(tmp_path, now=T0)
    record_kernel(tmp_path, now=T0 + timedelta(hours=1))
    _as(monkeypatch, "after-reboot")
    record_kernel(tmp_path, now=T0 + timedelta(hours=2))
    assert overlapping_kernels(tmp_path, now=T0 + timedelta(hours=3)) == []


def test_two_kernels_in_the_same_period_overlap(tmp_path, monkeypatch):
    _as(monkeypatch, "host")
    record_kernel(tmp_path, now=T0)
    _as(monkeypatch, "container")
    record_kernel(tmp_path, now=T0 + timedelta(hours=1))
    _as(monkeypatch, "host")
    record_kernel(tmp_path, now=T0 + timedelta(hours=2))
    found = overlapping_kernels(tmp_path, now=T0 + timedelta(hours=3))
    assert {use.kernel for use in found} == {"host", "container"}


def test_kernels_unseen_for_a_month_are_dropped(tmp_path, monkeypatch):
    _as(monkeypatch, "old")
    record_kernel(tmp_path, now=T0)
    _as(monkeypatch, "new")
    record_kernel(tmp_path, now=T0 + timedelta(days=40))
    assert [p.stem for p in (tmp_path / "kernels").glob("*.json")] == ["new"]


def test_the_self_test_passes_on_a_local_disk(tmp_path):
    assert self_test(tmp_path).ok
    assert list(tmp_path.iterdir()) == []


def test_kernel_and_filesystem_are_named(tmp_path):
    assert kernel_id()
    assert filesystem_type(tmp_path)


def test_a_note_from_another_kernel_warns_on_acquire(tmp_path, caplog):
    path = tmp_path / "job.lock"
    holder_path(path).write_text(
        json.dumps({"pid": 1, "host": "elsewhere", "kernel": "another-kernel"}), encoding="utf-8"
    )
    with caplog.at_level(logging.WARNING, logger="equitylake_core.lock"):
        with exclusive_lock(path, record_holder=True, level=LockLevel.DATA):
            pass
    assert "another kernel" in caplog.text


def test_a_note_from_this_kernel_is_just_stale(tmp_path, caplog):
    path = tmp_path / "job.lock"
    holder_path(path).write_text(
        json.dumps({"pid": 1, "host": "x", "kernel": kernel_id()}), encoding="utf-8"
    )
    with caplog.at_level(logging.WARNING, logger="equitylake_core.lock"):
        with exclusive_lock(path, record_holder=True, level=LockLevel.DATA):
            pass
    assert "another kernel" not in caplog.text
