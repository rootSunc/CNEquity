"""The cross-process recovery probe that follows a source cooldown."""

from __future__ import annotations

import json
import os
import time

import pytest

from equitylake_core import http_policy


def _cooled_and_due_for_probe(root, source="sse"):
    path = http_policy._path(root, source)
    path.parent.mkdir(parents=True, exist_ok=True)
    expired = time.time() - 1
    path.write_text(json.dumps({"until": expired, "kind": "blacklist", "needs_probe": True}))
    return path, expired


def test_ctrl_c_during_the_probe_hands_it_back_without_re_cooling(tmp_path):
    path, expired = _cooled_and_due_for_probe(tmp_path)

    with pytest.raises(KeyboardInterrupt):
        with http_policy.source_probe_slot(tmp_path, "sse"):
            raise KeyboardInterrupt

    state = json.loads(path.read_text())
    assert state["needs_probe"] is True  # the next run probes at once
    assert state["until"] == expired
    assert state["kind"] == "blacklist"
    assert not [key for key in state if key.startswith("probe_")]
    with http_policy.source_probe_slot(tmp_path, "sse"):
        pass  # not refused as "a probe is already running"
    assert json.loads(path.read_text())["needs_probe"] is False


def test_a_failed_probe_still_re_cools_the_source(tmp_path):
    path, _ = _cooled_and_due_for_probe(tmp_path)

    with pytest.raises(ConnectionError):
        with http_policy.source_probe_slot(tmp_path, "sse"):
            raise ConnectionError("refused again")

    state = json.loads(path.read_text())
    assert state["kind"] == "probe_failed"
    assert state["until"] > time.time() + 200


_PROBE = """
import sys, time
from pathlib import Path
from equitylake_core import http_policy
with http_policy.source_probe_slot(Path(sys.argv[1]), "sse"):
    print("probing", flush=True)
    time.sleep(60)
"""


def _prober(root):
    import subprocess
    import sys

    proc = subprocess.Popen(
        [sys.executable, "-c", _PROBE, str(root)], stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout.readline().strip() == "probing"
    return proc


def test_a_live_prober_keeps_the_probe(tmp_path):
    _cooled_and_due_for_probe(tmp_path)
    proc = _prober(tmp_path)
    try:
        assert http_policy.cooldown_status(tmp_path, "sse")["probe_inflight"] is True
        with pytest.raises(http_policy.SourceCoolingDown, match="already running"):
            with http_policy.source_probe_slot(tmp_path, "sse"):
                pass
    finally:
        proc.kill()
        proc.wait(timeout=10)


def test_a_killed_prober_frees_the_probe_at_once(tmp_path):
    """Its pid may linger as a zombie or be reused; only the kernel lock counts."""
    path, _ = _cooled_and_due_for_probe(tmp_path)
    proc = _prober(tmp_path)
    proc.kill()
    if hasattr(os, "waitid"):  # dead but not reaped: a zombie still answers kill -0
        os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
    else:
        proc.wait(timeout=10)
    try:
        assert http_policy.cooldown_status(tmp_path, "sse")["probe_inflight"] is False
        with http_policy.source_probe_slot(tmp_path, "sse"):
            pass
        assert json.loads(path.read_text())["needs_probe"] is False
    finally:
        proc.wait(timeout=10)


def test_owner_fields_from_older_versions_are_dropped(tmp_path):
    path, _ = _cooled_and_due_for_probe(tmp_path)
    state = json.loads(path.read_text())
    state.update(probe_token="old", probe_pid=1, probe_thread=1)  # pid 1 is always alive
    path.write_text(json.dumps(state))
    with http_policy.source_probe_slot(tmp_path, "sse"):
        pass
    assert not [key for key in json.loads(path.read_text()) if key.startswith("probe_")]
