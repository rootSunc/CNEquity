"""Dashboard jobs read a command's result instead of scraping its output."""

from __future__ import annotations

import contextlib
import json
from types import SimpleNamespace

import pytest

from cnequity.cli._shared import emit_json
from cnequity.ops.job import classify, read_result
from cnequity.ops.records import WRITE_CLASSES, job_slot


def test_emit_json_prints_as_before_and_hands_the_result_over(tmp_path, monkeypatch, capsys):
    payload = {"status": "success", "rows_written": 3, "day": "2024-06-03"}
    monkeypatch.delenv("CNE_RESULT_PATH", raising=False)
    emit_json(payload, indent=2)
    assert capsys.readouterr().out == json.dumps(payload, indent=2) + "\n"
    assert not list(tmp_path.iterdir())

    target = tmp_path / "job.result"
    monkeypatch.setenv("CNE_RESULT_PATH", str(target))
    emit_json({"status": "failed"}, indent=2)
    emit_json(payload, indent=2)
    capsys.readouterr()
    assert read_result(target) == payload, "the last result wins, as the last printed did"


def test_a_handed_over_result_outranks_whatever_was_printed_after_it():
    """A later JSON line (a library's log, a nested report) used to become the result."""
    stdout = '{"status": "success"}\n{"status": "failed", "note": "from a later print"}\n'
    assert classify("run_json", 0, [], stdout)[0] == "failed"
    assert classify("run_json", 0, [], stdout, {"status": "success"})[0] == "succeeded"


def test_an_unreadable_result_falls_back_to_the_output(tmp_path):
    broken = tmp_path / "job.result"
    broken.write_text("{not json", encoding="utf-8")
    assert read_result(broken) is None
    assert read_result(tmp_path / "missing.result") is None


def test_only_a_writing_job_takes_the_machine_slot(monkeypatch):
    """Every job took it once, so a freshness check waited for the whole daily update."""
    taken = []

    @contextlib.contextmanager
    def slot():
        taken.append(True)
        yield

    monkeypatch.setattr("equitylake_core.app.batch.batch_slot", slot)
    for exclusion in ("read", "report", ""):
        with job_slot(exclusion):
            pass
    assert taken == []
    for exclusion in WRITE_CLASSES:
        with job_slot(exclusion):
            pass
    assert len(taken) == len(WRITE_CLASSES)


@pytest.mark.parametrize(
    ("argv", "small"),
    [
        (["run", "events", "--group", "news"], True),
        (["run", "events", "--group=news", "--config", "c.toml"], True),
        (["-c", "c.toml", "run", "events", "--group", "news"], True),
        (["run", "events", "--group", "filings"], False),
        (["run", "events", "--group", "gone"], False),
        (["run", "events"], False),
        (["sync", "--group", "news"], False),
        (None, False),
    ],
)
def test_only_a_news_run_states_a_small_budget(monkeypatch, argv, small):
    """A news run took the large slot and waited an hour behind the daily update."""
    limits = []
    monkeypatch.setattr(
        "equitylake_core.app.batch.batch_slot",
        lambda limit_mib=None: limits.append(limit_mib) or contextlib.nullcontext(),
    )
    config = SimpleNamespace(
        lake_profile=None,
        events_groups={
            "news": SimpleNamespace(steps=["news_headlines", "flash_news_wire", "compact"]),
            "filings": SimpleNamespace(steps=["announcement_index", "news_headlines", "compact"]),
        },
    )
    with job_slot("ingest-events", config, argv):
        pass
    assert [limit is not None for limit in limits] == [small]


def test_a_job_stopped_for_memory_says_so(monkeypatch):
    from cnequity.ops.job import _stopped_message
    from equitylake_core.app import batch

    monkeypatch.setattr(batch, "_stopped", None)
    assert "executor went away" in _stopped_message()
    monkeypatch.setattr(batch, "_stopped", "footprint=12344 MiB budget=12288 MiB")
    assert "memory limit (footprint=12344 MiB" in _stopped_message()
