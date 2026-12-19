"""Jobs are queued by what they do: today's run first, backfills last."""

from __future__ import annotations

from cnequity.ops.records import P0, P1, P2, P3, job_priority


def test_each_command_gets_its_priority():
    assert job_priority(["run", "daily", "--config", "x.toml"]) == P0
    assert job_priority(["run", "events"]) == P0
    assert job_priority(["run", "maintain"]) == P1
    assert job_priority(["sync", "--datasets", "margin_trading"]) == P2
    assert job_priority(["backfill", "daily_bars"]) == P3
    assert job_priority(["repair", "ex-dates", "--apply"]) == P3
    assert job_priority(None) == P3


def test_a_daily_run_queued_after_a_backfill_is_claimed_first(tmp_path):
    from equitylake_core.app.jobs import Jobs

    jobs = Jobs(tmp_path / "jobs.db")
    jobs.submit("command", {"n": 1}, exclusion="lake-write", priority=job_priority(["backfill"]))
    jobs.submit(
        "command", {"n": 2}, exclusion="ingest-daily", priority=job_priority(["run", "daily"])
    )
    assert [job.payload["n"] for job in jobs.queue()] == [2, 1]
