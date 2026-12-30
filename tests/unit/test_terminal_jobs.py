"""Terminal commands that write the lake take a turn in its job queue."""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

import click
import pytest
from click.testing import CliRunner

from cnequity.cli.main import cli
from cnequity.ops import terminal
from cnequity.ops.records import jobs_for, lock_dir, public_record
from equitylake_core.app.jobs import JobState, job_alive


@pytest.fixture
def queued(monkeypatch, config):
    """The queue switched on (the suite runs commands directly), on a lake that exists."""
    monkeypatch.delenv(terminal.DIRECT_ENV, raising=False)
    monkeypatch.delenv(terminal.LAUNCH_ENV, raising=False)
    Path(config.meta_root).mkdir(parents=True, exist_ok=True)
    return config


def _leaves(group: click.Group, path: tuple[str, ...] = ()):
    ctx = click.Context(group)
    for name in group.list_commands(ctx):
        command = group.get_command(ctx, name)
        if isinstance(command, click.Group):
            yield from _leaves(command, (*path, name))
        else:
            yield " ".join((*path, name))


def test_every_command_is_queued_or_direct():
    leaves = set(_leaves(cli))
    assert not (set(terminal.QUEUED) & terminal.DIRECT)
    assert leaves - set(terminal.QUEUED) - terminal.DIRECT == set(), "classify the new command"
    assert (set(terminal.QUEUED) | terminal.DIRECT) - leaves == set(), "drop the removed command"


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["init"], "init"),
        (["init", "--profile", "demo"], None),
        (["init", "--profile", "sample"], None),
        (["sync"], "ingest-daily"),
        (["sync", "--plan"], None),
        (["sync", "--datasets", "daily_bars"], "ingest-daily"),
        (["sync", "--datasets", "daily_bars", "--start", "2024-01-02"], "lake-write"),
        (["sync", "--datasets", "daily_bars", "--outstanding"], "lake-write"),
        (["backfill", "daily_bars", "--start", "2024-01-02"], "lake-write"),
        (["derive"], None),
        (["derive", "adj_factors"], "lake-write"),
        (["run", "events"], "ingest-events"),
        (["run", "maintain"], "ingest-daily"),
        (["run", "clean"], "lake-write"),
        (["run", "clean", "--dry-run"], None),
        (["repair", "fund-no-print"], None),
        (["repair", "fund-no-print", "--apply"], "lake-write"),
        (["upgrade"], None),
        (["upgrade", "--apply"], "lake-write"),
    ],
)
def test_the_lock_class_follows_the_arguments(config, monkeypatch, args, expected):
    import contextlib

    seen: list[str | None] = []

    @contextlib.contextmanager
    def spy(ctx):
        seen.append(terminal.lock_class(ctx, config))
        raise click.exceptions.Exit(0)
        yield

    monkeypatch.setattr(terminal, "turn", spy)
    result = CliRunner().invoke(cli, [*args, "--config", str(config.config_path)])
    assert result.exit_code == 0, result.output
    assert seen == [expected]


def test_a_terminal_command_runs_as_its_own_job(queued):
    config = queued
    result = CliRunner().invoke(cli, ["run", "compact", "--config", str(config.config_path)])
    assert result.exit_code == 0, result.output
    [job] = jobs_for(config).list()
    assert job.runs_itself and job.exclusion == "lake-write" and job.requested_by == "terminal"
    shown = public_record(config, job)
    assert shown["state"] == "complete" and shown["lock_class"] == "lake-write"
    assert shown["command"].startswith("cne run compact")
    assert not job_alive(lock_dir(config), job.job_id)


def test_a_read_only_use_and_a_command_inside_a_job_stay_out_of_the_queue(queued, monkeypatch):
    config = queued
    args = ["--config", str(config.config_path)]
    assert CliRunner().invoke(cli, ["run", "clean", "--dry-run", *args]).exit_code == 0
    monkeypatch.setenv(terminal.LAUNCH_ENV, "f" * 32)
    assert CliRunner().invoke(cli, ["run", "compact", *args]).exit_code == 0
    assert jobs_for(config).list() == []


HOLDER = """
import sys, time
from equitylake_core.app.executor import run_here
from equitylake_core.app.jobs import Jobs
from cnequity.ops.executor import conflicts_between
db, locks = sys.argv[1:3]
jobs = Jobs(db)
with run_here(jobs, locks, "command", {"title": "holder"}, exclusion="lake-write",
              conflicts=lambda a, b: conflicts_between(a.exclusion, b.exclusion), poll=0.05) as job:
    jobs.report(job.job_id, {"state": "complete"})
    time.sleep(float(sys.argv[3]))
"""


def test_a_terminal_command_waits_for_a_conflicting_job_instead_of_failing(queued):
    config = queued
    table = jobs_for(config)
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLDER, str(table.path), str(lock_dir(config)), "2"]
    )
    try:
        deadline = time.monotonic() + 20
        while not table.list(states=[JobState.RUNNING]) and time.monotonic() < deadline:
            time.sleep(0.05)
        started = time.monotonic()
        result = CliRunner().invoke(cli, ["run", "compact", "--config", str(config.config_path)])
        waited = time.monotonic() - started
    finally:
        holder.wait(30)
    assert result.exit_code == 0, result.output
    assert "Waiting for its turn" in result.output
    assert waited > 0.5
    mine = [job for job in table.list() if job.payload.get("op") == "terminal"]
    assert [job.state for job in mine] == [JobState.DONE]


def test_detach_hands_the_command_to_the_executor(queued):
    config = queued
    args = ["run", "compact", "--detach", "--config", str(config.config_path)]
    terminal.remember_args(args)
    try:
        result = CliRunner().invoke(cli, args)
    finally:
        terminal.remember_args([])
    assert result.exit_code == 0, result.output
    [job] = jobs_for(config).list()
    assert "Queued as job " + job.job_id in result.output
    assert not job.runs_itself and job.exclusion == "lake-write"
    assert job.payload["argv"] == ["run", "compact", "--config", str(config.config_path)]
    deadline = time.monotonic() + 60
    while jobs_for(config).get(job.job_id).state in {JobState.QUEUED, JobState.RUNNING}:
        assert time.monotonic() < deadline, "the executor never finished it"
        time.sleep(0.1)
    assert public_record(config, jobs_for(config).get(job.job_id))["exit_code"] == 0


def test_detach_is_refused_where_nothing_would_be_queued(queued):
    config = queued
    result = CliRunner().invoke(
        cli, ["run", "clean", "--dry-run", "--detach", "--config", str(config.config_path)]
    )
    assert result.exit_code == 2
    assert "--detach" in result.output


def test_a_terminal_daily_run_still_counts_as_the_days_run(config, monkeypatch):
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.orchestrator.run_window import _ran_in_manifest

    manifest = Manifest(config.manifest_path)
    monkeypatch.setenv(terminal.LAUNCH_ENV, "a" * 32)
    monkeypatch.setenv(terminal.LAUNCH_SOURCE_ENV, "serve")
    manifest.start_run("daily:core", {"trade_date": "2026-12-15"})
    assert not _ran_in_manifest(config, __import__("datetime").date(2026, 12, 15))
    monkeypatch.setenv(terminal.LAUNCH_SOURCE_ENV, "terminal")
    manifest.start_run("daily:core", {"trade_date": "2026-12-15"})
    assert _ran_in_manifest(config, __import__("datetime").date(2026, 12, 15))


def test_the_wait_names_the_jobs_ahead(queued):
    from cnequity.ops.preflight import waits

    config = queued
    table = jobs_for(config)
    ahead = table.submit("command", {"title": "the backfill"}, exclusion="lake-write")
    assert waits(config, "lake-write", [ahead]) == ['It waits behind the queued "the backfill".']
    assert waits(config, "lake-write", []) == []


@pytest.mark.parametrize(("tty", "state"), [(True, "refused"), (False, "error")])
def test_a_mistyped_command_at_a_terminal_is_not_a_failed_job(queued, monkeypatch, tty, state):
    config = queued
    monkeypatch.setattr(terminal, "_at_a_terminal", lambda: tty)
    args = ["backfill", "daily_barz", "--config", str(config.config_path)]
    assert CliRunner().invoke(cli, args).exit_code == 1
    [job] = jobs_for(config).list()
    shown = public_record(config, job)
    assert shown["state"] == state
    assert "daily_barz" in shown["outcome"]["message"]


def test_a_command_that_started_a_run_and_failed_still_counts(queued, monkeypatch):
    from cnequity.orchestrator.manifest import Manifest

    config = queued
    monkeypatch.setattr(terminal, "_at_a_terminal", lambda: True)

    def fail(*_a, **_k):
        Manifest(config.manifest_path).start_run("backfill")
        raise click.ClickException("the source is down")

    monkeypatch.setattr("cnequity.cli.backfill_cmds.run_backfill", fail)
    args = ["backfill", "daily_bars", "--start", "2024-01-02", "--config", str(config.config_path)]
    assert CliRunner().invoke(cli, args).exit_code == 1
    [job] = jobs_for(config).list()
    assert public_record(config, job)["state"] == "error"


@pytest.mark.parametrize(("profile", "waits"), [(None, True), ("demo", False), ("sample", False)])
def test_a_job_on_a_trial_lake_takes_no_batch_slot(config, monkeypatch, profile, waits):
    """The slot can wait minutes for a busy machine; five symbols need no memory budget."""
    import contextlib

    from cnequity.ops.records import job_slot

    taken = []
    monkeypatch.setattr(
        "equitylake_core.app.batch.batch_slot",
        lambda: taken.append(True) or contextlib.nullcontext(),
    )
    config.lake_profile = profile
    with job_slot("lake-write", config):
        pass
    assert bool(taken) is waits
