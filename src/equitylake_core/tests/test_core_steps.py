"""The step executor and the run table (`equitylake_core.app.steps`, `.journal`)."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime, timedelta

import pytest

from equitylake_core.app.journal import Journal
from equitylake_core.app.steps import (
    Outcome,
    Status,
    Step,
    StepError,
    execute,
    exit_code,
    levels,
    order,
    overall,
)


def _step(name, *, needs=(), after=(), outcome=None, calls=None):
    def run():
        if calls is not None:
            calls.append(name)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    return Step(name, run, tuple(needs), tuple(after))


def test_order_keeps_the_given_order_where_dependencies_allow():
    steps = [_step("c", needs=["a"]), _step("a"), _step("b"), _step("d", needs=["c", "b"])]
    assert [s.name for s in order(steps)] == ["a", "c", "b", "d"]


@pytest.mark.parametrize(
    ("steps", "message"),
    [
        ([_step("a", needs=["nope"])], "not a step"),
        ([_step("a", needs=["b"]), _step("b", needs=["a"])], "cycle"),
        ([_step("a"), _step("a")], "two steps"),
    ],
)
def test_steps_that_cannot_be_ordered_are_refused(steps, message):
    with pytest.raises(StepError, match=message):
        order(steps)


def test_a_failure_stays_in_its_step_and_blocks_only_its_dependents():
    calls = []
    outcomes = execute(
        [
            _step("bars", outcome=RuntimeError("boom"), calls=calls),
            _step("factors", needs=["bars"], calls=calls),
            _step("sec", outcome=Outcome.skipped("not_due"), calls=calls),
            _step("report", needs=["sec"], calls=calls),
        ]
    )
    assert calls == ["bars", "sec", "report"]
    assert outcomes["bars"].status == Status.FAILED
    assert outcomes["bars"].reason == "execution_error" and "boom" in outcomes["bars"].detail
    assert outcomes["factors"] == Outcome(Status.BLOCKED, "dependency_failed", "needs bars")
    assert outcomes["report"].status == Status.SUCCESS
    assert overall(outcomes.values()) == Status.FAILED
    assert exit_code(overall(outcomes.values())) == 1


def test_an_after_step_orders_but_does_not_block():
    calls = []
    outcomes = execute(
        [
            _step("regulatory", after=["announcements"], calls=calls),
            _step("announcements", outcome=RuntimeError("boom"), calls=calls),
            _step("sentiment", needs=["hot_rank"], after=["announcements"], calls=calls),
            _step("hot_rank", calls=calls),
        ]
    )
    assert calls == ["announcements", "regulatory", "hot_rank", "sentiment"]
    assert outcomes["regulatory"].status == Status.SUCCESS
    assert outcomes["sentiment"].status == Status.SUCCESS
    assert overall(outcomes.values()) == Status.FAILED


@pytest.mark.parametrize(
    ("steps", "message"),
    [
        ([_step("a", after=["nope"])], "not a step"),
        ([_step("a", after=["b"]), _step("b", needs=["a"])], "cycle"),
    ],
)
def test_after_edges_are_checked_like_dependencies(steps, message):
    with pytest.raises(StepError, match=message):
        order(steps)


def test_levels_group_steps_whose_inputs_are_done_in_the_given_order():
    steps = [_step("c", needs=["a"]), _step("a"), _step("b"), _step("d", after=["c", "b"])]
    assert [[s.name for s in level] for level in levels(steps)] == [["a", "b"], ["c"], ["d"]]


def test_workers_run_a_round_at_the_same_time():
    both = threading.Barrier(2, timeout=5)

    def meet():
        both.wait()  # breaks (BrokenBarrierError) unless the other step runs alongside

    calls = []
    outcomes = execute(
        [Step("x", meet), Step("y", meet), _step("z", needs=["x", "y"], calls=calls)],
        workers=4,
    )
    assert [o.status for o in outcomes.values()] == [Status.SUCCESS] * 3
    assert list(outcomes) == ["x", "y", "z"] and calls == ["z"]


def test_a_parallel_failure_still_blocks_its_dependents():
    outcomes = execute(
        [
            _step("bars", outcome=RuntimeError("boom")),
            _step("sec"),
            _step("factors", needs=["bars"]),
            _step("report", after=["bars"], needs=["sec"]),
        ],
        workers=2,
    )
    assert outcomes["factors"].reason == "dependency_failed"
    assert outcomes["report"].status == Status.SUCCESS


@pytest.mark.parametrize("workers", [1, 3])
def test_stop_when_ends_the_run_after_the_step_that_asks(workers):
    calls = []
    outcomes = execute(
        [
            _step("bars", outcome=Outcome.failed("storage_failure"), calls=calls),
            _step("sec", calls=calls),
            _step("compact", after=["bars", "sec"], calls=calls),
        ],
        workers=workers,
        stop_when=lambda name, outcome: outcome.reason == "storage_failure",
    )
    assert "compact" not in calls
    assert outcomes["compact"] == Outcome(Status.BLOCKED, "run_stopped")
    if workers == 1:
        assert outcomes["sec"] == Outcome(Status.BLOCKED, "run_stopped")


def test_the_recorder_hears_every_step_from_a_pool():
    heard = []

    class Recorder:
        def step_started(self, step):
            heard.append(("start", step))

        def step_finished(self, step, outcome, seconds):
            heard.append((outcome.status.value, step))

    execute([_step(n) for n in "abcd"], Recorder(), workers=4)
    assert sorted(heard) == sorted(
        [("start", n) for n in "abcd"] + [("success", n) for n in "abcd"]
    )


def test_quiet_skips_decide_which_skips_exit_zero():
    quiet = {"non_trading_day", "not_scheduled"}
    assert exit_code(Status.SKIPPED, "non_trading_day", quiet_skips=quiet) == 0
    assert exit_code(Status.SKIPPED, "input_unavailable", quiet_skips=quiet) == 1
    assert exit_code(Status.SKIPPED, "input_unavailable") == 0
    assert exit_code(Status.DEGRADED, quiet_skips=quiet) == 0


def test_an_interrupt_is_not_a_step_failure():
    with pytest.raises(KeyboardInterrupt):
        execute([_step("a", outcome=KeyboardInterrupt())])


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        ([Status.SUCCESS, Status.SKIPPED], Status.SUCCESS),
        ([Status.SUCCESS, Status.DEGRADED], Status.DEGRADED),
        ([Status.SKIPPED, Status.SKIPPED], Status.SKIPPED),
        ([Status.DEGRADED, Status.BLOCKED], Status.FAILED),
        ([], Status.SUCCESS),
    ],
)
def test_the_run_is_its_worst_step(statuses, expected):
    assert overall(Outcome(status) for status in statuses) == expected
    assert exit_code(expected) == (1 if expected == Status.FAILED else 0)


def test_a_run_is_recorded_before_it_works_and_with_each_step(tmp_path):
    journal = Journal(tmp_path / "logs" / "runs.sqlite", lock_root=tmp_path)
    seen = {}

    def peek():
        seen["during"] = journal.runs()[-1]
        return Outcome.success(rows=7, snapshots=[41, 42])

    with journal.run("update", code={"market": "1.0@abc"}, metadata={"since": "2026-12-01"}) as run:
        outcomes = execute(
            [
                Step("bars", peek),
                _step("sec", outcome=RuntimeError("403")),
                _step("x", needs=["sec"]),
            ],
            run,
        )
        run.finish(overall(outcomes.values()), snapshots=2)
    assert seen["during"]["status"] == "running" and seen["during"]["code"] == {"market": "1.0@abc"}
    (done,) = journal.runs()
    assert done["status"] == "failed" and done["finished_at"]
    assert done["metadata"] == {"since": "2026-12-01", "snapshots": 2}
    steps = {row["step"]: row for row in journal.steps(done["run_id"])}
    assert [row["step"] for row in journal.steps(done["run_id"])] == ["bars", "sec", "x"]
    assert steps["bars"]["rows"] == 7 and steps["bars"]["snapshots"] == [41, 42]
    assert steps["bars"]["started_at"] and steps["bars"]["seconds"] is not None
    assert steps["sec"]["status"] == "failed" and "403" in steps["sec"]["detail"]
    assert steps["x"]["status"] == "blocked" and steps["x"]["started_at"] is None
    assert journal.last_success("bars") == steps["bars"]["finished_at"]
    assert journal.last_success("sec") is None
    assert not (tmp_path / "locks" / f"{done['run_id']}.lock").exists()


def test_an_exception_closes_the_run_as_interrupted(tmp_path):
    journal = Journal(tmp_path / "runs.sqlite", lock_root=tmp_path)
    with pytest.raises(KeyboardInterrupt), journal.run("update"):
        raise KeyboardInterrupt
    with journal.run("update"):
        pass  # never finished
    first, second = journal.runs()
    assert (first["status"], first["reason"]) == ("interrupted", "interrupted")
    assert (second["status"], second["reason"]) == ("failed", "not_finished")


def test_a_running_row_without_its_lock_reads_interrupted(tmp_path):
    journal = Journal(tmp_path / "runs.sqlite", lock_root=tmp_path)
    old = (datetime.now(UTC) - timedelta(minutes=5)).isoformat(timespec="seconds")
    journal.record("dead01", "update", started_at=old)
    journal.record("new01", "update", started_at=datetime.now(UTC).isoformat(timespec="seconds"))
    dead, new = journal.runs()
    assert (dead["status"], dead["reason"]) == ("interrupted", "no_end_recorded")
    assert new["status"] == "running"  # just started: within the grace
    with sqlite3.connect(journal.path) as db:  # the stored row is not rewritten by reading
        assert (
            db.execute("SELECT status FROM runs WHERE run_id='dead01'").fetchone()[0] == "running"
        )


def test_runs_filter_by_job_and_an_absent_file_is_empty(tmp_path):
    journal = Journal(tmp_path / "runs.sqlite", lock_root=tmp_path)
    assert journal.runs() == [] and journal.steps("x") == [] and journal.last_success("a") is None
    for job in ("update", "backfill", "update"):
        with journal.run(job) as run:
            run.finish(Status.SUCCESS)
    assert [r["job"] for r in journal.runs(job="update")] == ["update", "update"]
    assert len(journal.runs(last=2)) == 2


def test_the_journal_shares_a_market_database_and_leaves_its_user_version(tmp_path):
    path = tmp_path / "manifest.db"
    with sqlite3.connect(path) as db:
        db.executescript("CREATE TABLE batches (run_id TEXT); PRAGMA user_version = 7;")
    journal = Journal(path, lock_root=tmp_path)
    with journal.run("daily") as run:
        run.finish(Status.SUCCESS)
    assert [entry["status"] for entry in journal.runs()] == ["success"]
    with sqlite3.connect(path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 7
        assert db.execute("SELECT count(*) FROM batches").fetchone()[0] == 0


def test_journal_statements_run_in_the_callers_transaction(tmp_path):
    from equitylake_core.app import journal as statements

    db = sqlite3.connect(tmp_path / "market.db")
    statements.ensure(db)
    statements.ensure(db)  # a second call changes nothing
    assert statements.insert_run(db, "r1", "daily", started_at="2026-12-11T00:00:00+00:00")
    assert not statements.insert_run(
        db, "r1", "daily", started_at="2026-12-11T00:00:00+00:00", ignore_existing=True
    )
    assert statements.close_run(db, "r1", Status.FAILED, error="boom", metadata={"a": 1})
    # An orphan sweep leaves a run that already ended alone.
    assert not statements.close_run(db, "r1", Status.SUCCESS, only_running=True)
    statements.write_metadata(db, "r1", {**statements.read_metadata(db, "r1"), "b": 2})
    statements.reopen_run(db, "r1")
    db.rollback()  # nothing was committed: all of it was the caller's transaction
    assert statements.read_metadata(db, "r1") is None
    statements.insert_run(db, "r2", "daily", started_at="2026-12-11T00:00:00+00:00")
    statements.close_run(db, "r2", Status.FAILED, error="boom", metadata={"a": 1})
    statements.write_metadata(db, "r2", {**statements.read_metadata(db, "r2"), "b": 2})
    statements.reopen_run(db, "r2")
    db.commit()
    row = db.execute("SELECT status, error, finished_at, metadata_json FROM runs").fetchone()
    assert row == ("running", None, None, '{"a": 1, "b": 2}')
