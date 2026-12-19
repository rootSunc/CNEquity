"""The job queue and the lake's one executor, with real worker processes."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from equitylake_core.app.executor import Executor, WorkerLaunch, ensure_executor
from equitylake_core.app.jobs import (
    EXECUTOR_LOCK,
    Job,
    Jobs,
    JobState,
    executor_alive,
    job_alive,
    shown_state,
)
from equitylake_core.lock import LockLevel, exclusive_lock

IS_WINDOWS = sys.platform == "win32"

#: The worker every test job runs. Its payload says what it does.
WORKER = """
import sys, time
from equitylake_core.app.jobs import Jobs
from equitylake_core.app.executor import job_session
db, lock_dir, job_id = sys.argv[1:4]
jobs = Jobs(db)
payload = jobs.get(job_id).payload
with job_session(jobs, lock_dir, job_id, poll=0.1):
    started = time.time()
    try:
        time.sleep(payload.get("sleep", 0))
    except KeyboardInterrupt:
        if payload.get("stubborn"):
            time.sleep(120)
        raise
    if payload.get("crash"):
        sys.exit(3)
    jobs.report(job_id, {"started": started, "ended": time.time()})
"""


class Market:
    """Jobs with the same non-empty exclusion conflict; "lake" conflicts with all."""

    def __init__(self, db: Path, lock_dir: Path, *, fail: bool = False):
        self.db, self.lock_dir, self.fail = db, lock_dir, fail
        self.blocked_ids: set[str] = set()

    def conflicts(self, a: Job, b: Job) -> bool:
        if "lake" in (a.exclusion, b.exclusion):
            return True
        return bool(a.exclusion) and a.exclusion == b.exclusion

    def blocked(self, job: Job) -> bool:
        return job.job_id in self.blocked_ids

    def worker(self, job: Job) -> WorkerLaunch:
        if self.fail:
            raise RuntimeError("no worker for you")
        return WorkerLaunch(
            [sys.executable, "-c", WORKER, str(self.db), str(self.lock_dir), job.job_id]
        )


@pytest.fixture
def lake(tmp_path):
    db, lock_dir = tmp_path / "jobs.db", tmp_path / "locks"
    return Jobs(db), lock_dir, Market(db, lock_dir)


def _executor(jobs, lock_dir, market, **options) -> Executor:
    defaults = {"idle_exit": 0.3, "poll": 0.05, "cancel_grace": 30.0, "kill_grace": 5.0}
    return Executor(jobs, lock_dir, market, **(defaults | options))


def _in_thread(executor: Executor) -> tuple[threading.Thread, list[str]]:
    result: list[str] = []
    thread = threading.Thread(target=lambda: result.append(executor.run()), daemon=True)
    thread.start()
    return thread, result


def _wait(predicate, seconds: float = 20.0) -> None:
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting")
        time.sleep(0.05)


# -- the table ---------------------------------------------------------------------


def test_queue_order_is_priority_then_age(tmp_path):
    jobs = Jobs(tmp_path / "jobs.db")
    first = jobs.submit("k", {"n": 1})
    second = jobs.submit("k", {"n": 2})
    urgent = jobs.submit("k", {"n": 3}, priority=5)
    assert [job.job_id for job in jobs.queue()] == [urgent.job_id, first.job_id, second.job_id]
    assert jobs.claim(first.job_id) and not jobs.claim(first.job_id)
    assert [job.job_id for job in jobs.list()][:1] == [urgent.job_id]


def test_cancelling_a_queued_job_ends_it_and_a_running_one_is_asked(tmp_path):
    jobs = Jobs(tmp_path / "jobs.db")
    queued, running = jobs.submit("k"), jobs.submit("k")
    jobs.claim(running.job_id)
    assert jobs.request_cancel(queued.job_id, by="me").state is JobState.CANCELLED
    asked = jobs.request_cancel(running.job_id, by="me")
    assert asked.state is JobState.RUNNING and asked.cancel_requested
    assert jobs.request_cancel("missing") is None


def test_a_report_is_kept_when_the_job_is_closed(tmp_path):
    jobs = Jobs(tmp_path / "jobs.db")
    job = jobs.submit("k")
    jobs.claim(job.job_id)
    jobs.report(job.job_id, {"rows": 3})
    jobs.link_run(job.job_id, "run-1")
    jobs.close(job.job_id, JobState.DONE, exit_code=0)
    closed = jobs.get(job.job_id)
    assert closed.state is JobState.DONE and closed.outcome == {"rows": 3}
    assert jobs.runs_of(job.job_id) == ["run-1"]
    with pytest.raises(ValueError):
        jobs.close(job.job_id, JobState.RUNNING)


def test_import_keeps_finished_jobs_only_once(tmp_path):
    jobs = Jobs(tmp_path / "jobs.db")
    old = Jobs(tmp_path / "old.db")
    job = old.submit("k", {"a": 1})
    old.request_cancel(job.job_id)
    finished = old.get(job.job_id)
    assert jobs.import_job(finished, ["r1"]) and not jobs.import_job(finished)
    assert jobs.get(job.job_id).state is JobState.CANCELLED and jobs.runs_of(job.job_id) == ["r1"]
    with pytest.raises(ValueError):
        jobs.import_job(old.submit("k"))


def test_a_running_row_with_no_worker_and_no_executor_shows_interrupted(tmp_path):
    jobs, lock_dir = Jobs(tmp_path / "jobs.db"), tmp_path / "locks"
    job = jobs.submit("k")
    jobs.claim(job.job_id)
    assert shown_state(jobs.get(job.job_id), lock_dir) is JobState.INTERRUPTED
    with exclusive_lock(lock_dir / EXECUTOR_LOCK, level=LockLevel.EXECUTOR):
        assert shown_state(jobs.get(job.job_id), lock_dir) is JobState.RUNNING


# -- the executor -----------------------------------------------------------------


def test_a_job_runs_to_done_and_the_executor_leaves_when_idle(lake):
    jobs, lock_dir, market = lake
    job = jobs.submit("k", {"sleep": 0})
    assert _executor(jobs, lock_dir, market).run() == "idle"
    done = jobs.get(job.job_id)
    assert done.state is JobState.DONE and done.exit_code == 0 and "ended" in done.outcome
    assert not executor_alive(lock_dir) and not job_alive(lock_dir, job.job_id)


def test_only_one_executor_runs_per_lake(lake):
    jobs, lock_dir, market = lake
    jobs.submit("k", {"sleep": 1})
    thread, result = _in_thread(_executor(jobs, lock_dir, market))
    _wait(lambda: executor_alive(lock_dir))
    assert _executor(jobs, lock_dir, market).run() == "busy"
    assert ensure_executor(lock_dir, [sys.executable, "-c", "raise SystemExit(9)"]) is False
    thread.join(30)
    assert result == ["idle"]


def test_a_worker_that_dies_without_reporting_is_interrupted(lake):
    jobs, lock_dir, market = lake
    job = jobs.submit("k", {"crash": True})
    _executor(jobs, lock_dir, market).run()
    ended = jobs.get(job.job_id)
    assert ended.state is JobState.INTERRUPTED and ended.exit_code == 3
    assert ended.outcome["reason"] == "worker_exited"


class EndingMarket(Market):
    """A market that closes what a dead worker left open (and may fail doing it)."""

    def __init__(self, *args, raises: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self.raises = raises
        self.ended_jobs: list[tuple[str, JobState]] = []

    def ended(self, job: Job) -> None:
        self.ended_jobs.append((job.job_id, job.state))
        if self.raises:
            raise RuntimeError("manifest busy")


@pytest.mark.parametrize("raises", [False, True])
def test_the_market_hears_of_each_ended_job_before_it_closes(tmp_path, raises):
    jobs, lock_dir = Jobs(tmp_path / "jobs.db"), tmp_path / "locks"
    market = EndingMarket(jobs.path, lock_dir, raises=raises)
    crashed, finished = jobs.submit("k", {"crash": True}), jobs.submit("k")
    _executor(jobs, lock_dir, market).run()
    assert sorted(market.ended_jobs) == sorted(
        [(crashed.job_id, JobState.RUNNING), (finished.job_id, JobState.RUNNING)]
    )
    assert jobs.get(crashed.job_id).state is JobState.INTERRUPTED
    assert jobs.get(finished.job_id).state is JobState.DONE


def test_a_job_whose_worker_cannot_be_prepared_is_rejected(tmp_path):
    jobs, lock_dir = Jobs(tmp_path / "jobs.db"), tmp_path / "locks"
    job = jobs.submit("k")
    _executor(jobs, lock_dir, Market(tmp_path / "jobs.db", lock_dir, fail=True)).run()
    rejected = jobs.get(job.job_id)
    assert rejected.state is JobState.REJECTED and rejected.outcome["reason"] == "prepare_failed"


def _span(jobs: Jobs, job: Job) -> tuple[float, float]:
    outcome = jobs.get(job.job_id).outcome
    return outcome["started"], outcome["ended"]


def test_conflicting_jobs_take_turns_and_others_run_together(lake):
    jobs, lock_dir, market = lake
    writes = [jobs.submit("k", {"sleep": 0.6}, exclusion="w") for _ in range(2)]
    reads = [jobs.submit("k", {"sleep": 0.6}) for _ in range(2)]
    _executor(jobs, lock_dir, market, max_workers=4).run()
    (a0, a1), (b0, b1) = _span(jobs, writes[0]), _span(jobs, writes[1])
    assert a1 <= b0 or b1 <= a0
    (c0, c1), (d0, d1) = _span(jobs, reads[0]), _span(jobs, reads[1])
    assert c0 < d1 and d0 < c1


def test_a_waiting_job_is_not_passed_by_a_later_one_it_conflicts_with(lake):
    jobs, lock_dir, market = lake
    reading = jobs.submit("k", {"sleep": 0.8}, exclusion="r")
    whole_lake = jobs.submit("k", {"sleep": 0.1}, exclusion="lake")
    later = jobs.submit("k", {"sleep": 0.1}, exclusion="other")
    _executor(jobs, lock_dir, market, max_workers=3).run()
    assert _span(jobs, reading)[1] <= _span(jobs, whole_lake)[0]
    assert _span(jobs, whole_lake)[1] <= _span(jobs, later)[0]


def test_a_blocked_job_waits_until_the_market_lets_it_go(lake):
    jobs, lock_dir, market = lake
    job = jobs.submit("k")
    market.blocked_ids.add(job.job_id)
    thread, _result = _in_thread(_executor(jobs, lock_dir, market))
    time.sleep(0.5)
    assert jobs.get(job.job_id).state is JobState.QUEUED
    market.blocked_ids.clear()
    thread.join(30)
    assert jobs.get(job.job_id).state is JobState.DONE


def test_a_cancelled_job_stops_itself(lake):
    jobs, lock_dir, market = lake
    job = jobs.submit("k", {"sleep": 60})
    thread, _result = _in_thread(_executor(jobs, lock_dir, market))
    _wait(lambda: job_alive(lock_dir, job.job_id))
    jobs.request_cancel(job.job_id, by="test")
    thread.join(30)
    ended = jobs.get(job.job_id)
    assert ended.state is JobState.INTERRUPTED and ended.outcome["reason"] == "cancelled"


def test_a_worker_that_ignores_the_cancel_is_terminated(lake):
    jobs, lock_dir, market = lake
    job = jobs.submit("k", {"sleep": 60, "stubborn": True})
    thread, _result = _in_thread(_executor(jobs, lock_dir, market, cancel_grace=0.5))
    _wait(lambda: job_alive(lock_dir, job.job_id))
    started = time.monotonic()
    jobs.request_cancel(job.job_id)
    thread.join(30)
    assert time.monotonic() - started < 20
    assert jobs.get(job.job_id).state is JobState.INTERRUPTED


EXECUTOR = """
import sys
sys.path.insert(0, sys.argv[1])
from helper import Market
from equitylake_core.app.executor import Executor
from equitylake_core.app.jobs import Jobs
db, lock_dir = sys.argv[2:4]
Executor(Jobs(db), lock_dir, Market(db, lock_dir), idle_exit=30, poll=0.05).run()
"""


def _write_helper(tmp_path: Path) -> None:
    import inspect

    source = "from __future__ import annotations\nimport sys\nfrom equitylake_core.app.executor import WorkerLaunch\n"
    source += f"WORKER = {WORKER!r}\n" + inspect.getsource(Market)
    (tmp_path / "helper.py").write_text(source, encoding="utf-8")


def test_workers_stop_when_their_executor_is_killed_and_the_next_one_closes_the_job(lake, tmp_path):
    jobs, lock_dir, market = lake
    _write_helper(tmp_path)
    job = jobs.submit("k", {"sleep": 120})
    executor = subprocess.Popen(
        [sys.executable, "-c", EXECUTOR, str(tmp_path), str(jobs.path), str(lock_dir)]
    )
    try:
        _wait(lambda: job_alive(lock_dir, job.job_id))
        if IS_WINDOWS:
            executor.kill()
        else:
            os.kill(executor.pid, signal.SIGKILL)
        executor.wait(10)
        # The worker sees its pipe close and interrupts itself.
        _wait(lambda: not job_alive(lock_dir, job.job_id))
    finally:
        if executor.poll() is None:
            executor.kill()
    assert jobs.get(job.job_id).state is JobState.RUNNING
    assert shown_state(jobs.get(job.job_id), lock_dir) is JobState.INTERRUPTED
    next_market = EndingMarket(jobs.path, lock_dir)
    _executor(jobs, lock_dir, next_market).run()
    ended = jobs.get(job.job_id)
    assert ended.state is JobState.INTERRUPTED and ended.outcome["reason"] == "executor_exited"
    assert next_market.ended_jobs == [(job.job_id, JobState.RUNNING)]


def test_a_job_left_running_by_another_executor_still_holds_back_its_conflicts(lake):
    jobs, lock_dir, market = lake
    left = jobs.submit("k", {"sleep": 1.0}, exclusion="w")
    jobs.claim(left.job_id)
    # Started by an executor that is gone: no parent pipe, followed by its lock alone.
    orphan = subprocess.Popen(
        [sys.executable, "-c", WORKER, str(jobs.path), str(lock_dir), left.job_id],
        env={k: v for k, v in os.environ.items() if k != "EQUITYLAKE_PARENT_PIPE"},
    )
    _wait(lambda: job_alive(lock_dir, left.job_id))
    after = jobs.submit("k", {"sleep": 0}, exclusion="w")
    _executor(jobs, lock_dir, market).run()
    orphan.wait(10)
    assert jobs.get(left.job_id).state is JobState.DONE
    assert _span(jobs, left)[1] <= _span(jobs, after)[0]


def test_newer_code_takes_over_once_the_running_work_is_done(lake, tmp_path):
    jobs, lock_dir, market = lake
    marker = tmp_path / "started"
    launcher = [sys.executable, "-c", f"open({str(marker)!r}, 'w').close()"]
    # Long enough that the newer job is queued while this one still runs.
    running = jobs.submit("k", {"sleep": 3}, code_version="v1")
    executor = _executor(jobs, lock_dir, market, code_version="v1")
    thread, result = _in_thread(executor)
    _wait(lambda: jobs.get(running.job_id).state is JobState.RUNNING)
    newer = jobs.submit("k", {}, code_version="v2", launcher=launcher)
    thread.join(30)
    assert result == ["handover"]
    assert jobs.get(running.job_id).state is JobState.DONE
    assert jobs.get(newer.job_id).state is JobState.QUEUED
    _wait(marker.exists)


# -- the submitter's environment ----------------------------------------------------


def test_a_jobs_environment_is_private_and_taken_once(tmp_path):
    from equitylake_core.app.jobs import job_env_path, take_job_env, write_job_env

    path = write_job_env(tmp_path, "abc", {"TOKEN": "secret"})
    if not IS_WINDOWS:
        assert path.stat().st_mode & 0o777 == 0o600
    assert take_job_env(tmp_path, "abc") == {"TOKEN": "secret"}
    assert not job_env_path(tmp_path, "abc").exists()
    assert take_job_env(tmp_path, "abc") is None


def test_the_worker_gets_the_environment_its_submitter_left(lake, tmp_path):
    from equitylake_core.app.jobs import job_env_path, take_job_env, write_job_env

    jobs, lock_dir, _market = lake
    seen: dict[str, str | None] = {}

    class Taking(Market):
        def worker(self, job: Job) -> WorkerLaunch:
            seen["TOKEN"] = (take_job_env(self.lock_dir, job.job_id) or {}).get("TOKEN")
            return super().worker(job)

    class Ignoring(Market):
        pass

    taken = jobs.submit("k", job_id="taken")
    write_job_env(lock_dir, taken.job_id, {"TOKEN": "secret"})
    _executor(jobs, lock_dir, Taking(jobs.path, lock_dir)).run()
    assert seen == {"TOKEN": "secret"}
    # A market that does not take it still never leaves it behind.
    ignored = jobs.submit("k", job_id="ignored")
    write_job_env(lock_dir, ignored.job_id, {"TOKEN": "secret"})
    _executor(jobs, lock_dir, Ignoring(jobs.path, lock_dir)).run()
    assert not job_env_path(lock_dir, ignored.job_id).exists()


def test_environments_no_queued_job_will_take_are_swept(tmp_path):
    from equitylake_core.app.jobs import job_env_path, sweep_job_envs, write_job_env

    jobs = Jobs(tmp_path / "jobs.db")
    queued, cancelled = jobs.submit("k"), jobs.submit("k")
    jobs.request_cancel(cancelled.job_id)
    for job_id in (queued.job_id, cancelled.job_id, "never-submitted", "fresh"):
        write_job_env(tmp_path, job_id, {"A": "1"})
    old = time.time() - 3600
    for job_id in (queued.job_id, cancelled.job_id, "never-submitted"):
        os.utime(job_env_path(tmp_path, job_id), (old, old))
    assert sweep_job_envs(tmp_path, jobs) == 2
    left = sorted(path.stem for path in (tmp_path / "jobs").glob("*.env"))
    assert left == sorted([queued.job_id, "fresh"])
