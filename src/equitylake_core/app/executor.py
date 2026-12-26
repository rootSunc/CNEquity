"""The lake's one executor: it runs the queued jobs, one worker process each.

Whoever wants work done queues a job (:meth:`~equitylake_core.app.jobs.Jobs.submit`)
and makes sure an executor is running (:func:`ensure_executor`). The executor
is the process that holds ``<lock_dir>/executor.lock``; a second one finds the
lock taken and returns at once, so there is never more than one per lake.

It claims queued jobs in order (higher ``priority`` first, then oldest) and
starts a worker process for each, up to ``max_workers`` at a time. A job waits
while it conflicts with a running one (:meth:`Market.conflicts`), or with an
older job still waiting, so a job that needs the lake to itself is not passed
over forever. The worker holds the job's own lock for its whole life
(:func:`job_session`); the executor reads a job as finished when that worker
is gone, and closes it ``done`` when the worker reported an outcome,
``interrupted`` when it did not.

The executor holds each worker's process handle, so it signals the process
it started and no other. A worker it did not start (left by an executor that
died) is followed by the job's lock, or by the recorded pid while that worker
is still starting and has not taken the lock. A worker learns its executor is
gone when the pipe on its stdin closes, and stops itself.

Cancelling a running job is asked on its row (:meth:`Jobs.request_cancel`);
the worker sees it and interrupts itself. A worker that has not stopped after
``cancel_grace`` seconds is terminated, and killed ``kill_grace`` seconds
after that.

An executor leaves when nothing has been queued or running for ``idle_exit``
seconds. When the newest queued job was submitted by different code
(``code_version``), it stops starting jobs, lets its workers finish, and hands
over: it exits and starts the newer submitter's executor (``launcher``).
"""

from __future__ import annotations

import contextlib
import logging
import os
import secrets
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Protocol

from equitylake_core.app.jobs import (
    EXECUTOR_LOCK,
    SELF_RUNNER,
    Job,
    Jobs,
    JobState,
    executor_alive,
    job_alive,
    job_env_path,
    job_lock_path,
    sweep_job_envs,
    worker_present,
)
from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock
from equitylake_core.lock_domain import record_kernel

__all__ = [
    "detached",
    "ensure_executor",
    "Executor",
    "job_session",
    "JobCancelled",
    "Market",
    "PARENT_PIPE_ENV",
    "run_here",
    "WorkerLaunch",
]

logger = logging.getLogger(__name__)

IS_WINDOWS = sys.platform == "win32"

#: Set in a worker's environment when its stdin is the pipe from its executor.
PARENT_PIPE_ENV = "EQUITYLAKE_PARENT_PIPE"

#: How long a worker whose executor is gone keeps going after interrupting
#: itself, before it exits outright. A job left running with no executor would
#: otherwise hold the next executor's conflicting jobs back for as long as it
#: takes.
ORPHAN_GRACE_SECONDS = 120.0

#: How often the executor removes environment files no queued job will take.
ENV_SWEEP_SECONDS = 60.0


@dataclass(frozen=True)
class WorkerLaunch:
    """How to start the worker for one job."""

    argv: Sequence[str]
    #: The worker's whole environment; ``None`` inherits the executor's.
    env: Mapping[str, str] | None = None
    cwd: str | None = None


class Market(Protocol):
    """What the executor asks the market about its jobs.

    A market may also define ``ended(job)``: called once *job*'s worker is
    known gone, before the job is closed, so the market can close what the
    worker left open (its runs) without waiting out a grace period. An error
    there is logged and the job closes anyway.
    """

    def conflicts(self, a: Job, b: Job) -> bool:
        """Whether *a* and *b* must not run at the same time (symmetric)."""
        ...

    def blocked(self, job: Job) -> bool:
        """Whether *job* must wait now for something outside the queue."""
        ...

    def worker(self, job: Job) -> WorkerLaunch:
        """The command that does *job*; it enters :func:`job_session` first.

        The environment its submitter left (:func:`~equitylake_core.app.jobs.write_job_env`)
        is the market's to take here with :func:`~equitylake_core.app.jobs.take_job_env`;
        the executor deletes it once this returns.
        """
        ...


def detached() -> dict:
    """``Popen`` arguments for a process that outlives its parent's terminal."""
    if IS_WINDOWS:
        flags = subprocess.CREATE_NEW_PROCESS_GROUP | getattr(subprocess, "CREATE_NO_WINDOW", 0)
        return {"creationflags": flags}
    return {"start_new_session": True}


def ensure_executor(
    lock_dir: Path | str,
    launcher: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | None = None,
    log: Path | str | None = None,
) -> bool:
    """Start an executor with *launcher* unless one is running; True when one was started.

    Two callers may both start one; the second finds the lock taken and exits.
    """
    if executor_alive(lock_dir):
        return False
    return _spawn_executor(launcher, env=env, cwd=cwd, log=log)


def _spawn_executor(
    launcher: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | None = None,
    log: Path | str | None = None,
) -> bool:
    if not launcher:
        return False
    with contextlib.ExitStack() as stack:
        out: int | IO = subprocess.DEVNULL
        if log is not None:
            Path(log).parent.mkdir(parents=True, exist_ok=True)
            out = stack.enter_context(open(log, "ab"))
        try:
            process = subprocess.Popen(
                list(launcher),
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=out,
                env=None if env is None else dict(env),
                cwd=cwd,
                **detached(),
            )
        except OSError:
            logger.exception("could not start an executor: %s", list(launcher))
            return False
    # Reap it when it exits, so it is never left a zombie under a long-lived caller.
    threading.Thread(target=process.wait, name="executor-reap", daemon=True).start()
    return True


@dataclass
class _Worker:
    job: Job
    process: subprocess.Popen
    handles: list[IO] = field(default_factory=list)
    terminated_at: float | None = None
    killed: bool = False


class Executor:
    """Run *jobs*' queue for one lake until it has been idle for ``idle_exit`` seconds."""

    def __init__(
        self,
        jobs: Jobs,
        lock_dir: Path | str,
        market: Market,
        *,
        code_version: str = "",
        max_workers: int = 3,
        idle_exit: float = 600.0,
        poll: float = 0.25,
        cancel_grace: float = 60.0,
        kill_grace: float = 30.0,
    ):
        if max_workers < 1:
            raise ValueError("max_workers must be at least 1")
        self.jobs = jobs
        self.lock_dir = Path(lock_dir)
        self.market = market
        self.code_version = code_version
        self.max_workers = max_workers
        self.idle_exit = idle_exit
        self.poll = poll
        self.cancel_grace = cancel_grace
        self.kill_grace = kill_grace
        self._workers: dict[str, _Worker] = {}
        #: Running jobs whose worker this executor did not start.
        self._orphans: dict[str, Job] = {}

    # -- the loop ------------------------------------------------------------------

    def run(self) -> str:
        """Work until idle; ``"busy"`` when another executor holds the lock.

        Returns ``"idle"`` or ``"handover"`` otherwise. Handing over starts the
        newer executor after this one's lock is released.
        """
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        handover: Job | None = None
        try:
            with exclusive_lock(
                self.lock_dir / EXECUTOR_LOCK,
                blocking=False,
                record_holder=True,
                level=LockLevel.EXECUTOR,
            ):
                record_kernel(self.lock_dir)
                handover = self._work()
        except LockUnavailable:
            return "busy"
        if handover is None:
            return "idle"
        logger.info(
            "handing over to the executor of %s (job %s)", handover.code_version, handover.job_id
        )
        _spawn_executor(handover.launcher)
        return "handover"

    def _work(self) -> Job | None:
        self._adopt()
        quiet_since = time.monotonic()
        swept_at = -ENV_SWEEP_SECONDS
        try:
            while True:
                try:
                    if time.monotonic() - swept_at >= ENV_SWEEP_SECONDS:
                        sweep_job_envs(self.lock_dir, self.jobs)
                        swept_at = time.monotonic()
                    self._reap()
                    self._adopt()
                    self._stop_cancelled()
                    handover = self._handover()
                    if handover is None:
                        self._dispatch()
                    busy = bool(self._workers or self._orphans)
                    if not busy and handover is not None:
                        return handover
                    if busy or self._runnable():
                        quiet_since = time.monotonic()
                    elif time.monotonic() - quiet_since >= self.idle_exit:
                        return None
                except Exception:  # noqa: BLE001
                    # A database that stays busy past its timeout must not end
                    # the executor: its workers would stop with it.
                    logger.exception("executor pass failed; trying again")
                    quiet_since = time.monotonic()
                time.sleep(self.poll)
        finally:
            for worker in self._workers.values():
                # Our workers see their stdin close and stop themselves.
                self._close_handles(worker)

    # -- starting ------------------------------------------------------------------

    def _runnable(self) -> list[Job]:
        """Queued jobs this executor would start (not the ones that run themselves)."""
        return [job for job in self.jobs.queue() if not job.runs_itself]

    def _dispatch(self) -> None:
        running = [worker.job for worker in self._workers.values()] + list(self._orphans.values())
        waiting: list[Job] = []
        for job in self.jobs.queue():
            if job.runs_itself:
                # Its submitter starts it; later jobs that conflict wait for it.
                waiting.append(job)
                continue
            if sum(not other.runs_itself for other in running) >= self.max_workers:
                return
            if (
                any(self.market.conflicts(job, other) for other in running)
                or any(self.market.conflicts(job, other) for other in waiting)
                or self.market.blocked(job)
            ):
                waiting.append(job)
                continue
            # Checked again in the claim itself: a job that runs itself may
            # have started since the list was read.
            if not self.jobs.claim(
                job.job_id, conflicts=self.market.conflicts, lock_dir=self.lock_dir
            ):
                waiting.append(job)
                continue
            claimed = self.jobs.get(job.job_id)
            if claimed is None:
                continue
            if self._start(claimed):
                running.append(claimed)

    def _start(self, job: Job) -> bool:
        try:
            launch = self.market.worker(job)
        except Exception as exc:  # noqa: BLE001 — a bad job must not stop the executor
            logger.exception("job %s: could not prepare its worker", job.job_id)
            self.jobs.close(job.job_id, JobState.REJECTED, outcome=_reason("prepare_failed", exc))
            return False
        finally:
            # The submitter's environment is for this start only (the market
            # takes it with take_job_env); never leave its credentials behind.
            with contextlib.suppress(OSError):
                job_env_path(self.lock_dir, job.job_id).unlink()
        handles: list[IO] = []
        try:
            out = _log_handle(job.log_out, handles)
            err = _log_handle(job.log_err, handles) if job.log_err != job.log_out else out
            env = dict(os.environ if launch.env is None else launch.env)
            env[PARENT_PIPE_ENV] = "stdin"
            process = subprocess.Popen(
                list(launch.argv),
                stdin=subprocess.PIPE,
                stdout=out,
                stderr=err,
                env=env,
                cwd=launch.cwd,
                **detached(),
            )
        except OSError as exc:
            for handle in handles:
                handle.close()
            logger.error("job %s: could not start its worker: %s", job.job_id, exc)
            self.jobs.close(job.job_id, JobState.REJECTED, outcome=_reason("start_failed", exc))
            return False
        self.jobs.started(job.job_id, process.pid)
        self._workers[job.job_id] = _Worker(job, process, handles)
        logger.info("job %s (%s): worker %s started", job.job_id, job.kind, process.pid)
        return True

    # -- ending --------------------------------------------------------------------

    def _reap(self) -> None:
        for job_id, worker in list(self._workers.items()):
            code = worker.process.poll()
            if code is None:
                continue
            self._close_handles(worker)
            del self._workers[job_id]
            self._finish(job_id, code, cancelled=worker.terminated_at is not None)

    def _adopt(self) -> None:
        """Follow running jobs this executor did not start, and close the dead ones.

        Those are a dead executor's workers, and jobs that run themselves; a
        job that runs itself whose submitter left while it waited is cancelled.
        """
        listed = self.jobs.list(states=[JobState.RUNNING, JobState.QUEUED], limit=None)
        # A job that runs itself closes its own row; forget it once it has.
        running = {job.job_id for job in listed if job.state is JobState.RUNNING}
        for job_id in [job_id for job_id in self._orphans if job_id not in running]:
            del self._orphans[job_id]
        for job in listed:
            if job.job_id in self._workers:
                continue
            if job.state is JobState.QUEUED:
                if job.runs_itself and not job_alive(self.lock_dir, job.job_id):
                    self.jobs.cancel_abandoned(job.job_id)
                continue
            if worker_present(job, self.lock_dir):
                self._orphans[job.job_id] = job
            else:
                self._orphans.pop(job.job_id, None)
                reason = "worker_exited" if job.runs_itself else "executor_exited"
                self._finish(job.job_id, None, cancelled=False, reason=reason)

    def _finish(
        self, job_id: str, code: int | None, *, cancelled: bool, reason: str = "worker_exited"
    ) -> None:
        job = self.jobs.get(job_id)
        if job is None or job.state is not JobState.RUNNING:
            return
        ended = getattr(self.market, "ended", None)
        if ended is not None:
            try:
                ended(job)
            except Exception:  # noqa: BLE001 — the job still has to close
                logger.exception("job %s: the market could not close what it left open", job_id)
        if job.outcome is not None:
            self.jobs.close(job_id, JobState.DONE, exit_code=code)
        else:
            why = "cancelled" if cancelled or job.cancel_requested else reason
            self.jobs.close(
                job_id,
                JobState.INTERRUPTED,
                exit_code=code,
                outcome={"reason": why, "exit_code": code},
            )
        logger.info("job %s ended (exit %s)", job_id, code)

    @staticmethod
    def _close_handles(worker: _Worker) -> None:
        with contextlib.suppress(OSError):
            if worker.process.stdin is not None:
                worker.process.stdin.close()
        for handle in worker.handles:
            handle.close()
        worker.handles.clear()

    # -- cancelling ----------------------------------------------------------------

    def _stop_cancelled(self) -> None:
        if not self._workers:
            return
        now = time.monotonic()
        for job_id, worker in self._workers.items():
            job = self.jobs.get(job_id)
            if job is None or not job.cancel_requested:
                continue
            if worker.terminated_at is None:
                # The worker interrupts itself on seeing the request; give it time.
                requested = _age_seconds(job.cancel_requested_at)
                if requested >= self.cancel_grace:
                    _terminate(worker.process)
                    worker.terminated_at = now
            elif not worker.killed and now - worker.terminated_at >= self.kill_grace:
                _kill(worker.process)
                worker.killed = True

    # -- handing over --------------------------------------------------------------

    def _handover(self) -> Job | None:
        """The newest queued job, when newer code than ours submitted it."""
        queue = self._runnable()
        if not queue:
            return None
        newest = max(queue, key=lambda job: job.created_at)
        if newest.code_version and newest.code_version != self.code_version and newest.launcher:
            return newest
        return None


def _reason(reason: str, exc: BaseException) -> dict:
    return {"reason": reason, "message": f"{type(exc).__name__}: {exc}"}


def _log_handle(path: str | None, handles: list[IO]) -> int | IO:
    if not path:
        return subprocess.DEVNULL
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    handle = open(path, "ab")
    handles.append(handle)
    return handle


def _age_seconds(stamp: str | None) -> float:
    from datetime import UTC, datetime

    if not stamp:
        return 0.0
    try:
        then = datetime.fromisoformat(stamp)
    except ValueError:
        return 0.0
    if then.tzinfo is None:
        then = then.replace(tzinfo=UTC)
    return (datetime.now(UTC) - then).total_seconds()


def _terminate(process: subprocess.Popen) -> None:
    """End a worker and what it started; it is ours and unreaped, so its pid is its own."""
    if IS_WINDOWS:
        # Windows has no graceful step for a console-less process group: end the tree.
        subprocess.run(
            ["taskkill", "/T", "/F", "/PID", str(process.pid)],
            capture_output=True,
            check=False,
            timeout=30,
        )
        return
    with contextlib.suppress(OSError):
        os.killpg(process.pid, signal.SIGTERM)


def _kill(process: subprocess.Popen) -> None:
    if IS_WINDOWS:
        _terminate(process)
        return
    with contextlib.suppress(OSError):
        os.killpg(process.pid, signal.SIGKILL)


# -- a job its submitter runs ---------------------------------------------------------


class JobCancelled(Exception):
    """A job that was to run here was cancelled while it waited its turn."""

    def __init__(self, job: Job | None):
        super().__init__(f"job {job.job_id if job else '?'} was cancelled before it started")
        self.job = job


@contextlib.contextmanager
def run_here(
    jobs: Jobs,
    lock_dir: Path | str,
    kind: str,
    payload: Mapping[str, object] | None = None,
    *,
    conflicts: Callable[[Job, Job], bool],
    blocked: Callable[[Job], bool] | None = None,
    waiting: Callable[[Job, list[Job], bool], None] | None = None,
    exclusion: str = "",
    priority: int = 0,
    requested_by: str = "",
    code_version: str = "",
    logs: tuple[str | None, str | None] = (None, None),
    poll: float = 0.5,
) -> Iterator[Job]:
    """Queue a job that this process runs, wait for its turn, and yield it running.

    For work a person started in a terminal: it keeps the terminal's output,
    prompts and environment, and still takes its turn with the executor's
    jobs by the same rules (:meth:`Market.conflicts`, then *blocked*), in the
    same queue. The executor never starts it; it only holds back what
    conflicts with it. *waiting* hears what the job waits for whenever that
    changes: the jobs ahead of it, and whether *blocked* holds it.

    The job's lock is held from before the row exists until the job is
    closed, so a submitter that dies (waiting or working) is noticed at once.
    Ctrl-C while waiting cancels the job and is raised again; a job cancelled
    by someone else while it waits raises :class:`JobCancelled`. While the
    body runs, a cancel request interrupts the main thread as Ctrl-C would.

    The body reports its outcome (:meth:`Jobs.report`); the job closes
    ``done`` with it, or ``interrupted`` when none was reported. Call this
    from the main thread.
    """
    job_id = secrets.token_hex(16)
    path = job_lock_path(lock_dir, job_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(path, blocking=False, record_holder=True, level=LockLevel.EXECUTOR):
        jobs.submit(
            kind,
            payload,
            exclusion=exclusion,
            priority=priority,
            requested_by=requested_by,
            code_version=code_version,
            logs=logs,
            job_id=job_id,
            runner=SELF_RUNNER,
        )
        try:
            _wait_turn(jobs, lock_dir, job_id, conflicts, blocked, waiting, poll)
        except BaseException:
            jobs.request_cancel(job_id, by="submitter")
            raise
        jobs.started(job_id, os.getpid())
        stop, cancelling = threading.Event(), threading.Event()
        threading.Thread(
            target=_watch_job,
            args=(jobs, job_id, min(poll, 1.0), stop, threading.Event(), cancelling),
            name="job-watch",
            daemon=True,
        ).start()
        error: BaseException | None = None
        try:
            job = jobs.get(job_id)
            assert job is not None
            with _cancel_heard(cancelling):
                yield job
        except BaseException as exc:
            error = exc
            raise
        finally:
            stop.set()
            _close_own(jobs, job_id, error)
    with contextlib.suppress(OSError):
        path.unlink()


@contextlib.contextmanager
def _cancel_heard(cancelling: threading.Event) -> Iterator[None]:
    """Let a cancel through where SIGINT is ignored; a Ctrl-C stays ignored.

    A shell starts a script's ``command &`` with SIGINT ignored, so that Ctrl-C
    ends only what runs in the foreground. The cancel arrives by that signal
    too, and was ignored with it.
    """
    main = threading.current_thread() is threading.main_thread()
    if not main or signal.getsignal(signal.SIGINT) is not signal.SIG_IGN:
        yield
        return

    def handler(_signum: int, _frame: object) -> None:
        if cancelling.is_set():
            raise KeyboardInterrupt

    signal.signal(signal.SIGINT, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)


def _wait_turn(
    jobs: Jobs,
    lock_dir: Path | str,
    job_id: str,
    conflicts: Callable[[Job, Job], bool],
    blocked: Callable[[Job], bool] | None,
    waiting: Callable[[Job, list[Job], bool], None] | None,
    poll: float,
) -> None:
    told: tuple | None = None
    while True:
        job = jobs.get(job_id)
        if job is None or job.state is not JobState.QUEUED:
            raise JobCancelled(job)
        held = bool(blocked and blocked(job))
        if not held and jobs.claim(job_id, conflicts=conflicts, lock_dir=lock_dir):
            return
        if waiting is not None:
            ahead = jobs.blockers(job_id, conflicts, lock_dir)
            if not ahead and not held:
                continue  # what held it back ended just now; claim again
            now = (held, tuple(other.job_id for other in ahead))
            if now != told:
                waiting(job, ahead, held)
                told = now
        time.sleep(poll)


def _close_own(jobs: Jobs, job_id: str, error: BaseException | None) -> None:
    job = jobs.get(job_id)
    if job is None or job.state is not JobState.RUNNING:
        return
    if job.outcome is not None:
        jobs.close(job_id, JobState.DONE, exit_code=job.outcome.get("exit_code"))
        return
    if job.cancel_requested:
        reason = "cancelled"
    elif isinstance(error, KeyboardInterrupt):
        reason = "interrupted"
    else:
        reason = "worker_exited"
    outcome: dict[str, object] = {"reason": reason}
    if error is not None and not isinstance(error, KeyboardInterrupt):
        outcome["message"] = f"{type(error).__name__}: {error}"
    jobs.close(job_id, JobState.INTERRUPTED, outcome=outcome)


# -- the worker's side ----------------------------------------------------------------


@contextlib.contextmanager
def job_session(
    jobs: Jobs, lock_dir: Path | str, job_id: str, *, poll: float = 1.0
) -> Iterator[None]:
    """Hold *job_id*'s lock while the worker works, and stop on a cancel or a lost executor.

    Raises :class:`~equitylake_core.lock.LockUnavailable` when another worker
    already holds the job. A cancel request, or the executor's pipe closing,
    interrupts the main thread (as Ctrl-C would). A worker whose executor is
    gone exits outright :data:`ORPHAN_GRACE_SECONDS` after that.
    """
    path = job_lock_path(lock_dir, job_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    stop, cancelling = threading.Event(), threading.Event()
    with exclusive_lock(path, blocking=False, record_holder=True, level=LockLevel.EXECUTOR):
        path.with_suffix(".started").write_text("", encoding="utf-8")
        parent_gone = threading.Event()
        if os.environ.get(PARENT_PIPE_ENV) == "stdin":
            pipe_fd = _keep_parent_pipe()
            threading.Thread(
                target=_watch_parent,
                args=(parent_gone, pipe_fd),
                name="executor-pipe",
                daemon=True,
            ).start()
        threading.Thread(
            target=_watch_job,
            args=(jobs, job_id, poll, stop, parent_gone, cancelling),
            name="job-watch",
            daemon=True,
        ).start()
        try:
            with _cancel_heard(cancelling):
                yield
        finally:
            stop.set()
    with contextlib.suppress(OSError):
        path.unlink()


def _keep_parent_pipe() -> int:
    """Move the executor pipe off stdin so a child process does not inherit it.

    The watcher still sees the executor close the pipe. Stdin becomes the null
    device: a console job does not read commands from it, and a child that
    inherited the pipe could stall on Windows before it ran.
    """
    pipe_fd = os.dup(0)
    os.set_inheritable(pipe_fd, False)
    null_fd = os.open(os.devnull, os.O_RDONLY)
    try:
        os.dup2(null_fd, 0)
    finally:
        os.close(null_fd)
    return pipe_fd


def _watch_parent(gone: threading.Event, fd: int = 0) -> None:
    # The raw descriptor, not ``sys.stdin.buffer``: a daemon thread blocked in
    # the buffered reader holds its lock, and the interpreter aborts at exit
    # when it cannot take that lock back.
    try:
        while os.read(fd, 65536):
            pass
    except OSError:
        pass
    finally:
        if fd != 0:
            with contextlib.suppress(OSError):
                os.close(fd)
    gone.set()


def _watch_job(
    jobs: Jobs,
    job_id: str,
    poll: float,
    stop: threading.Event,
    parent_gone: threading.Event,
    cancelling: threading.Event,
) -> None:
    while not stop.wait(poll):
        if parent_gone.is_set():
            logger.warning("job %s: its executor is gone; stopping", job_id)
            cancelling.set()
            _interrupt_main()
            if not stop.wait(ORPHAN_GRACE_SECONDS):
                os._exit(130)
            return
        try:
            job = jobs.get(job_id)
        except Exception:  # noqa: BLE001 — a busy database is asked again next poll
            continue
        if job is not None and job.cancel_requested:
            logger.info("job %s: cancel requested by %s", job_id, job.cancel_requested_by or "?")
            cancelling.set()
            _interrupt_main()
            return


def _interrupt_main() -> None:
    """Ctrl-C for the main thread, waking it from a blocking call.

    ``_thread.interrupt_main`` only sets the flag: a main thread asleep in a
    read or a sleep would not notice until that call returned. On POSIX a real
    SIGINT sent to the main thread interrupts the call. Windows has no
    per-thread signal; raising SIGINT runs the C handler, which also sets the
    event Python's sleeps wait on. A call it cannot wake is ended by the
    executor's terminate step.
    """
    if hasattr(signal, "pthread_kill"):
        main = threading.main_thread().ident
        if main is not None:
            signal.pthread_kill(main, signal.SIGINT)
    else:
        signal.raise_signal(signal.SIGINT)
