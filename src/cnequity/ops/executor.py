"""The lake's executor for console and timer jobs.

``python -m cnequity.ops.executor --config PATH`` runs the queue of the lake
*PATH* points to; ``--setup-root DIR`` runs a first-time setup's queue, which
has no lake yet. Whoever queues a job starts one (:func:`start`) when none is
running; it exits after ten idle minutes.

What may run together comes from each job's lock class (:func:`conflicts`).
A write waits while storage maintenance holds the lake, and while a terminal
command outside the queue holds the ingest or schedule locks it would need.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from cnequity import __version__
from cnequity.ops.environment import command_environment
from cnequity.ops.records import WRITE_CLASSES, default_setup_root, jobs_db, lock_dir, logs_dir
from equitylake_core.app.executor import Executor, WorkerLaunch, ensure_executor
from equitylake_core.app.jobs import Job, Jobs, executor_alive, take_job_env
from equitylake_core.lock import LockLevel, LockUnavailable, file_lock, lake_lock_path

logger = logging.getLogger(__name__)

#: Seconds an idle executor waits before it exits (default ten minutes).
IDLE_ENV = "CNE_EXECUTOR_IDLE_SECONDS"

#: Lock classes that only read, or write nothing shared; any number run together.
_FREE = frozenset({"read", "report"})


def conflicts_between(a: str, b: str) -> bool:
    """Whether jobs of lock classes *a* and *b* must not run at the same time."""
    if a in _FREE or b in _FREE:
        return False
    if a not in WRITE_CLASSES or b not in WRITE_CLASSES:
        # An unknown class is kept apart from every writer.
        return True
    if a == b:
        return True
    return "lake-write" in (a, b) or "init" in (a, b)


def _maintenance_held(meta_root: Path) -> bool:
    """Whether storage maintenance holds the lake exclusively."""
    from cnequity.meta_layout import lake_dir

    path = lake_lock_path(lake_dir(meta_root)).with_name("maintenance.lock")
    if not path.exists():
        return False
    try:
        with file_lock(path, timeout=0, shared=True, level=LockLevel.LEAF):
            return False
    except LockUnavailable:
        return True
    except OSError:
        return True


class CNMarket:
    """The executor's questions, answered for one CN lake (or a setup without one)."""

    def __init__(self, config, *, jobs_path: Path, setup_root: Path | None = None):
        self.config = config
        self.jobs_path = jobs_path
        self.setup_root = setup_root

    def conflicts(self, a: Job, b: Job) -> bool:
        return conflicts_between(a.exclusion, b.exclusion)

    def blocked(self, job: Job) -> bool:
        if self.config is None or job.exclusion not in WRITE_CLASSES:
            return False
        if _maintenance_held(Path(self.config.meta_root)):
            return True
        from cnequity.ops.preflight import engine_blockers, scheduler_blockers

        # A terminal command outside the queue; the worker would refuse to start.
        return bool(
            engine_blockers(self.config, job.exclusion)
            or scheduler_blockers(self.config, job.exclusion)
        )

    def ended(self, job: Job) -> None:
        """Close the runs *job*'s dead worker left ``running``, without the usual grace."""
        if self.config is None or not Path(self.config.manifest_path).exists():
            return
        from cnequity.orchestrator.manifest import Manifest

        closed = Manifest(self.config.manifest_path).close_launch_runs(
            job.job_id, locks_root=Path(self.config.meta_root)
        )
        if closed["runs_closed"]:
            logger.info(
                "job %s: closed %d run(s) it left running", job.job_id, closed["runs_closed"]
            )

    def worker(self, job: Job) -> WorkerLaunch:
        payload = job.payload
        # The submitter's environment (its credentials and settings), else ours.
        submitted = take_job_env(lock_dir(self.config, self.setup_root), job.job_id)
        env = command_environment() if submitted is None else submitted
        from cnequity.i18n import ENV_VAR

        if payload.get("language"):
            env[ENV_VAR] = str(payload["language"])
        env["CNE_LAUNCH_ID"] = job.job_id
        env.pop("CNE_SCHEDULER_LOCK_DIR", None)
        if payload.get("scheduler_lock_dir"):
            env["CNE_SCHEDULER_LOCK_DIR"] = str(payload["scheduler_lock_dir"])
        argv = [
            sys.executable,
            "-m",
            "cnequity.ops.job",
            "--jobs",
            str(self.jobs_path),
            "--locks",
            str(lock_dir(self.config, self.setup_root)),
            job.job_id,
        ]
        cwd = payload.get("cwd")
        return WorkerLaunch(argv=argv, env=env, cwd=cwd if cwd and Path(cwd).is_dir() else None)


def launcher(config_path: str | None, setup_root: Path | None) -> list[str]:
    """The command that starts this code's executor for the same lake."""
    argv = [sys.executable, "-m", "cnequity.ops.executor"]
    idle = os.environ.get(IDLE_ENV)
    if idle:
        argv += ["--idle-exit", idle]
    if config_path:
        return [*argv, "--config", str(config_path)]
    assert setup_root is not None
    return [*argv, "--setup-root", str(setup_root)]


def start(config, config_path: str | None, setup_root: Path | None = None) -> bool:
    """Start the lake's executor unless one runs; True when one was started."""
    if config is None and setup_root is None:
        setup_root = default_setup_root()
    return ensure_executor(
        lock_dir(config, setup_root),
        launcher(config_path, setup_root),
        env=command_environment(),
        cwd=os.getcwd(),
        log=logs_dir(config) / "cne-executor.log",
    )


def running(config, setup_root: Path | None = None) -> bool:
    return executor_alive(lock_dir(config, setup_root))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m cnequity.ops.executor", description=__doc__)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--config", type=Path)
    where.add_argument("--setup-root", type=Path)
    parser.add_argument("--max-workers", type=int, default=3)
    parser.add_argument("--idle-exit", type=float, default=600.0)
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s executor[%(process)d] %(levelname)s %(message)s"
    )
    from equitylake_core.files import raise_open_file_limit

    # Workers inherit this process's descriptor limit; launchd starts at 256.
    raise_open_file_limit()
    config = None
    setup_root = None
    if args.config is not None:
        from cnequity.config import load_config

        try:
            config = load_config(args.config)
        except (OSError, ValueError) as exc:
            logger.error("cannot load the config %s (%s)", args.config, type(exc).__name__)
            return 1
    else:
        setup_root = args.setup_root.resolve()
    from cnequity.ops.records import jobs_for

    table: Jobs = jobs_for(config, setup_root)
    outcome = Executor(
        table,
        lock_dir(config, setup_root),
        CNMarket(config, jobs_path=jobs_db(config, setup_root), setup_root=setup_root),
        code_version=__version__,
        max_workers=args.max_workers,
        idle_exit=args.idle_exit,
    ).run()
    logger.info("executor finished: %s", outcome)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
