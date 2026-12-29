"""A lake's job executor in a thread of the test process.

Production starts the executor as its own process, which starts each worker.
A test that must change how the worker runs (freeze its clock, say) cannot
reach a process two levels down, so it runs the executor here instead and
rewrites the worker command on the way out.
"""

from __future__ import annotations

import threading
from collections.abc import Callable

from cnequity.ops import executor as cn_executor
from cnequity.ops.environment import code_version
from cnequity.ops.records import jobs_for, lock_dir
from equitylake_core.app.executor import Executor, WorkerLaunch


def executor_in_thread(monkeypatch, rewrite: Callable[[WorkerLaunch], WorkerLaunch]) -> None:
    """Replace starting an executor process with an executor thread using *rewrite*."""

    def start(config, config_path, setup_root=None) -> bool:
        if cn_executor.running(config, setup_root):
            return False
        table = jobs_for(config, setup_root)
        market = cn_executor.CNMarket(config, jobs_path=table.path, setup_root=setup_root)
        original = market.worker
        market.worker = lambda job: rewrite(original(job))  # type: ignore[method-assign]
        executor = Executor(
            table,
            lock_dir(config, setup_root),
            market,
            # Match the submitter even when an editable install has older metadata.
            # A version handover would launch another executor without the test clock.
            code_version=code_version(),
            idle_exit=2.0,
            poll=0.05,
        )
        threading.Thread(target=executor.run, name="test-executor", daemon=True).start()
        return True

    monkeypatch.setattr(cn_executor, "start", start)


def frozen_worker(script_prelude: str) -> Callable[[WorkerLaunch], WorkerLaunch]:
    """A rewrite that runs *script_prelude* in the worker before the job."""
    script = f"import sys; {script_prelude}; from cnequity.ops.job import main; sys.exit(main())"

    def rewrite(launch: WorkerLaunch) -> WorkerLaunch:
        argv = list(launch.argv)
        assert argv[1:3] == ["-m", "cnequity.ops.job"], argv
        return WorkerLaunch(argv=[argv[0], "-c", script, *argv[3:]], env=launch.env, cwd=launch.cwd)

    return rewrite
