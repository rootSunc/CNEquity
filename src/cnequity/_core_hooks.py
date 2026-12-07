"""Install cnequity's callbacks into ``equitylake_core.hooks``.

Imported by ``cnequity/__init__``, so every process that uses cnequity has
them before any core lock, pacer or cooldown runs. Each callback imports its
module on first call: importing cnequity stays cheap, and ``cnequity.domain``
(which loads the dataset registry) is not pulled in until a request is made.
"""

from __future__ import annotations

from typing import Any

from equitylake_core import hooks


def _redact(text: str) -> str:
    from cnequity.terminal_log import configured_log_secrets, redact_log_text

    return redact_log_text(text, configured_log_secrets())


def _holder_activity() -> str | None:
    from cnequity.progress import current_step

    return current_step()


def _step_scope(name: str) -> Any:
    from cnequity.progress import step_scope

    return step_scope(name)


def _wait_scope(label: str, describe: Any = None) -> Any:
    from cnequity.progress import wait_scope

    return wait_scope(label, describe)


def _record_route(source: str, event: str) -> None:
    from cnequity.domain.request_meter import record_source_route

    record_source_route(source, event)


def _source_family(source: str) -> str:
    from cnequity.domain.source_routes import source_family

    return source_family(source)


def _run_busy(name: str) -> str | None:
    from cnequity.orchestrator.run_lock import lock_busy_message

    return lock_busy_message(name)


hooks.install(
    redact=_redact,
    holder_activity=_holder_activity,
    step_scope=_step_scope,
    wait_scope=_wait_scope,
    record_route=_record_route,
    source_family=_source_family,
    upgrade_command=lambda: "`cne upgrade --apply`",
    run_busy=_run_busy,
    status_command=lambda: "`cne status`",
)
