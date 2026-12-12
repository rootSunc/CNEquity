"""Callbacks an application installs so core modules can report into it.

The core keeps locks, request pacing and cooldowns, but the terminal that shows
progress, the meter that counts requests and the rules that group a market's
sources belong to the application. Each hook here has a default that does
nothing, so the core runs alone; an application calls :func:`install` once at
import with its own callables. Core modules read a hook at call time
(``hooks.redact(text)``), so an install always takes effect.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from typing import Any

__all__ = [
    "holder_activity",
    "install",
    "record_route",
    "redact",
    "run_busy",
    "source_family",
    "status_command",
    "step_scope",
    "upgrade_command",
    "wait_scope",
]


def _no_scope(*_args: Any, **_kwargs: Any) -> contextlib.AbstractContextManager:
    return contextlib.nullcontext()


#: Strip secrets from text that goes into a log or a lock's holder note.
redact: Callable[[str], str] = lambda text: text  # noqa: E731
#: What the calling thread is doing, named in a lock's holder note.
holder_activity: Callable[[], str | None] = lambda: None  # noqa: E731
#: ``step_scope(name)``: count *name* as running while the block runs.
step_scope: Callable[[str], contextlib.AbstractContextManager] = _no_scope
#: ``wait_scope(label, describe=None)``: show why the block is waiting.
wait_scope: Callable[..., contextlib.AbstractContextManager] = _no_scope
#: ``record_route(source, event)``: note an attempted or failed request.
record_route: Callable[[str, str], None] = lambda source, event: None  # noqa: E731
#: The group of sources that share one cooldown and one request ledger.
source_family: Callable[[str], str] = lambda source: str(source).strip().lower()  # noqa: E731
#: The command that upgrades a lake, named when a write is refused for want of one.
upgrade_command: Callable[[], str] = lambda: "the market's upgrade command"  # noqa: E731
#: ``run_busy(name)``: why a named run lock is taken, or None for the plain message.
run_busy: Callable[[str], str | None] = lambda name: None  # noqa: E731
#: The command that shows what a run is doing, named when a lock wait gives up.
status_command: Callable[[], str] = lambda: "the market's status command"  # noqa: E731

_NAMES = frozenset(
    {
        "redact",
        "holder_activity",
        "step_scope",
        "wait_scope",
        "record_route",
        "source_family",
        "upgrade_command",
        "run_busy",
        "status_command",
    }
)


def install(**callbacks: Callable[..., Any]) -> None:
    """Replace the named hooks; an unknown name is an error."""
    unknown = set(callbacks) - _NAMES
    if unknown:
        raise TypeError(f"unknown hooks: {sorted(unknown)}")
    globals().update(callbacks)
