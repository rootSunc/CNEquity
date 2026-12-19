"""Which datasets the running step reads.

The evidence a step's declared inputs are checked against: the run order
can be derived from declared dependencies only once every step is shown to
read nothing it does not declare. The engine opens :func:`tracing` around
each step; the lake's read paths call :func:`note`. A thread a step starts
inherits nothing, so a pool whose work reads the lake submits through
:func:`carry`.
"""

from __future__ import annotations

import contextvars
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

_reads: contextvars.ContextVar[set[str] | None] = contextvars.ContextVar(
    "cnequity_step_reads", default=None
)


def note(dataset: str) -> None:
    """Count *dataset* as read by the step running here, if one is."""
    found = _reads.get()
    if found is not None:
        found.add(dataset)


@contextmanager
def tracing() -> Iterator[set[str]]:
    """Collect the datasets read inside the block (and in threads it :func:`carry`-s)."""
    found: set[str] = set()
    token = _reads.set(found)
    try:
        yield found
    finally:
        _reads.reset(token)


def carry(fn: Callable[..., Any]) -> Callable[..., Any]:
    """*fn*, run in a copy of the caller's context: for work handed to another thread."""
    context = contextvars.copy_context()

    def run(*args: Any, **kwargs: Any) -> Any:
        return context.copy().run(fn, *args, **kwargs)

    return run
