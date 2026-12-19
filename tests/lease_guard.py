"""Strict source-lease checks for the test suite.

A thread or pool task started while its parent holds a source lease inherits
that lease's identity here, so asking for the same lease raises
``LeaseNesting`` at once instead of deadlocking at a cap of one (issue #67).
A lease of one source taken inside another's raises as well. Production code
only warns on the second shape and relies on ``LeaseStalled`` for the rest.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

from equitylake_core import lock, rate_limit

_installed = False


def _carrying(fn, held):
    def run(*args, **kwargs):
        with rate_limit.inherit_slots(held):
            return fn(*args, **kwargs)

    return run


def install() -> None:
    global _installed
    if _installed:
        return
    _installed = True
    rate_limit.set_strict_lease_checks(True)
    lock.set_strict_lock_order(True)

    start = threading.Thread.start
    submit = ThreadPoolExecutor.submit

    def guarded_start(self):
        held = rate_limit.held_slots()
        if held:
            self.run = _carrying(self.run, held)
        return start(self)

    def guarded_submit(self, fn, /, *args, **kwargs):
        held = rate_limit.held_slots()
        if held:
            fn = _carrying(fn, held)
        return submit(self, fn, *args, **kwargs)

    threading.Thread.start = guarded_start
    ThreadPoolExecutor.submit = guarded_submit
