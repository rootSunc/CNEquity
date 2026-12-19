"""Strict lock order for the engine's tests: an out-of-order wait raises."""

from equitylake_core.lock import set_strict_lock_order


def pytest_configure(config):
    set_strict_lock_order(True)
