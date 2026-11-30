"""Keep a test's DuckDB connection from taking the whole machine.

DuckDB's own default is about 80% of physical memory and one thread per core.
pytest-xdist gives every worker a fresh interpreter, so each worker inherited
that default. Two pre-push suites of seven workers on a 24GB machine asked for
far more RAM and threads than the machine has; the OS killed the workers and
xdist recorded the deaths as test failures.

``memory_limit`` matches the product's read cap (``2GB``, decimal, as DuckDB
reads it). ``scripts/dev/pre_push_workers.py`` sizes the worker count from the
same cap. This only sets the default a connection opens with: a caller that
passes either setting, or a later ``SET``, keeps its own value, so the code
under test runs with the limits it asks for.
"""

from __future__ import annotations

MEMORY_LIMIT = "2GB"
THREADS = 2
_INSTALLED = "_cne_test_duckdb_bounds"


def install() -> None:
    """Bound connections opened after this returns. Safe to call twice."""
    import duckdb

    if getattr(duckdb, _INSTALLED, False):
        return

    original = duckdb.connect

    def connect(*args, **kwargs):
        config = kwargs.get("config")
        if config is None or isinstance(config, dict):
            merged = dict(config or {})
            merged.setdefault("memory_limit", MEMORY_LIMIT)
            merged.setdefault("threads", THREADS)
            kwargs["config"] = merged
            return original(*args, **kwargs)
        connection = original(*args, **kwargs)
        connection.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        connection.execute("SET threads = ?", [THREADS])
        return connection

    duckdb.connect = connect
    setattr(duckdb, _INSTALLED, True)
    # The module-level connection is created on first use, not via connect().
    try:
        duckdb.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        duckdb.execute("SET threads = ?", [THREADS])
    except duckdb.Error:
        return
