"""Keep a test's DuckDB connection from taking the whole machine.

DuckDB's own default is about 80% of physical memory and one thread per core.
pytest-xdist gives every worker a fresh interpreter, so each worker inherited
that default. Two pre-push suites of seven workers on a 24GB machine asked for
far more RAM and threads than the machine has; the OS killed the workers and
xdist recorded the deaths as test failures.

``memory_limit`` matches the product's read cap (``2GB``, decimal, as DuckDB
reads it). ``scripts/dev/pre_push_workers.py`` sizes the worker count from the
same cap. A caller that passes either setting at ``connect`` keeps its own
value. A later ``SET memory_limit`` or ``SET threads`` cannot raise either one
above the cap: catalog setup and the write/maintenance workloads apply 4GB or
8GB after ``connect``, which is what still killed workers once the connect-time
cap was in place. A later setting below the cap is kept.
"""

from __future__ import annotations

import re

MEMORY_LIMIT = "2GB"
THREADS = 2
_INSTALLED = "_cne_test_duckdb_bounds"
_CAP_BYTES = 2_000_000_000
_UNITS = {
    "b": 1,
    "kb": 1000,
    "mb": 1000**2,
    "gb": 1000**3,
    "tb": 1000**4,
    "kib": 1024,
    "mib": 1024**2,
    "gib": 1024**3,
    "tib": 1024**4,
}
_SIZE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-z]+)\s*$", re.IGNORECASE)
_SET_MEMORY = re.compile(
    r"(?is)^\s*set\s+memory_limit\s*=\s*(?:'([^']*)'|\"([^\"]*)\"|(\?))\s*;?\s*$"
)
_SET_THREADS = re.compile(r"(?is)^\s*set\s+threads\s*=\s*(?:(\d+)|(\?))\s*;?\s*$")


def _bytes(text: str) -> int | None:
    match = _SIZE.match(str(text))
    if match is None:
        return None
    unit = _UNITS.get(match.group(2).lower())
    if unit is None:
        return None
    return int(float(match.group(1)) * unit)


def _parameters(args: tuple, kwargs: dict):
    if args:
        return args[0]
    return kwargs.get("parameters", kwargs.get("params"))


def _replace_first(args: tuple, kwargs: dict, value):
    if args and isinstance(args[0], (list, tuple)):
        updated = [value, *list(args[0])[1:]]
        return (updated, *args[1:]), kwargs
    for key in ("parameters", "params"):
        if key in kwargs and isinstance(kwargs[key], (list, tuple)):
            copied = dict(kwargs)
            copied[key] = [value, *list(kwargs[key])[1:]]
            return args, copied
    return args, kwargs


def _clamp(query, args: tuple, kwargs: dict):
    if not isinstance(query, str):
        return query, args, kwargs
    memory = _SET_MEMORY.match(query)
    if memory is not None:
        quoted = memory.group(1) if memory.group(1) is not None else memory.group(2)
        if quoted is not None:
            size = _bytes(quoted)
            if size is not None and size > _CAP_BYTES:
                return "SET memory_limit = ?", ([MEMORY_LIMIT],), {}
            return query, args, kwargs
        params = _parameters(args, kwargs)
        if isinstance(params, (list, tuple)) and params:
            size = _bytes(params[0]) if isinstance(params[0], str) else None
            if size is not None and size > _CAP_BYTES:
                args, kwargs = _replace_first(args, kwargs, MEMORY_LIMIT)
        return query, args, kwargs
    threads = _SET_THREADS.match(query)
    if threads is not None:
        if threads.group(1) is not None:
            if int(threads.group(1)) > THREADS:
                return f"SET threads = {THREADS}", (), {}
            return query, args, kwargs
        params = _parameters(args, kwargs)
        if isinstance(params, (list, tuple)) and params:
            try:
                asked = int(params[0])
            except (TypeError, ValueError):
                return query, args, kwargs
            if asked > THREADS:
                args, kwargs = _replace_first(args, kwargs, THREADS)
        return query, args, kwargs
    return query, args, kwargs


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

    original_execute = duckdb.DuckDBPyConnection.execute

    def execute(self, query, *args, **kwargs):
        query, args, kwargs = _clamp(query, args, kwargs)
        return original_execute(self, query, *args, **kwargs)

    duckdb.connect = connect
    duckdb.DuckDBPyConnection.execute = execute
    setattr(duckdb, _INSTALLED, True)
    # The module-level connection is created on first use, not via connect().
    try:
        duckdb.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
        duckdb.execute("SET threads = ?", [THREADS])
    except duckdb.Error:
        return
