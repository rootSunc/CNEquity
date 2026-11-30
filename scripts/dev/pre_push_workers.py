"""How many pytest-xdist workers one pre-push suite can afford.

See ``tests/_subprocess_guard/duckdb_bounds.py``: a test connection is capped
at 2GB, and the worker budget below is twice that because the process holds
more than the connection. The count keeps every suite running at once inside
three quarters of the machine's memory, and never above the core count. A
machine too small for two suites at once runs them one after another.
"""

from __future__ import annotations

import os
import sys

# A worker is more than its DuckDB cap. The connection is held at 2GB
# (duckdb_bounds.MEMORY_LIMIT, decimal), and the interpreter plus a second
# connection sit beside it. Eight of the 2GB figure on this 24GB machine still
# got one worker killed.
WORKER_BYTES = 4_000_000_000


def suite_plan(physical_bytes: int, cores: int, suites: int) -> tuple[int, str]:
    """``(workers per suite, "parallel" or "serial")``.

    ``"parallel"`` means each suite may use that many workers at the same time.
    ``"serial"`` means run one suite after the other, each with that many.
    """
    cores = max(1, cores)
    several = suites > 1
    if physical_bytes > 0:
        usable = physical_bytes * 3 // 4
        total = max(1, min(cores, usable // WORKER_BYTES))
    else:
        total = 1
    if not several:
        return total, "serial"
    each = total // 2
    if each >= 1:
        return each, "parallel"
    return total, "serial"


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    suites = int(args[0]) if args else 1
    try:
        from cnequity.diagnostics.memory_check import physical_memory_bytes

        physical = physical_memory_bytes() or 0
    except Exception as exc:
        print(f"pre-push: memory probe failed ({exc}); using 1 worker", file=sys.stderr)
        physical = 0
    workers, mode = suite_plan(physical, os.cpu_count() or 1, suites)
    print(f"{workers} {mode}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
