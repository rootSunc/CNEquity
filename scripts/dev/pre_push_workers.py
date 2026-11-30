"""How many pytest-xdist workers the pre-push suite can afford.

See ``tests/_subprocess_guard/duckdb_bounds.py``: a test connection is capped
at 2GB, and the worker budget below is twice that because the process holds
more than the connection. The count stays inside three quarters of the
machine's memory, and never above the core count.
"""

from __future__ import annotations

import os
import sys

# A worker is more than its DuckDB cap: the interpreter and a second
# connection sit beside the 2GB connection (duckdb_bounds.MEMORY_LIMIT).
WORKER_BYTES = 4_000_000_000


def worker_count(physical_bytes: int, cores: int) -> int:
    if physical_bytes <= 0:
        return 1
    usable = physical_bytes * 3 // 4
    return max(1, min(max(1, cores), usable // WORKER_BYTES))


def main() -> int:
    try:
        from cnequity.diagnostics.memory_check import physical_memory_bytes

        physical = physical_memory_bytes() or 0
    except Exception as exc:
        print(f"pre-push: memory probe failed ({exc}); using 1 worker", file=sys.stderr)
        physical = 0
    print(worker_count(physical, os.cpu_count() or 1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
