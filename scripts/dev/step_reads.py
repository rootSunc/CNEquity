"""What steps read that they do not declare, from the runs a lake has recorded.

Read-only. Each run keeps the datasets each step read (``step_reads`` in the
run's metadata); this lists, per step, the datasets it read without
declaring them, and in how many runs. Waves can be replaced by declared
dependencies only once this is empty over a representative stretch of runs.

    python scripts/dev/step_reads.py --config configs/cnequity.toml [--since 2026-12-17]
"""

from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from contextlib import closing

import cnequity.steps  # noqa: F401 — registers every step
from cnequity.config import load_config
from cnequity.orchestrator.deps import undeclared_reads
from cnequity.sqlite_readonly import connect_readonly


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", required=True)
    parser.add_argument("--since", default="")
    args = parser.parse_args()
    cfg = load_config(args.config)
    runs = 0
    found: dict[str, Counter] = defaultdict(Counter)
    with closing(connect_readonly(cfg.manifest_path)) as con:
        rows = con.execute(
            "SELECT metadata_json FROM runs WHERE started_at >= ? AND metadata_json LIKE '%step_reads%'",
            (args.since,),
        ).fetchall()
    for (raw,) in rows:
        reads = (json.loads(raw or "{}") or {}).get("step_reads") or {}
        if not reads:
            continue
        runs += 1
        for step, extra in undeclared_reads(reads).items():
            found[step].update(extra)
    print(f"{runs} run(s) with recorded reads")
    for step in sorted(found):
        listed = ", ".join(f"{name} ({count})" for name, count in sorted(found[step].items()))
        print(f"{step}: {listed}")


if __name__ == "__main__":
    main()
