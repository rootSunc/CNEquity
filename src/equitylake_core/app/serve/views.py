"""What the read-only console shows, computed from a lake: no web framework here.

Every function takes a :class:`Console` and returns plain JSON-ready data, so
it can be tested and reused without FastAPI. Numbers that depend only on the
stored files are cached per lake snapshot: a new snapshot recomputes them.
"""

from __future__ import annotations

import math
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from equitylake_core.app.journal import Journal
from equitylake_core.lake import Lake
from equitylake_core.plan import Plan

__all__ = [
    "Check",
    "Console",
    "Report",
    "checks",
    "dataset",
    "datasets",
    "health",
    "heatmap",
    "jsonable",
    "overview",
    "partitions",
    "provenance",
    "rows",
    "run",
    "runs",
    "sql_presets",
    "sql_query",
]

#: The most rows one page of ``rows`` returns.
ROW_LIMIT = 1000
#: Revisions listed on a dataset's page, newest first.
RECENT_REVISIONS = 10
CHECK_STATES = ("ok", "info", "warn", "fail")


@dataclass(frozen=True)
class Check:
    """One line of a market's check report."""

    name: str
    #: ``ok``, ``info``, ``warn`` or ``fail``.
    state: str
    detail: str


@dataclass(frozen=True)
class Report:
    """A market's latest check of its lake, as it last ran it."""

    checks: Sequence[Check]
    #: When the check ran; ``None`` if unknown.
    at: datetime | None = None
    #: The snapshot it checked; ``None`` if unknown.
    snapshot: int | None = None
    #: The command that runs the check again, shown beside the report.
    command: str = ""


@dataclass
class Console:
    """A lake and what its market adds to the console.

    Only *lake* and *title* are required. *groups* orders datasets under
    headings (a dataset in no group goes under "other"). *coverage* returns
    the market's coverage plan, the owed cells and their states; *report*
    returns its latest check report; *journal* holds the runs. *example* is a
    symbol shown as a hint in the row filter. *since* is where the heatmap
    starts, usually where the market's coverage starts.
    """

    lake: Lake
    title: str
    groups: Mapping[str, Sequence[str]] = field(default_factory=dict)
    coverage: Callable[[], Plan | None] | None = None
    report: Callable[[], Report | None] | None = None
    journal: Journal | None = None
    example: str = ""
    market: str = ""
    #: The first month the heatmap shows; rows before it are summed as ``before``.
    since: date | None = None
    #: Optional read-only SQL studio presets and query callback.
    sql_presets: Sequence[Any] = ()
    sql_runner: Callable[[str, int], dict[str, Any]] | None = None
    _cache: dict[tuple[str, int], Any] = field(default_factory=dict, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def cached(self, name: str, compute: Callable[[], Any]) -> Any:
        """*compute*'s answer at the lake's current snapshot, computed once per snapshot."""
        key = (name, self.lake.snapshot())
        with self._lock:
            if key in self._cache:
                return self._cache[key]
        value = compute()
        with self._lock:
            for old in [k for k in self._cache if k[0] == name and k != key]:
                del self._cache[old]
            self._cache[key] = value
        return value

    def group_of(self, dataset: str) -> str:
        for group, names in self.groups.items():
            if dataset in names:
                return group
        return "other"

    def ordered(self) -> list[str]:
        """Every declared dataset: by group in declared order, then the rest."""
        seen: list[str] = []
        names = list(self.lake.registry.names())
        for members in self.groups.values():
            seen += [name for name in members if name in names and name not in seen]
        return seen + [name for name in names if name not in seen]


def jsonable(value: Any) -> Any:
    """*value* as JSON can carry it: dates as ISO text, non-finite floats as ``None``."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in value]
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


def _first_sentence(text: str) -> str:
    text = " ".join(text.split())
    end = text.find(". ")
    return text if end < 0 else text[: end + 1]


def _plan(console: Console) -> Plan | None:
    if console.coverage is None:
        return None
    return console.cached("coverage", console.coverage)


def _summaries(console: Console) -> dict[str, Any]:
    return console.cached(
        "summary", lambda: {item.dataset: item for item in console.lake.summary()}
    )


def _coverage_line(plan: Plan | None, name: str) -> dict[str, Any] | None:
    if plan is None or name not in plan.datasets:
        return None
    item = plan.datasets[name]
    counts = item.counts()
    owed = sum(counts[s] for s in ("covered", "empty", "lost", "gap"))
    gaps = item.cells.filter(pl.col("state") == "gap")["period"].unique().sort().to_list()
    return {
        "counts": counts,
        "owed": owed,
        "gap_periods": gaps[-5:],
        "gap_period_count": len(gaps),
    }


def _state(summary: Any, coverage: dict[str, Any] | None) -> str:
    """``gap``, ``empty`` or ``ok``: the one word a dataset row shows."""
    if coverage is not None and coverage["counts"]["gap"]:
        return "gap"
    if summary is None or not summary.rows:
        return "empty"
    return "ok"


def datasets(console: Console) -> list[dict[str, Any]]:
    """One row per declared dataset: size, time span, coverage and state."""
    summaries = _summaries(console)
    plan = _plan(console)
    found = []
    for name in console.ordered():
        spec = console.lake.registry[name]
        summary = summaries.get(name)
        coverage = _coverage_line(plan, name)
        found.append(
            {
                "name": name,
                "group": console.group_of(name),
                "description": _first_sentence(spec.description),
                "rows": summary.rows if summary else 0,
                "files": summary.files if summary else 0,
                "first": summary.first if summary else None,
                "last": summary.last if summary else None,
                "snapshot": summary.snapshot if summary else None,
                "time": spec.time,
                "partition": spec.partition,
                "coverage": coverage,
                "state": _state(summary, coverage),
            }
        )
    return jsonable(found)


def _latest_run(console: Console) -> dict[str, Any] | None:
    if console.journal is None:
        return None
    found = console.journal.runs(last=1)
    return found[0] if found else None


def health(console: Console) -> dict[str, Any]:
    """The lake in one glance: snapshot, last run, datasets with gaps, failing checks."""
    rows = datasets(console)
    report = console.report() if console.report else None
    failing = [c.name for c in report.checks if c.state == "fail"] if report else []
    warning = [c.name for c in report.checks if c.state == "warn"] if report else []
    gap = [row["name"] for row in rows if row["state"] == "gap"]
    empty = [row["name"] for row in rows if row["state"] == "empty"]
    latest = _latest_run(console)
    if failing or (latest and latest.get("status") == "failed"):
        verdict = "fail"
    elif gap or warning:
        verdict = "warn"
    else:
        verdict = "ok"
    return jsonable(
        {
            "verdict": verdict,
            "snapshot": console.lake.snapshot(),
            "datasets": len(rows),
            "rows": sum(row["rows"] for row in rows),
            "gap": gap,
            "empty": empty,
            "failing_checks": failing,
            "warning_checks": warning,
            "checked_at": report.at if report else None,
            "checked_snapshot": report.snapshot if report else None,
            "last_run": latest,
        }
    )


def overview(console: Console) -> dict[str, Any]:
    """What the page needs before the first click: title, groups, the example symbol."""
    return jsonable(
        {
            "title": console.title,
            "market": console.market,
            "root": console.lake.root,
            "groups": [
                {"name": group, "datasets": list(names)} for group, names in console.groups.items()
            ],
            "example": console.example,
            "has_coverage": console.coverage is not None,
            "has_report": console.report is not None,
            "has_runs": console.journal is not None,
            "row_limit": ROW_LIMIT,
        }
    )


def _spec(console: Console, name: str):
    try:
        return console.lake.registry[name]
    except KeyError:
        raise LookupError(f"no dataset {name}") from None


def dataset(console: Console, name: str) -> dict[str, Any]:
    """Everything one dataset declares, its size, coverage and latest revisions."""
    spec = _spec(console, name)
    row = next(item for item in datasets(console) if item["name"] == name)
    revisions = console.lake.revisions(name)[-RECENT_REVISIONS:][::-1]
    coverage = spec.coverage
    return jsonable(
        {
            **row,
            "description": " ".join(spec.description.split()),
            "columns": [{"name": k, "type": v} for k, v in spec.columns.items()],
            "key": list(spec.key),
            "has_source": "source" in spec.columns,
            "symbol_filter": _symbol_filter(console, name),
            "available": spec.available if isinstance(spec.available, str) else None,
            "declared_coverage": (
                {
                    "grain": coverage.grain,
                    "by": coverage.by,
                    "start": coverage.start,
                    "lag": coverage.lag.total_seconds(),
                }
                if coverage
                else None
            ),
            "revisions": [
                {
                    "revision": item.get("revision"),
                    "snapshot": item.get("snapshot"),
                    "committed_at": item.get("committed_at"),
                    "run": item.get("run"),
                    "rows": item.get("rows"),
                    "rejected": item.get("rejected"),
                    "partitions": item.get("parts"),
                }
                for item in revisions
            ],
        }
    )


def _partition_of(path: str, dataset: str) -> str:
    """The partition a data file holds: the folder under the table's own folder."""
    parts = Path(path).parts
    if dataset in parts:
        rest = parts[parts.index(dataset) + 1 : -1]
        if rest:
            return "/".join(rest)
    return "(all)"


def partitions(console: Console, name: str) -> list[dict[str, Any]]:
    """Rows, bytes, files and the time span of each partition, newest first."""
    spec = _spec(console, name)

    def compute() -> list[dict[str, Any]]:
        with console.lake.catalog() as catalog:
            if name not in set(catalog.tables()):
                return []
            files = catalog.file_stats(name, spec.time) or []
        found: dict[str, dict[str, Any]] = {}
        for item in files:
            label = _partition_of(item.path, name)
            entry = found.setdefault(
                label,
                {
                    "partition": label,
                    "rows": 0,
                    "bytes": 0,
                    "files": 0,
                    "first": None,
                    "last": None,
                },
            )
            entry["rows"] += item.rows
            entry["bytes"] += item.bytes
            entry["files"] += 1
            if item.low is not None and (entry["first"] is None or item.low < entry["first"]):
                entry["first"] = item.low
            if item.high is not None and (entry["last"] is None or item.high > entry["last"]):
                entry["last"] = item.high
        return sorted(found.values(), key=lambda e: e["partition"], reverse=True)

    return jsonable(console.cached(f"partitions:{name}", compute))


def _files(console: Console, name: str) -> list[str]:
    with console.lake.catalog() as catalog:
        if name not in set(catalog.tables()):
            return []
        return catalog.data_files(name) or []


def provenance(console: Console, name: str) -> list[dict[str, Any]]:
    """Rows by ``source``, most first; empty for a dataset without that column."""
    spec = _spec(console, name)
    if "source" not in spec.columns:
        return []

    def compute() -> list[dict[str, Any]]:
        files = _files(console, name)
        if not files:
            return []
        with duckdb.connect() as con:
            found = con.execute(
                "SELECT source, count(*) FROM read_parquet(?, union_by_name => true) "
                "GROUP BY 1 ORDER BY 2 DESC",
                [files],
            ).fetchall()
        return [{"source": source, "rows": int(n)} for source, n in found]

    return jsonable(console.cached(f"provenance:{name}", compute))


def heatmap(console: Console) -> dict[str, Any]:
    """Rows per month of every dataset with a time column, and the owed cells per month.

    ``months`` is every month from the earliest to the latest stored, oldest
    first. Each dataset's ``rows`` lines up with it. ``gaps`` counts owed
    cells still missing by month, for datasets whose coverage is declared;
    ``lost`` counts the cells recorded as no longer to be had.
    """

    def compute() -> dict[str, Any]:
        counts: dict[str, dict[str, int]] = {}
        with console.lake.catalog() as catalog, duckdb.connect() as con:
            tables = set(catalog.tables())
            for name in console.ordered():
                spec = console.lake.registry[name]
                if not spec.time or name not in tables:
                    continue
                files = catalog.data_files(name) or []
                if not files:
                    continue
                column = '"' + spec.time.replace('"', '""') + '"'
                found = con.execute(
                    f"SELECT strftime(date_trunc('month', CAST({column} AS DATE)), '%Y-%m'), "
                    f"count(*) FROM read_parquet(?, union_by_name => true) "
                    f"WHERE {column} IS NOT NULL GROUP BY 1",
                    [files],
                ).fetchall()
                counts[name] = {month: int(n) for month, n in found}
        today = date.today().strftime("%Y-%m")
        floor = console.since.strftime("%Y-%m") if console.since else ""
        stored = sorted({m for months in counts.values() for m in months if floor <= m <= today})
        months = _month_range(stored[0], stored[-1]) if stored else []
        plan = _plan(console)
        gaps: dict[str, dict[str, int]] = {}
        lost: dict[str, dict[str, int]] = {}
        if plan is not None:
            for name, item in plan.datasets.items():
                for state, into in (("gap", gaps), ("lost", lost)):
                    cells = item.cells.filter(pl.col("state") == state)
                    if cells.height:
                        by_month: dict[str, int] = {}
                        for period in cells["period"].to_list():
                            key = str(period)[:7]
                            by_month[key] = by_month.get(key, 0) + 1
                        into[name] = by_month
        return {
            "months": months,
            "datasets": [
                {
                    "name": name,
                    "group": console.group_of(name),
                    "rows": [counts[name].get(month, 0) for month in months],
                    "before": sum(n for m, n in counts[name].items() if m < floor),
                    "after": sum(n for m, n in counts[name].items() if m > today),
                    "gaps": [gaps.get(name, {}).get(month, 0) for month in months],
                    "lost": [lost.get(name, {}).get(month, 0) for month in months],
                }
                for name in counts
            ],
        }

    return jsonable(console.cached("heatmap", compute))


def _month_range(first: str, last: str) -> list[str]:
    year, month = int(first[:4]), int(first[5:7])
    end = (int(last[:4]), int(last[5:7]))
    found = []
    while (year, month) <= end:
        found.append(f"{year:04d}-{month:02d}")
        month += 1
        if month == 13:
            year, month = year + 1, 1
    return found


def _symbol_filter(console: Console, name: str) -> str | None:
    """How *name*'s rows are picked by symbol: ``security`` (every symbol the
    security had, through the lake's identity), a column holding the symbol,
    or ``None``."""
    lake = console.lake
    if lake.identity is not None and lake.by_security(name):
        return "security"
    column = lake.identity.symbol if lake.identity is not None else "symbol"
    return column if column in lake.registry[name].columns else None


def rows(
    console: Console,
    name: str,
    *,
    symbols: Sequence[str] | None = None,
    start: str | None = None,
    end: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> dict[str, Any]:
    """One page of a dataset's stored rows, through the lake's own ``load``.

    Without *start*, *end* or *symbols*, a dataset with a time column shows
    its latest day, so the first page never reads the whole table.
    """
    spec = _spec(console, name)
    limit = max(1, min(int(limit), ROW_LIMIT))
    offset = max(0, int(offset))
    if spec.time and not (start or end or symbols):
        last = (_summaries(console).get(name) or None) and _summaries(console)[name].last
        if last:
            start = end = str(last)[:10]
    kwargs: dict[str, Any] = {"start": start or None, "end": end or None}
    if symbols:
        how = _symbol_filter(console, name)
        if how is None:
            raise ValueError(f"{name} has no symbol column to filter by")
        if how == "security":
            kwargs["symbols"] = list(symbols)
        else:
            kwargs["where"] = pl.col(how).is_in(list(symbols))
    frame = console.lake.load(name, **kwargs)
    total = frame.height
    page = frame.slice(offset, limit)
    return jsonable(
        {
            "dataset": name,
            "start": start,
            "end": end,
            "symbols": list(symbols or []),
            "total": total,
            "offset": offset,
            "limit": limit,
            "columns": [{"name": c, "type": str(t)} for c, t in page.schema.items()],
            "rows": page.rows(),
        }
    )


def runs(console: Console, last: int = 30) -> list[dict[str, Any]]:
    """The latest runs in the journal, newest first."""
    if console.journal is None:
        return []
    found = console.journal.runs(last=max(1, min(int(last), 200)))
    return jsonable(sorted(found, key=lambda r: r.get("started_at") or "", reverse=True))


def run(console: Console, run_id: str) -> dict[str, Any]:
    """One run and its steps."""
    if console.journal is None:
        raise LookupError("this console has no run journal")
    found = [item for item in console.journal.runs(last=1000) if item.get("run_id") == run_id]
    if not found:
        raise LookupError(f"no run {run_id}")
    return jsonable({**found[0], "steps": console.journal.steps(run_id)})


def checks(console: Console) -> dict[str, Any] | None:
    """The market's latest check report, failures first; ``None`` without one."""
    report = console.report() if console.report else None
    if report is None:
        return None
    order = {state: i for i, state in enumerate(reversed(CHECK_STATES))}
    ordered = sorted(report.checks, key=lambda c: order.get(c.state, len(order)))
    return jsonable(
        {
            "at": report.at,
            "snapshot": report.snapshot,
            "command": report.command,
            "checks": [{"name": c.name, "state": c.state, "detail": c.detail} for c in ordered],
            "counts": {s: sum(c.state == s for c in report.checks) for s in CHECK_STATES},
        }
    )


def sql_presets(console: Console) -> list[dict[str, Any]]:
    """Named read-only SQL presets configured by the market console."""
    out: list[dict[str, Any]] = []
    for item in console.sql_presets:
        if hasattr(item, "as_dict"):
            out.append(item.as_dict())
        elif isinstance(item, Mapping):
            out.append(dict(item))
    return jsonable(out)


def sql_query(console: Console, sql_text: str, *, limit: int = 100) -> dict[str, Any]:
    """Execute a read-only SQL query via the console's configured ``sql_runner``."""
    if console.sql_runner is None:
        raise LookupError("this console does not expose a SQL runner")
    return jsonable(console.sql_runner(sql_text, int(limit)))
