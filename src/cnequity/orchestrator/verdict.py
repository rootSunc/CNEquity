"""Did this run get what was due, or not, and if not why and what to do.

Three answers: ``ok``, ``failed`` and ``offline`` (this machine lost its
network). Work left over from earlier days is not one of them. A step that
delivered its rows while its history still has holes, or while its input has,
adds a *note*; the lake's own ledger says how much is owed. Mixing the two made
a run that delivered every row of the day read as degraded for weeks, and a
state that is always on says nothing.

A backfill keeps ``degraded`` as its stored word for a range it could not close:
its resume logic reads that. A daily or event run stores ``success``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any

from cnequity.orchestrator.outcomes import SOURCE_LIMIT_REASONS, RunStatus, run_status


class RunState(StrEnum):
    OK = "ok"
    FAILED = "failed"
    OFFLINE = "offline"


#: More of the session is missing than the configured tolerance allows.
OVER_TOLERANCE = "gap_over_tolerance"
#: Compact held a staged dataset back.
UNPUBLISHED = "publish_incomplete"

#: Shortfalls that are this run's own, however many rows came with them.
_THIS_RUN = SOURCE_LIMIT_REASONS - {"capability_limit"} | {OVER_TOLERANCE, UNPUBLISHED}

#: Until 0.31 a derive also wrote this over rows it had published, for its input's gaps.
_EMPTY = "derived_empty"

#: A name lookup or a route failing here, in the words the platforms use. Steps
#: wrap what they caught into text, so the exception's type rarely survives.
_NEVER_LEFT = re.compile(
    r"nodename nor servname|name or service not known|temporary failure in name resolution"
    r"|getaddrinfo failed|no address associated with hostname|could not resolve host"
    r"|network is unreachable|network is down|no route to host",
    re.IGNORECASE,
)

_SCHEDULED = ("daily", "events")

#: What the engine writes when it closes a failed run; the causes replace it.
CORE_FAILED = "one or more core steps failed"


@dataclass(frozen=True)
class Shortfall:
    """One dataset's reason for not being plainly done."""

    dataset: str
    state: str  # failed | offline | note
    reason: str
    message: str = ""


@dataclass(frozen=True)
class Verdict:
    state: RunState
    causes: tuple[Shortfall, ...] = ()
    notes: tuple[Shortfall, ...] = ()
    next_command: str | None = None

    @property
    def ok(self) -> bool:
        return self.state is RunState.OK

    def summary(self) -> str:
        """The causes as one line, for the run's error text."""
        return "; ".join(
            f"{item.dataset}: {item.message.splitlines()[0]}"
            if item.message
            else f"{item.dataset}: {item.reason}"
            for item in self.causes
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON fields every run result carries."""
        return {
            "run_state": self.state.value,
            "causes": [asdict(item) for item in self.causes],
            "notes": [asdict(item) for item in self.notes],
            "next_command": self.next_command,
        }


@dataclass
class _Worst:
    failed: dict[str, Shortfall] = field(default_factory=dict)
    notes: dict[str, Shortfall] = field(default_factory=dict)


def catches_up(job_name: str | None) -> bool:
    """Whether *job_name* is asked for a day, not for a piece of history."""
    return str(job_name or "").split(":", 1)[0] in _SCHEDULED


def never_left(message: str | None) -> bool:
    """Whether an error text says the request never got out of this machine."""
    return bool(message and _NEVER_LEFT.search(message))


def _judge(row: Mapping[str, Any]) -> Shortfall | None:
    """What one receipt adds to the verdict, or None when it adds nothing."""
    status = str(row["status"])
    reason = row["reason_code"]
    message = str(row["error_message"] or "")
    if message.startswith("step completed with status="):
        message = ""

    def found(state: str, fallback: str) -> Shortfall:
        return Shortfall(str(row["dataset"]), state, str(reason or fallback), message)

    if row["execution_status"] in {"failed", "interrupted"} or status in {"failed", "blocked"}:
        if never_left(message):
            return Shortfall(str(row["dataset"]), "offline", "offline", message)
        return found("failed", "execution_error")
    if reason == "input_unavailable":
        # A core dataset that cannot run is this day's failure. An extended
        # derive whose input another schedule group has not built yet is not:
        # `cne init` leaves `industry_members` for the fundamentals group, and
        # the core wave still asks for `industry_index` on that first daily.
        if str(row.get("criticality") or "core") != "core":
            return found("note", "input_unavailable")
        return found("failed", "input_unavailable")
    if status == RunStatus.SKIPPED:
        return None
    if status == RunStatus.DEGRADED:
        delivered = bool(row["usable_result"] or row["rows_written"])
        error_code = row["error_code"]
        if error_code and (error_code != _EMPTY or not delivered):
            # Something broke while this run worked; a gap in history has no error.
            return Shortfall(str(row["dataset"]), "failed", str(error_code), message)
        if reason in _THIS_RUN or not delivered:
            return found("failed", "coverage_limited")
        return found("note", "coverage_limited")
    if status == RunStatus.SUCCESS and reason:
        return found("note", str(reason))
    return None


def run_verdict(
    results: Iterable[Mapping[str, Any]],
    *,
    run_id: str,
    job_name: str | None,
    status: str | None = None,
    reason: str | None = None,
    error: str | None = None,
) -> Verdict:
    """Judge a run from its dataset receipts; without any, from how it ended."""
    worst = _Worst()
    receipts = list(results)
    for row in receipts:
        # What a publish could not cover is said by the step that fed it.
        if row["stage"] == "publish_revision" and row["status"] in {"success", "skipped"}:
            continue
        item = _judge(row)
        if item is None:
            continue
        into = worst.notes if item.state == "note" else worst.failed
        into.setdefault(item.dataset, item)
    word = run_status(status or RunStatus.SUCCESS)[0]
    stopped = word in {RunStatus.FAILED, RunStatus.INTERRUPTED, RunStatus.BLOCKED}
    if not receipts:
        # Nothing says the shortfall was old, so it counts as this run's.
        stopped = stopped or word == RunStatus.DEGRADED
    if not worst.failed and stopped:
        state = "offline" if never_left(error) else "failed"
        why = "offline" if state == "offline" else str(reason or "execution_error")
        name = str(job_name or "run")
        worst.failed[name] = Shortfall(name, state, why, str(error or ""))
    causes = tuple(worst.failed.values())
    notes = tuple(item for name, item in worst.notes.items() if name not in worst.failed)
    if not causes:
        return Verdict(RunState.OK, notes=notes)
    if all(item.state == "offline" for item in causes):
        # The day is still there to fetch, through the ordinary catch-up.
        return Verdict(RunState.OFFLINE, causes, notes, "cne sync")
    return Verdict(RunState.FAILED, causes, notes, f"cne run retry --run-id {run_id}")


def stored_verdict(conn: Any, run: Mapping[str, Any]) -> Verdict:
    """The verdict of *run*, a ``run_table.RUNS`` row, read through *conn*."""
    names = ("dataset", "stage", "status", "execution_status", "reason_code")
    names += ("error_code", "error_message", "usable_result", "rows_written")
    rows = conn.execute(
        f"SELECT {', '.join(names)} FROM dataset_results WHERE run_id = ? ORDER BY rowid",
        (run["run_id"],),
    ).fetchall()
    return run_verdict(
        [dict(zip(names, tuple(row), strict=True)) for row in rows],
        run_id=str(run["run_id"]),
        job_name=run["job_name"],
        status=run["status"],
        reason=run["reason_code"],
        error=run["error_message"],
    )
