"""Downstream derivations a command owes until it has run them to the end.

A backfill that changes daily bars or corporate actions derives what depends
on them in the same command (see :mod:`cnequity.derive.lineage`). Which
symbols those derivations must cover is known only from a fingerprint taken
before and after the fetch, inside that process. If the process dies between
publishing the fetch and finishing the derivation, nothing remembered the
scope: a rerun finds nothing left to fetch, so it changes no bars and derives
nothing, and the factors stayed behind indefinitely.

So the scope is written down before deriving, as
``meta/derivations/owed/<id>.json``, and removed once the derivation has run
to the end (its outcome may still be degraded; that is reported as before).
While the owner works it holds ``<id>.lock`` beside the record, a kernel lock,
so another command settles only a record whose owner is gone, and two
settlers never take the same one.
"""

from __future__ import annotations

import contextlib
import secrets
import sys
from collections.abc import Iterator, Sequence
from datetime import date, datetime, timezone
from pathlib import Path

from cnequity.storage.owed import KINDS, Owed, directory, pending
from cnequity.storage.owed import OWED_DIR as OWED_DIR
from equitylake_core.files import write_json_atomic
from equitylake_core.lock import LockLevel, LockUnavailable, exclusive_lock, is_locked


def _lock_of(path: Path) -> Path:
    return path.with_suffix(".lock")


def _command() -> str:
    text = " ".join(sys.argv)
    return text if len(text) <= 300 else text[:300] + "…"


@contextlib.contextmanager
def owe(
    config,
    kind: str,
    symbols: Sequence[str],
    spans: Sequence[tuple[date, date, date]] = (),
) -> Iterator[Owed]:
    """Record a derivation before running it; set ``settled`` when it has run to the end."""
    if kind not in KINDS:
        raise ValueError(f"unknown owed derivation {kind!r}")
    folder = directory(config)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{secrets.token_hex(4)}.json"
    debt = Owed(
        path=path,
        kind=kind,
        symbols=sorted(set(symbols)),
        spans=[tuple(span) for span in spans],  # type: ignore[misc]
        created_at=datetime.now(timezone.utc).isoformat(),
        command=_command(),
    )
    with exclusive_lock(_lock_of(path), blocking=False, level=LockLevel.JOB):
        write_json_atomic(
            path,
            {
                "kind": debt.kind,
                "symbols": debt.symbols,
                "spans": [[d.isoformat() for d in span] for span in debt.spans],
                "created_at": debt.created_at,
                "command": debt.command,
            },
            indent=1,
        )
        try:
            yield debt
        finally:
            if debt.settled:
                path.unlink(missing_ok=True)
    if debt.settled:
        _lock_of(path).unlink(missing_ok=True)


def abandoned(config) -> list[Owed]:
    """Owed derivations nobody is working on: their owner died before finishing."""
    return [debt for debt in pending(config) if not is_locked(_lock_of(debt.path))]


@contextlib.contextmanager
def claim(debt: Owed) -> Iterator[Owed | None]:
    """Take over an abandoned derivation; ``None`` when another process has it.

    Set ``settled`` on the yielded record once the derivation ran to the end.
    """
    lock = _lock_of(debt.path)
    held = contextlib.ExitStack()
    try:
        held.enter_context(exclusive_lock(lock, blocking=False, level=LockLevel.JOB))
    except LockUnavailable:
        yield None
        return
    with held:
        if not debt.path.exists():
            yield None
            return
        try:
            yield debt
        finally:
            if debt.settled:
                debt.path.unlink(missing_ok=True)
    if debt.settled:
        lock.unlink(missing_ok=True)
