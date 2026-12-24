"""Remove ``corporate_actions`` rows that came from another security's XD/XR answer.

Until 0.31.0 the TDX parser did not compare the security an XD/XR answer names
with the one it had asked for. When a connection slipped by one answer, every
symbol after it got its neighbour's events. New answers are checked before they
are kept (``datasets.corporate_actions.xdxr``), but a sweep only merges by key,
so a wrong row already published stays until something removes it.

The raw archive keeps every answer, and an answer names its own security. A row
is removed only when all of this holds:

* the last answer archived for its symbol before the row was written names
  another security, and holds exactly this event;
* answers for the right security on at least two later days all lack the event;
* the published adjustment factor does not step on that date.

A row that fails one of these stays and is reported with the reason. Nothing is
added: an event the wrong answer displaced is the gap repair's to find.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import math
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path
from typing import Any, NamedTuple

import polars as pl

from cnequity.config import Config
from cnequity.datasets.corporate_actions import xdxr
from cnequity.sources import tdx
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import publish_repair, scan_published
from cnequity.storage.revisions import RevisionStore
from equitylake_core.raw_pack import PAYLOADS, SIDECARS, loose_files, packed_entries
from equitylake_core.source import FetchError

logger = logging.getLogger(__name__)

_DATASET = "corporate_actions"
_KEY = ["symbol", "ex_date", "action_type"]
#: Later days whose answers must all lack the event.
_CONFIRMING_DAYS = 2
#: An event's terms, with what a missing value means.
_TERMS = {
    "cash_dividend": 0.0,
    "bonus_ratio": 0.0,
    "transfer_ratio": 0.0,
    "allotment_ratio": 0.0,
    "allotment_price": 0.0,
    "split_factor": 1.0,
}

EventKey = tuple[date, str]


class Answer(NamedTuple):
    asked: str
    named: str
    captured_at: datetime
    sha256: str
    wire: bytes

    @property
    def misbound(self) -> bool:
        return self.asked != self.named

    def events(self) -> dict[EventKey, dict]:
        """The events it holds, read as the security it names."""
        rows = xdxr.records(xdxr.request_for(self.named), self.wire)
        found = xdxr._rows_from_xdxr(self.named, pl.DataFrame(rows)) if rows else []
        return {(row["ex_date"], row["action_type"]): row for row in found}


def _day_files(folder: Path) -> tuple[list[bytes], dict[str, bytes]]:
    """One capture day's sidecars, and its payloads by file name: packed, loose or both."""
    sidecars = [data for _, data in packed_entries(folder, SIDECARS)]
    payloads = dict(packed_entries(folder, PAYLOADS))
    for path in loose_files(folder):
        data = path.read_bytes()
        if path.suffix == ".json":
            sidecars.append(data)
        else:
            payloads[path.name] = gzip.decompress(data) if path.suffix == ".gz" else data
    return sidecars, payloads


def _answers(config: Config, symbols: set[str] | None = None) -> Iterator[Answer]:
    """Every archived XD/XR answer that is intact and names a security.

    Reads a day at a time: looking payloads up one by one takes minutes on a
    lake with a few whole-market sweeps, this takes seconds.
    """
    root = config.meta_root / "raw" / _DATASET / f"source={tdx.SOURCE}"
    if not root.is_dir():
        return
    for folder in sorted(root.glob("captured_date=*")):
        sidecars, payloads = _day_files(folder)
        for raw in sidecars:
            try:
                meta = json.loads(raw)
                params = meta["request_params"]
                asked = f"{params['symbol']}.{xdxr._EXCHANGES[int(params['market'])]}"
                if symbols is not None and asked not in symbols:
                    continue
                wire = payloads[Path(meta["payload_path"]).name]
                digest = hashlib.sha256(wire).hexdigest()
                if digest != meta["payload_sha256"] or meta.get("response_status") not in (
                    None,
                    200,
                ):
                    continue
                body = tdx.body_of(xdxr.request_for(asked), wire)
                named = f"{body[3:9].decode('ascii')}.{xdxr._EXCHANGES[body[2]]}"
                captured_at = datetime.fromisoformat(meta["captured_at"])
            except (KeyError, IndexError, ValueError, TypeError, FetchError):
                continue  # not evidence of anything
            yield Answer(asked, named, captured_at, digest, wire)


def _same_terms(row: dict, event: dict) -> bool:
    def value(terms: dict, name: str, missing: float) -> float:
        found = terms.get(name)
        return missing if found is None else float(found)

    return all(
        math.isclose(value(row, name, missing), value(event, name, missing), abs_tol=1e-6)
        for name, missing in _TERMS.items()
    )


def _factor_objection(factors: list[tuple[date, float]], ex_date: date) -> str | None:
    """Why the published factor does not support removing an event on *ex_date*."""
    before = [factor for day, factor in factors if day < ex_date]
    after = [factor for day, factor in factors if day >= ex_date]
    if not after:
        return "no_factor_yet"
    if before and not math.isclose(before[-1], after[0], rel_tol=1e-9):
        return "factor_steps"
    return None


def _judge(row: dict, answers: list[Answer], factors) -> tuple[str | None, dict] | None:
    """``(reason it must stay or None, evidence)``; ``None`` when the row is not suspect.

    *answers* are the symbol's, in capture order.
    """
    earlier = [answer for answer in answers if answer.captured_at <= row["fetched_at"]]
    if not earlier or not earlier[-1].misbound:
        return None
    wrong = earlier[-1]
    key = (row["ex_date"], row["action_type"])
    try:
        event = wrong.events().get(key)
        if event is None:
            return None
        later: dict[date, Answer] = {}
        own = None
        for answer in answers:
            if answer.misbound or answer.captured_at.date() <= wrong.captured_at.date():
                continue
            later[answer.captured_at.date()] = answer
            own = answer.events().get(key) or own
    except FetchError:
        return "unreadable_answer", {}
    evidence = {
        "named": wrong.named,
        "captured_at": wrong.captured_at.isoformat(),
        "answer": wrong.sha256,
        "confirmed_by": [answer.sha256 for answer in later.values()],
    }
    if own is not None:
        # The security has this event too: right as it is, or wrong only in its terms.
        return None if _same_terms(row, own) else ("own_event_differs", evidence)
    if not _same_terms(row, event):
        return "terms_differ", evidence
    if len(later) < _CONFIRMING_DAYS:
        return "awaiting_confirmation", evidence
    return _factor_objection(factors, row["ex_date"]), evidence


def _plan(config: Config) -> tuple[list[dict], list[dict]]:
    """``(rows to remove, rows that stay)``, each with its key and evidence."""
    symbols = {answer.asked for answer in _answers(config) if answer.misbound}
    if not symbols:
        return [], []
    scan = scan_published(config, _DATASET)
    if scan is None:
        return [], []
    rows = (
        scan.filter((pl.col("source") == tdx.SOURCE) & pl.col("symbol").is_in(sorted(symbols)))
        .sort(_KEY)
        .collect()
    )
    answers: dict[str, list[Answer]] = {}
    for answer in _answers(config, symbols):
        answers.setdefault(answer.asked, []).append(answer)
    for found in answers.values():
        found.sort(key=lambda answer: answer.captured_at)
    factors: dict[str, list[tuple[date, float]]] = {}
    published = scan_published(config, "adj_factors", symbols=sorted(symbols))
    if published is not None and not rows.is_empty():
        series = (
            published.filter(pl.col("adjust_type") == "hfq")
            .select("symbol", "trade_date", "factor")
            .sort("symbol", "trade_date")
            .collect()
        )
        for symbol, day, factor in series.iter_rows():
            factors.setdefault(symbol, []).append((day, factor))
    remove, held = [], []
    for row in rows.iter_rows(named=True):
        verdict = _judge(row, answers[row["symbol"]], factors.get(row["symbol"], []))
        if verdict is None:
            continue
        reason, evidence = verdict
        entry: dict[str, Any] = {name: row[name] for name in _KEY} | evidence
        if reason is None:
            remove.append(entry)
        else:
            held.append(entry | {"reason": reason})
    return remove, held


def repair_misbound_actions(config: Config, *, apply: bool = False) -> dict:
    """Plan (default) or publish the removal; offline, it reads only what the lake holds."""
    with planned_on(config):
        remove, held = _plan(config)
        report: dict = {
            "applied": False,
            "rows": len(remove),
            "removed": remove,
            "held": held,
        }
        for entry in held:
            logger.warning(
                "%s: %s %s %s came from an answer for %s but stays (%s)",
                _DATASET,
                entry["symbol"],
                entry["ex_date"],
                entry["action_type"],
                entry.get("named", "another security"),
                entry["reason"],
            )
        if not apply or not remove:
            return report
        keys = pl.DataFrame(
            [{name: entry[name] for name in _KEY} for entry in remove],
            schema={"symbol": pl.Utf8, "ex_date": pl.Date, "action_type": pl.Utf8},
        )

        def keep(frame: pl.DataFrame) -> pl.DataFrame:
            # Only the row judged: another source's row may share its key in a file.
            return frame.filter(
                ~(
                    (pl.col("source") == tdx.SOURCE)
                    & pl.struct(_KEY).is_in(keys.select(pl.struct(_KEY)).to_series().implode())
                )
            )

        published = publish_repair(
            config,
            RevisionStore(config.meta_root, config.curated_root, config.derived_root),
            _DATASET,
            keep=keep,
            reason="misbound-actions",
            metadata={
                "evidence": [entry | {"ex_date": entry["ex_date"].isoformat()} for entry in remove],
            },
        )
        if published["removed_rows"] != len(remove):
            raise RuntimeError(f"{_DATASET}: removed rows differ from the plan")
        return report | published | {"applied": True}
