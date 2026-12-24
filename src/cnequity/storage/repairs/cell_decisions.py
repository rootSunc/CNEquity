"""Correct stored bars and statuses by rule, and keep why: ``cell_decisions``.

:func:`decide_cells` takes what several sources said about some sessions
(:class:`Case`), asks ``domain.session_rules`` for the one answer that explains
them, and publishes the corrected ``daily_bars`` and ``trading_status`` rows
together with a decision for each, in one catalog commit. Readings that no
answer explains change nothing and are kept as ``disputed``.

:func:`undo_decisions` puts back the rows one version of a rule replaced.

There is no approval to give: evidence either settles a session or it does
not. What bounds a run is *limit*, the number of rows it may change.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4

import polars as pl

from cnequity.config import Config
from cnequity.domain.schemas import CELL_DECISIONS_SCHEMA, DATASET_SCHEMAS
from cnequity.domain.session_rules import (
    RULE_VERSIONS,
    Block,
    Observation,
    Print,
    Session,
    resolve_print,
    resolve_session,
)
from cnequity.domain.trading_status import (
    EVIDENCE_POINT_IN_TIME,
    SESSION_FINAL_AT,
    SHANGHAI_STANDARD_TZ,
    STATUS_DELISTED,
    STATUS_NORMAL,
    STATUS_SUSPENDED,
    evidence_rank,
)
from cnequity.storage.cell_decisions import (
    DATASET,
    Key,
    Row,
    decision_log,
    decode_row,
    encode_row,
    in_force_of_each,
    last_of_each,
    scan_rows,
)
from cnequity.storage.read_context import ReadContext

_BARS, _STATUS = "daily_bars", "trading_status"
_INPUTS = (_BARS, _STATUS, "instruments", "trading_calendar", DATASET)


@dataclass(frozen=True)
class Case:
    """Everything known about one session: each source's reading, and its block trades."""

    readings: tuple[Observation, ...]
    block: Block | None = None

    @property
    def key(self) -> Key:
        keys = {(o.symbol, o.trade_date) for o in self.readings}
        if len(keys) != 1:
            raise ValueError("a case holds the readings of exactly one session")
        return keys.pop()

    def to_json(self) -> str:
        """The readings as kept in ``evidence``; :meth:`from_json` decides them again."""

        def reading(o: Observation) -> dict:
            return {
                "endpoint": o.endpoint,
                "prices": o.prices and [str(p) for p in o.prices],
                "volume": None if o.volume is None else str(o.volume),
                "amount": None if o.amount is None else str(o.amount),
                "trading": o.trading,
                "risk_warning": o.risk_warning,
                "ref": o.ref,
                "fetched_at": o.fetched_at and o.fetched_at.isoformat(),
            }

        block = self.block and {
            "shares": str(self.block.shares),
            "amount": str(self.block.amount),
        }
        return json.dumps(
            {"readings": [reading(o) for o in self.readings], "block": block},
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, symbol: str, trade_date: date, text: str) -> Case:
        def number(value: str | None) -> Decimal | None:
            return None if value is None else Decimal(value)

        kept = json.loads(text)
        block = kept["block"]
        return cls(
            tuple(
                Observation(
                    r["endpoint"],
                    symbol,
                    trade_date,
                    None if r["prices"] is None else tuple(Decimal(p) for p in r["prices"]),  # pyright: ignore[reportArgumentType]
                    number(r["volume"]),
                    number(r["amount"]),
                    r["trading"],
                    r["risk_warning"],
                    r["ref"],
                    None if r["fetched_at"] is None else datetime.fromisoformat(r["fetched_at"]),
                )
                for r in kept["readings"]
            ),
            None if block is None else Block(Decimal(block["shares"]), Decimal(block["amount"])),
        )


@dataclass(frozen=True)
class _Verdict:
    dataset: str
    rule: str
    verdict: str
    state: str | None = None
    reason: str = ""
    before: Row | None = None
    after: Row | None = None


def _stored(
    config: Config, dataset: str, context: ReadContext | None, keys: Iterable[Key]
) -> dict[Key, Row]:
    wanted = pl.DataFrame(
        sorted(set(keys)), schema={"symbol": pl.Utf8, "trade_date": pl.Date}, orient="row"
    )
    if wanted.is_empty():
        return {}
    rows = scan_rows(
        config,
        dataset,
        context,
        partition_col="trade_date",
        symbols=sorted(set(wanted["symbol"])),
        start=wanted["trade_date"].min(),
        end=wanted["trade_date"].max(),
    ).join(wanted, on=["symbol", "trade_date"], how="semi")
    found = {(r["symbol"], r["trade_date"]): r for r in rows.iter_rows(named=True)}
    if len(found) != rows.height:
        raise ValueError(f"{dataset}: duplicate keys")
    return found


# --- Deciding ---------------------------------------------------------------


def _ineligible(key: Key, case: Case, listings: Mapping[str, Row], sessions: set[date]) -> str:
    """Why nothing may be decided about *key* whatever was read, or ``""``."""
    symbol, day = key
    listing = listings.get(symbol)
    if (
        listing is None
        or listing["list_date"] is None
        or day < listing["list_date"]
        or (listing["delist_date"] is not None and day >= listing["delist_date"])
    ):
        return "not listed on this day"
    if day not in sessions:
        return "not a trading session"
    closed = datetime.combine(day, SESSION_FINAL_AT, SHANGHAI_STANDARD_TZ)
    if any(o.fetched_at is None or o.fetched_at < closed for o in case.readings):
        return "a reading from before the close"
    return ""


def _reading(case: Case, endpoint: str) -> Observation:
    return next(o for o in case.readings if o.endpoint == endpoint)


def _bar(case: Case, found: Print, stored: Row) -> Row:
    """*stored* with what the print contradicts; an amount already right to the yuan stays."""
    volume = found.volume
    prices = dict(zip(("open", "high", "low", "close"), map(float, found.prices), strict=True))
    amount = stored["amount"]
    if found.amount is not None:
        exact = float(found.amount)
        if amount is None or abs(amount - exact) > max(1.0, exact / 1e7):
            amount = exact
    changed = {**prices, "volume": volume, "amount": amount}
    if all(stored[name] == value for name, value in changed.items()):
        return stored
    origin = _reading(case, found.volume_from)
    return {
        **stored,
        **changed,
        "source": origin.profile.label,
        "fetched_at": origin.fetched_at,
    }


def _status(case: Case, key: Key, found: Session, stored: Row | None) -> Row:
    """The row *found* calls for; *stored* itself when it already says so.

    An inferred halt or open session is restated by whoever witnessed it. That
    a security traded needs no such witness: its bar shows it.
    """
    halted = found.state == "halted"
    risk = found.risk_warning
    if risk is None and stored is not None:
        risk = stored["risk_warning"]
    changed = {
        "is_trading": not halted,
        "status": STATUS_SUSPENDED if halted else STATUS_NORMAL,
        "risk_warning": risk,
    }
    if (
        stored is not None
        and all(stored[name] == value for name, value in changed.items())
        and (found.state == "traded" or evidence_rank(stored) == EVIDENCE_POINT_IN_TIME)
    ):
        return stored
    # Whoever flagged the session is its witness; a zero alone is the fallback.
    flagged = [o for o in case.readings if o.trading is (not halted)]
    witness = (flagged or list(case.readings))[0]
    return {
        "symbol": key[0],
        "trade_date": key[1],
        **changed,
        "source": witness.profile.label,
        "data_version": "v1" if stored is None else stored["data_version"],
        "fetched_at": witness.fetched_at,
    }


def _settled(dataset: str, rule: str, state: str, before: Row | None, after: Row) -> _Verdict:
    verdict = "agrees" if after is before else "settled"
    return _Verdict(dataset, rule, verdict, state, "", before, after)


def _judge(case: Case, key: Key, bar: Row | None, status: Row | None) -> list[_Verdict]:
    def disputed(dataset: str, rule: str, reason: str) -> list[_Verdict]:
        return [
            _Verdict(dataset, rule, "disputed", None, reason, bar if dataset == _BARS else status)
        ]

    session = resolve_session(case.readings)
    if session.value is None:
        return disputed(_STATUS, "session", session.reason)
    if status is not None and status["status"] == STATUS_DELISTED:
        return disputed(_STATUS, "session", "stored as delisted")
    if session.value.state != "traded":
        if bar is not None and (bar["volume"] or bar["amount"]):
            return disputed(_STATUS, "session", "the lake holds a trade")
        after = _status(case, key, session.value, status)
        return [_settled(_STATUS, "session", session.value.state, status, after)]

    found = resolve_print(case.readings, case.block)
    if found.value is None:
        return disputed(_BARS, "print", found.reason)
    if bar is None:
        # A bar without a factor would break every adjusted series across it.
        return disputed(_BARS, "print", "no stored bar, and its factor is undecided")
    verdicts = [_settled(_BARS, "print", "traded", bar, _bar(case, found.value, bar))]
    after = _status(case, key, session.value, status)
    if after is not status:
        verdicts.append(_settled(_STATUS, "print", "traded", status, after))
    return verdicts


def _said(evidence: str) -> str:
    """The readings without when and where they were fetched: the same words are no news."""
    kept = json.loads(evidence)
    for reading in kept["readings"]:
        del reading["ref"], reading["fetched_at"]
    return json.dumps(kept, sort_keys=True)


def _is_news(found: _Verdict, evidence: str, last: Row | None) -> bool:
    """Whether *found* adds anything to the decision in force."""
    if last is None:
        return True
    if found.verdict == "agrees" and last["verdict"] == "settled":
        return last["after"] != encode_row(found.after)
    return (
        last["verdict"],
        last["state"],
        last["reason"],
        last["rule"],
        last["rule_version"],
    ) != (
        found.verdict,
        found.state,
        found.reason or None,
        found.rule,
        RULE_VERSIONS[found.rule],
    ) or _said(last["evidence"]) != _said(evidence)


def decide_cells(config: Config, cases: Iterable[Case], *, limit: int, apply: bool = False) -> dict:
    """Judge every case and, with *apply*, publish what they settle; the report either way.

    Publishes nothing at all when more than *limit* rows would change. A
    decision that was undone is not taken again by the same rule version.
    """
    from cnequity.storage.lake_write import planned_on

    by_key: dict[Key, Case] = {}
    for case in cases:
        if case.key in by_key:
            raise ValueError(f"two cases for {case.key}")
        by_key[case.key] = case
    report: dict = {"applied": False, "cases": len(by_key), "rows": 0}
    if not by_key:
        return report
    days = sorted({day for _, day in by_key})
    with planned_on(config):
        context = ReadContext.capture(config, _INPUTS, {})
        listings = {
            r["symbol"]: r
            for r in scan_rows(config, "instruments", context)
            .select("symbol", "list_date", "delist_date")
            .iter_rows(named=True)
        }
        calendar = scan_rows(
            config,
            "trading_calendar",
            context,
            partition_col="trade_date",
            start=days[0],
            end=days[-1],
        )
        sessions = set(calendar.filter(pl.col("is_trading"))["trade_date"])
        stored = {name: _stored(config, name, context, by_key) for name in (_BARS, _STATUS)}
        known = decision_log(config, context, start=days[0], end=days[-1])
        standing, in_force = (
            {(r["dataset"], r["symbol"], r["trade_date"]): r for r in rows.iter_rows(named=True)}
            for rows in (last_of_each(known), in_force_of_each(known))
        )
        now = datetime.now(timezone.utc)
        log: list[Row] = []
        changes: dict[str, dict[Key, Row | None]] = {_BARS: {}, _STATUS: {}}
        verdicts: Counter = Counter()
        reasons: Counter = Counter()
        for key, case in sorted(by_key.items()):
            bar, status = stored[_BARS].get(key), stored[_STATUS].get(key)
            why = _ineligible(key, case, listings, sessions)
            judged = (
                [_Verdict(_STATUS, "session", "disputed", None, why, status)]
                if why
                else _judge(case, key, bar, status)
            )
            evidence = case.to_json()
            if any(
                last["verdict"] == "reverted" and last["rule_version"] == RULE_VERSIONS[v.rule]
                for v in judged
                if (last := in_force.get((v.dataset, *key))) and last["rule"] == v.rule
            ):
                verdicts["undone before"] += 1
                continue
            for found in judged:
                verdicts[found.verdict] += 1
                if found.reason:
                    reasons[found.reason] += 1
                if found.verdict == "settled":
                    changes[found.dataset][key] = found.after
                if _is_news(found, evidence, standing.get((found.dataset, *key))):
                    log.append(_log_row(found, key, evidence, now))
        rows = sum(len(found) for found in changes.values())
        report.update(
            rows=rows,
            by_dataset={name: len(found) for name, found in changes.items() if found},
            verdicts=dict(verdicts),
            disputed=dict(reasons),
            decisions=len(log),
        )
        if apply and rows > limit:
            raise ValueError(f"{rows} rows would change, more than the limit of {limit}")
        if apply and log:
            report.update(applied=True, **_publish(config, context, changes, log, "decide"))
    return report


def _log_row(found: _Verdict, key: Key, evidence: str, now: datetime) -> Row:
    return {
        "dataset": found.dataset,
        "symbol": key[0],
        "trade_date": key[1],
        "decided_at": now,
        "verdict": found.verdict,
        "state": found.state,
        "reason": found.reason or None,
        "rule": found.rule,
        "rule_version": RULE_VERSIONS[found.rule],
        "before": encode_row(found.before),
        "after": encode_row(found.after),
        "evidence": evidence,
        "source": "derived",
        "data_version": "v1",
        "fetched_at": now,
    }


def undo_decisions(config: Config, *, rule: str, rule_version: int, apply: bool = False) -> dict:
    """Put back the rows *rule_version* of *rule* replaced, where it made the last change.

    One it changed several times in a row goes back to before the first.

    A row that has changed since is left alone and listed under ``moved``:
    what replaced it is newer than the decision.
    """
    from cnequity.storage.lake_write import planned_on

    with planned_on(config):
        context = ReadContext.capture(config, (_BARS, _STATUS, DATASET), {})
        steps: dict[tuple[str, str, date], list[Row]] = {}
        for step in (
            decision_log(config, context)
            .filter(pl.col("verdict").is_in(["settled", "reverted"]))
            .sort("decided_at", descending=True)
            .iter_rows(named=True)
        ):
            steps.setdefault((step["dataset"], step["symbol"], step["trade_date"]), []).append(step)
        chosen: dict[str, dict[Key, Row]] = {_BARS: {}, _STATUS: {}}
        for (name, symbol, day), (last, *earlier) in steps.items():
            if (last["verdict"], last["rule"], last["rule_version"]) != (
                "settled",
                rule,
                rule_version,
            ):
                continue
            before = last["before"]
            for step in earlier:
                if (step["verdict"], step["rule"], step["rule_version"], step["after"]) != (
                    "settled",
                    rule,
                    rule_version,
                    before,
                ):
                    break
                before = step["before"]
            chosen[name][symbol, day] = {**last, "before": before}
        now = datetime.now(timezone.utc)
        log: list[Row] = []
        changes: dict[str, dict[Key, Row | None]] = {_BARS: {}, _STATUS: {}}
        moved = []
        for name in changes:
            current = _stored(config, name, context, chosen[name])
            for key, last in sorted(chosen[name].items()):
                if current.get(key) != decode_row(name, last["after"]):
                    moved.append((name, *key))
                    continue
                changes[name][key] = decode_row(name, last["before"])
                log.append(
                    {
                        **last,
                        "decided_at": now,
                        "fetched_at": now,
                        "verdict": "reverted",
                        "state": None,
                        "before": last["after"],
                        "after": last["before"],
                    }
                )
        report: dict = {"applied": False, "rows": len(log), "moved": moved}
        if apply and log:
            report.update(applied=True, **_publish(config, context, changes, log, "undo"))
    return report


# --- Publishing -------------------------------------------------------------


def _publish(
    config: Config,
    context: ReadContext,
    changes: Mapping[str, Mapping[Key, Row | None]],
    log: list[Row],
    action: str,
) -> dict:
    """Replace the changed rows and append *log* as one gated catalog commit."""
    from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
    from cnequity.domain.market_time import shanghai_today
    from cnequity.quality.publication import evaluate_publication
    from cnequity.query import catalog_read
    from cnequity.storage.lake_record import require_writable_lake
    from cnequity.storage.lake_write import DatasetPublish, LakeWrite

    require_writable_lake(config)
    # Scans of the plan may hold the catalog open in this process.
    catalog_read.close(config)
    run_id = f"cell-decisions-{action}-{uuid4().hex}"
    with LakeWrite(config, run_id) as write:
        for name, revision in context.revisions.items():
            write.expect(name, revision)
        for name, found in changes.items():
            if found:
                _replace(write.checkout(name), name, found)
        _append(write.checkout(DATASET), log)
        names = [name for name, found in changes.items() if found] + [DATASET]
        gate = evaluate_publication(
            replace(config, publication_gate="block"),
            run_id,
            shanghai_today(),
            {name: write.checkout(name).root for name in names},
            {
                name: [p for paths in write.checkout(name).changed().values() for p in paths]
                for name in names
            },
            repair_symbols=frozenset(symbol for found in changes.values() for symbol, _ in found),
            lake_write=write,
        )
        if gate["blocked"]:
            raise RuntimeError(f"cell decisions blocked: {gate['report_path']}")
        metadata = {
            "reason": f"cell_decisions_{action}",
            "input_revisions": dict(context.revisions),
            "publication_audit": gate["report_path"],
        }
        published = write.publish(
            {
                name: DatasetPublish(
                    int(dataset_contract(name)["schema_version"]),
                    data_contract_fingerprint(name),
                    metadata,
                )
                for name in names
            },
            message=f"{run_id}: {len(log)} decision(s)",
        )
    return {
        "revisions": {name: found.revision_id for name, found in published.items()},
        "publication_audit": gate["report_path"],
    }


def _partitions(dataset: str, rows: pl.DataFrame) -> dict[str, pl.DataFrame]:
    from cnequity.domain.datasets import granularity_for_dataset
    from cnequity.storage.parquet import _partition_values

    labels = _partition_values(rows, "trade_date", granularity_for_dataset(dataset))
    parts = rows.with_columns(labels.alias("_label")).partition_by("_label", as_dict=True)
    return {f"trade_date={value}": part.drop("_label") for (value,), part in parts.items()}


def _replace(checkout, dataset: str, changes: Mapping[Key, Row | None]) -> None:
    keys = pl.DataFrame(
        list(changes), schema={"symbol": pl.Utf8, "trade_date": pl.Date}, orient="row"
    )
    rows = pl.DataFrame(
        [row for row in changes.values() if row is not None], schema=DATASET_SCHEMAS[dataset]
    )
    added = _partitions(dataset, rows) if rows.height else {}
    for label, touched in _partitions(dataset, keys).items():
        current = checkout.rows(label)
        parts = [added[label]] if label in added else []
        if not current.is_empty():
            rest = current.join(touched, on=["symbol", "trade_date"], how="anti")
            parts = [rest, *(part.select(current.columns) for part in parts)]
        checkout.rewrite(label, pl.concat(parts))


def _append(checkout, log: list[Row]) -> None:
    rows = pl.DataFrame(log, schema=CELL_DECISIONS_SCHEMA, infer_schema_length=None)
    for label, part in _partitions(DATASET, rows).items():
        current = checkout.rows(label)
        if not current.is_empty():
            part = pl.concat([current, part.select(current.columns)])
        checkout.rewrite(label, part.sort("trade_date", "symbol", "dataset", "decided_at"))
