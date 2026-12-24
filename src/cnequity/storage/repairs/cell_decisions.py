"""Correct stored bars and statuses by rule, and keep why: ``cell_decisions``.

:func:`decide_cells` takes what several sources said about some sessions
(:class:`Case`), asks ``domain.session_rules`` for the one answer that explains
them, and publishes the corrected ``daily_bars`` and ``trading_status`` rows
(and the ``adj_factors`` row of a bar the lake lacked) together with a decision for each, in one catalog commit. Readings that no
answer explains change nothing and are kept as ``disputed``.

:func:`undo_decisions` puts back the rows one version of a rule replaced.

There is no approval to give: evidence either settles a session or it does
not. What bounds a run is *limit*, the number of rows it may change.
"""

from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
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
    carried_factor,
    resolve_pre_close,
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

_BARS, _FACTORS, _STATUS = "daily_bars", "adj_factors", "trading_status"
#: What a decision may change, in the order an undo reports it.
_TARGETS = (_BARS, _FACTORS, _STATUS)
_INPUTS = (*_TARGETS, "corporate_actions", "instruments", "trading_calendar", DATASET)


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
                "pre_close": None if o.pre_close is None else str(o.pre_close),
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
                    number(r["pre_close"]),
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
    if dataset == _FACTORS:
        rows = rows.filter(pl.col("adjust_type") == "hfq")
    found = {(r["symbol"], r["trade_date"]): r for r in rows.iter_rows(named=True)}
    if len(found) != rows.height:
        raise ValueError(f"{dataset}: duplicate keys")
    return found


# --- Deciding ---------------------------------------------------------------


class _History:
    """The stored bars, factors and ex-dates around a security's sessions.

    A bar added for one session is a neighbour of the next, so :meth:`add`
    keeps the history current while a run goes through the days in order.
    """

    def __init__(self, bars: Iterable[Row], factors: Iterable[Row], actions: Iterable[date]):
        self._bars = {r["trade_date"]: r for r in bars}
        self._factors = {r["trade_date"]: r for r in factors}
        self._actions = sorted(actions)
        self._days = sorted(self._bars)

    def add(self, bar: Row) -> None:
        self._bars[bar["trade_date"]] = bar
        self._days = sorted(self._bars)

    def acted(self, after: date | None, through: date) -> bool:
        """Whether an action took effect later than *after* and by *through*."""
        first = 0 if after is None else bisect_right(self._actions, after)
        return bisect_right(self._actions, through) > first

    def bar_before(self, day: date) -> Row | None:
        i = bisect_left(self._days, day)
        return self._bars[self._days[i - 1]] if i else None

    def bar_after(self, day: date) -> Row | None:
        i = bisect_right(self._days, day)
        return self._bars[self._days[i]] if i < len(self._days) else None

    def factors_around(self, day: date) -> tuple[Row | None, Row | None]:
        days = sorted(self._factors)
        i, j = bisect_left(days, day), bisect_right(days, day)
        return (
            self._factors[days[i - 1]] if i else None,
            self._factors[days[j]] if j < len(days) else None,
        )


def _histories(config: Config, context: ReadContext, symbols: Iterable[str]) -> dict[str, _History]:
    names = sorted(set(symbols))
    if not names:
        return {}

    def grouped(rows: pl.DataFrame) -> dict[str, list[Row]]:
        found: dict[str, list[Row]] = defaultdict(list)
        for row in rows.iter_rows(named=True):
            found[row["symbol"]].append(row)
        return found

    bars = grouped(
        scan_rows(config, _BARS, context, symbols=names).select(
            "symbol", "trade_date", "close", "pre_close"
        )
    )
    factors = grouped(
        scan_rows(config, _FACTORS, context, symbols=names).filter(pl.col("adjust_type") == "hfq")
    )
    actions = grouped(
        scan_rows(config, "corporate_actions", context, symbols=names)
        .select("symbol", "ex_date")
        .drop_nulls()
    )
    return {s: _History(bars[s], factors[s], {r["ex_date"] for r in actions[s]}) for s in names}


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


def _pre_close(case: Case, day: date, history: _History | None) -> tuple[float | None, str]:
    """The confirmed previous close, or why a stated one was not confirmed."""
    if history is None or not any(o.pre_close for o in case.readings):
        return None, ""
    last = history.bar_before(day)
    found = resolve_pre_close(
        case.readings,
        None if last is None else Decimal(str(last["close"])),
        acted=last is not None and history.acted(last["trade_date"], day),
    )
    if found.value is None:
        return None, f"previous close: {found.reason}"
    return float(found.value), ""


def _new_factor(
    key: Key, found: Print, history: _History, next_session: date | None
) -> tuple[Row | None, str]:
    """The factor row of a session the lake missed, or why it stays unknown."""
    symbol, day = key
    before, after = history.factors_around(day)
    carried = carried_factor(
        None if before is None else before["factor"],
        None if after is None else after["factor"],
        acted=after is not None
        and history.acted(None if before is None else before["trade_date"], after["trade_date"]),
    )
    if carried.value is None:
        return None, carried.reason
    assert after is not None
    # A second witness that nothing happened: the next session, if the lake
    # holds it, opened from this close.
    following = history.bar_after(day)
    if (
        following is not None
        and following["trade_date"] == next_session
        and following["pre_close"]
        and Decimal(str(following["pre_close"])) != found.prices[3]
    ):
        return None, "the next session's previous close is not this close"
    return {**(before or after), "trade_date": day, "factor": carried.value}, ""


def _bar(case: Case, found: Print, stored: Row, pre_close: float | None) -> Row:
    """*stored* with what the print contradicts; an amount already right to the yuan stays."""
    volume = found.volume
    prices = dict(zip(("open", "high", "low", "close"), map(float, found.prices), strict=True))
    amount = stored["amount"]
    if found.amount is not None:
        exact = float(found.amount)
        if amount is None or abs(amount - exact) > max(1.0, exact / 1e7):
            amount = exact
    changed = {**prices, "volume": volume, "amount": amount}
    if pre_close is not None:
        changed["pre_close"] = pre_close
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


def _settled(
    dataset: str, rule: str, state: str, before: Row | None, after: Row, reason: str = ""
) -> _Verdict:
    verdict = "agrees" if after is before else "settled"
    return _Verdict(dataset, rule, verdict, state, reason, before, after)


def _judge(
    case: Case,
    key: Key,
    stored: Mapping[str, Row | None],
    history: _History | None,
    next_session: date | None,
) -> list[_Verdict]:
    bar, status = stored[_BARS], stored[_STATUS]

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
    assert history is not None
    pre_close, doubt = _pre_close(case, key[1], history)
    rule, verdicts = "print", []
    if bar is None:
        rule = "missing_print"
        if stored[_FACTORS] is None:
            # A bar without a factor would break every adjusted series across it.
            factor, reason = _new_factor(key, found.value, history, next_session)
            if factor is None:
                return disputed(_BARS, rule, f"no stored bar, and its factor: {reason}")
            verdicts.append(_settled(_FACTORS, rule, "traded", None, factor))
    empty = dict.fromkeys(DATASET_SCHEMAS[_BARS]) | {
        "symbol": key[0],
        "trade_date": key[1],
        "data_version": "v2",
    }
    after = _bar(case, found.value, bar or empty, pre_close)
    verdicts.append(_settled(_BARS, rule, "traded", bar, after, doubt))
    after = _status(case, key, session.value, status)
    if after is not status:
        verdicts.append(_settled(_STATUS, rule, "traded", status, after))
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
        )
        opened = sorted(set(calendar.filter(pl.col("is_trading"))["trade_date"]))
        sessions = set(opened)
        stored = {name: _stored(config, name, context, by_key) for name in _TARGETS}
        # Only a session somebody saw trade has a neighbourhood to look at.
        histories = _histories(
            config, context, {k[0] for k, c in by_key.items() if any(o.volume for o in c.readings)}
        )
        known = decision_log(config, context, start=days[0], end=days[-1])
        standing, in_force = (
            {(r["dataset"], r["symbol"], r["trade_date"]): r for r in rows.iter_rows(named=True)}
            for rows in (last_of_each(known), in_force_of_each(known))
        )
        now = datetime.now(timezone.utc)
        log: list[Row] = []
        changes: dict[str, dict[Key, Row | None]] = {name: {} for name in _TARGETS}
        verdicts: Counter = Counter()
        reasons: Counter = Counter()
        for key, case in sorted(by_key.items()):
            here = {name: rows.get(key) for name, rows in stored.items()}
            history = histories.get(key[0])
            later = bisect_right(opened, key[1])
            why = _ineligible(key, case, listings, sessions)
            judged = (
                [_Verdict(_STATUS, "session", "disputed", None, why, here[_STATUS])]
                if why
                else _judge(
                    case, key, here, history, opened[later] if later < len(opened) else None
                )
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
                    if found.dataset == _BARS and found.before is None and found.after:
                        assert history is not None
                        history.add(found.after)
                if _is_news(found, evidence, standing.get((found.dataset, *key))):
                    log.append(_log_row(found, key, evidence, now))
        rows = sum(len(found) for found in changes.values())
        report.update(
            rows=rows,
            changed=sorted({key for found in changes.values() for key in found}),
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


def _standing(newest_first: list[Row]) -> list[Row]:
    """The corrections of one row still in effect: an undo cancels those it went back over."""
    found = []
    target: str | None = None
    undoing = False
    for step in newest_first:
        if step["verdict"] == "reverted":
            target, undoing = step["after"], True
        elif undoing:
            undoing = step["before"] != target
        else:
            found.append(step)
    return found


def undo_decisions(config: Config, *, rule: str, rule_version: int, apply: bool = False) -> dict:
    """Put back the rows *rule_version* of *rule* replaced, where it made the last change.

    One it changed several times in a row goes back to before the first.

    A row that has changed since is left alone and listed under ``moved``:
    what replaced it is newer than the decision. The rows a rule changed for
    one session go back together or not at all, so no bar loses its factor.
    """
    from cnequity.storage.lake_write import planned_on

    with planned_on(config):
        context = ReadContext.capture(config, (*_TARGETS, DATASET), {})
        steps: dict[tuple[str, str, date], list[Row]] = {}
        for step in (
            decision_log(config, context)
            .filter(pl.col("verdict").is_in(["settled", "reverted"]))
            .sort("decided_at", descending=True)
            .iter_rows(named=True)
        ):
            steps.setdefault((step["dataset"], step["symbol"], step["trade_date"]), []).append(step)
        chosen: dict[str, dict[Key, Row]] = {name: {} for name in _TARGETS}
        moved: set[tuple[str, str, date]] = set()

        def ours(step: Row) -> bool:
            return (step["rule"], step["rule_version"]) == (rule, rule_version)

        for (name, symbol, day), newest_first in steps.items():
            standing = _standing(newest_first)
            if not any(map(ours, standing)):
                continue
            if not ours(standing[0]):  # another rule has changed the row since
                moved.add((name, symbol, day))
                continue
            before = standing[0]["before"]
            for step in standing[1:]:
                if not ours(step) or step["after"] != before:
                    break
                before = step["before"]
            chosen[name][symbol, day] = {**standing[0], "before": before}
        now = datetime.now(timezone.utc)
        log: list[Row] = []
        changes: dict[str, dict[Key, Row | None]] = {name: {} for name in _TARGETS}
        for name, rows in chosen.items():
            current = _stored(config, name, context, rows)
            moved |= {
                (name, *key)
                for key, last in rows.items()
                if current.get(key) != decode_row(name, last["after"])
            }
        kept = {(symbol, day) for _, symbol, day in moved}
        for name, rows in chosen.items():
            for key, last in sorted(rows.items()):
                if key in kept:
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
        report: dict = {"applied": False, "rows": len(log), "moved": sorted(moved)}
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
    on = ["symbol", "trade_date"]
    keys = pl.DataFrame(
        list(changes), schema={"symbol": pl.Utf8, "trade_date": pl.Date}, orient="row"
    )
    if dataset == _FACTORS:
        on.append("adjust_type")
        keys = keys.with_columns(pl.lit("hfq").alias("adjust_type"))
    rows = pl.DataFrame(
        [row for row in changes.values() if row is not None], schema=DATASET_SCHEMAS[dataset]
    )
    added = _partitions(dataset, rows) if rows.height else {}
    for label, touched in _partitions(dataset, keys).items():
        current = checkout.rows(label)
        parts = [added[label]] if label in added else []
        if not current.is_empty():
            rest = current.join(touched, on=on, how="anti")
            parts = [rest, *(part.select(current.columns) for part in parts)]
        checkout.rewrite(label, pl.concat(parts))


def _append(checkout, log: list[Row]) -> None:
    rows = pl.DataFrame(log, schema=CELL_DECISIONS_SCHEMA, infer_schema_length=None)
    for label, part in _partitions(DATASET, rows).items():
        current = checkout.rows(label)
        if not current.is_empty():
            part = pl.concat([current, part.select(current.columns)])
        checkout.rewrite(label, part.sort("trade_date", "symbol", "dataset", "decided_at"))
