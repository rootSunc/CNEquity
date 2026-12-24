"""Publish an approved set of missing prints with its factors, or correct only halts."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import polars as pl

from cnequity.domain.announced_halts import announced_halt_keys
from cnequity.domain.contracts import data_contract_fingerprint, dataset_contract
from cnequity.domain.datasets import granularity_for_dataset
from cnequity.quality.legacy_answers import proof_digest
from cnequity.quality.planned_coverage import ledger
from cnequity.quality.publication import evaluate_publication
from cnequity.quality.session_evidence import (
    BAR_KINDS,
    confirmed_halt,
    confirmed_print,
    factor_levels,
)
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.lake_record import require_writable_lake
from cnequity.storage.lake_write import DatasetPublish, LakeWrite, planned_on
from cnequity.storage.parquet import _partition_values
from cnequity.storage.read_context import ReadContext
from equitylake_core import coverage

_BARS, _FACTORS, _STATUS = "daily_bars", "adj_factors", "trading_status"
_KEYS = ["symbol", "trade_date"]
_INPUTS = (_BARS, _FACTORS, _STATUS, "instruments", "trading_calendar", "announcement_index")


def _indexed(frame, *columns):
    rows = json.loads(frame.write_json())
    index = {tuple(r[c] for c in columns): r for r in rows}
    if len(index) != len(rows):
        raise ValueError(f"Duplicate reviewed input on {columns}")
    return index


def _check_window(kind, symbol, items, proof, sessions, bars, factors, actions):
    """Require a whole listing prefix or one gap bracketed by adjacent sessions."""
    days = sorted(date.fromisoformat(r["trade_date"]) for r in items)
    first, last = days[0], days[-1]
    listing = kind == "listing_bars"
    i, j = sessions.index(first), sessions.index(last)
    if (
        sessions[i : j + 1] != days
        or j + 1 >= len(sessions)
        or (listing and str(first) != proof["master"]["list_date"])
        or (not listing and (not i or len(days) != 1))
    ):
        raise ValueError("Not a contiguous listing prefix or isolated gap")
    neighbors = [sessions[j + 1]] if listing else [sessions[i - 1], sessions[j + 1]]
    anchors = []
    for d in neighbors:
        key = (symbol, str(d))
        bar, factor = bars.get(key), factors.get(key)
        if not bar or not factor or not bar["volume"] > 0 or factor["adjust_type"] != "hfq":
            raise ValueError("Missing adjacent print or HFQ")
        anchors.append(dict(bar=bar, factor=factor))
    if anchors != proof["anchors"]:
        raise ValueError("Adjacent rows changed after review")
    start, end = min(first, neighbors[0]), neighbors[-1]
    if any(s == symbol and start <= d <= end for s, d in actions):
        raise ValueError("Corporate action inside the factor window")
    levels = factor_levels(proof["hfq"], symbol, end)
    value = anchors[0]["factor"]["factor"]
    if (
        (listing and value != 1)
        or any(r["factor"] != value for r in items)
        or any(a["factor"]["factor"] != value for a in anchors)
        or any(levels[max(t for t in levels if t <= d)] != value for d in days + neighbors)
        or any(start <= t <= end and v != value for t, v in levels.items())
    ):
        raise ValueError("Unconfirmed factor continuity")


def _answers(catalog, rows, run):
    answers = coverage.attempted(catalog, _BARS)
    current = {
        (r["entity"], r["period"]): r
        for r in answers.filter(pl.col("period").is_in([i["trade_date"] for i in rows])).iter_rows(
            named=True
        )
    }
    states = set()
    for item in rows:
        prior = current.get((item["symbol"], item["trade_date"]))
        if prior and prior["run"] == run and prior["outcome"] == "complete":
            states.add("published")
        elif (
            prior
            and prior["run"] == "seed:meta-state:answered"
            and prior["outcome"] == "empty"
            and prior["at"].isoformat() == item["prior_at"]
            and prior["note"] is None
        ):
            states.add("original")
        else:
            raise ValueError("Reviewed coverage answer changed")
    return states


def _plan(config, batch, context, run):
    kind, proofs = batch["kind"], batch["proofs"]
    prints = kind in BAR_KINDS
    grouped = defaultdict(list)
    for r in batch["rows"]:
        grouped[r["symbol"]].append(r)
    if grouped.keys() != proofs.keys():
        raise ValueError("Evidence and reviewed securities differ")
    days = [date.fromisoformat(r["trade_date"]) for r in batch["rows"]]
    lo, hi = min(days) - timedelta(days=16), max(days) + timedelta(days=16)

    def scan(name, **kwargs):
        return scan_dataset(config, name, context=context, symbols=sorted(grouped), **kwargs)

    instruments = _indexed(
        scan("instruments")
        .select("symbol", "asset_type", "list_date", "delist_date", "prev_symbol")
        .collect(),
        "symbol",
    )
    calendar = (
        scan_dataset(config, "trading_calendar", context=context)
        .select("trade_date", "is_trading")
        .collect()
    )
    if calendar["trade_date"].n_unique() != calendar.height:
        raise ValueError("Ambiguous sessions")
    sessions = calendar.filter(pl.col("is_trading"))["trade_date"].sort().to_list()
    notices = scan("announcement_index", partition_col="announce_date", start=lo, end=hi).collect()
    tables = {
        ds: scan(ds, partition_col="trade_date", start=lo, end=hi).collect()
        for ds in (_BARS, _FACTORS, _STATUS)
    }
    bars, factors, statuses = (_indexed(tables[ds], *_KEYS) for ds in (_BARS, _FACTORS, _STATUS))
    states = set()
    output = defaultdict(list)
    actions = []
    halts = set()
    if prints:
        actions = (
            scan("corporate_actions", partition_col="ex_date", start=lo, end=hi)
            .select("symbol", "ex_date")
            .collect()
            .rows()
        )
        halts = announced_halt_keys(notices, sessions)
        with ledger(config) as catalog:
            states.update(_answers(catalog, batch["rows"], run))
    for symbol, items in grouped.items():
        proof = proofs[symbol]
        master = instruments.get((symbol,))
        if not master or master != proof["master"] or master["asset_type"] != "stock":
            raise ValueError("Stock identity changed")
        if prints:
            _check_window(kind, symbol, items, proof, sessions, bars, factors, actions)
        elif kind != "snapshot_halts":
            notice = proof["index"]
            found = notices.filter(
                pl.col("symbol") == symbol, pl.col("announcement_id") == notice["announcement_id"]
            )
            if notice["source"] != "cninfo" or json.loads(
                found.select(
                    "symbol", "url", "announcement_id", "announce_date", "source"
                ).write_json()
            ) != [notice]:
                raise ValueError("Issuer disclosure changed")
        for item in items:
            key = symbol, item["trade_date"]
            day = date.fromisoformat(key[1])
            prior = item["prior_status"]
            if (
                day not in sessions
                or key[1] < master["list_date"]
                or (master["delist_date"] and key[1] >= master["delist_date"])
                or (prior["symbol"], prior["trade_date"]) != key
            ):
                raise ValueError("Not a listed session for this security")
            bar, factor, status = bars.get(key), factors.get(key), statuses.get(key)
            if prints:
                if (
                    prior != status
                    or prior["status"] != "normal"
                    or prior["is_trading"] is not True
                    or prior["risk_warning"] is not False
                    or prior["source"] != "baostock"
                    or (symbol, day) in halts
                ):
                    raise ValueError("Trading status conflicts with print")
                quote = confirmed_print(kind, symbol, day, proof)
                if (quote["amount"], quote["volume"]) != (item["amount"], item["volume"]):
                    raise ValueError("Reviewed turnover differs")
                output[_BARS].append(quote)
                output[_FACTORS].append(
                    dict(
                        symbol=symbol,
                        trade_date=day,
                        adjust_type="hfq",
                        factor=item["factor"],
                        source="sina",
                        data_version="v1",
                        fetched_at=datetime.fromisoformat(proof["hfq"]["captured_at"]),
                    )
                )
                states.add("original" if bar is None and factor is None else "published")
            else:
                if (
                    bar != item["prior_bar"]
                    or factor != item["prior_factor"]
                    or (bar is None) != (factor is None)
                    or (bar and (bar["volume"] != 0 or bar["amount"] != 0))
                ):
                    raise ValueError("Conflicting print or changed factor for halt")
                output[_STATUS].append(confirmed_halt(kind, symbol, day, proof, prior))
                states.add("original" if status == prior else "published")
    for ds, rows in output.items():
        if any(set(r) != set(tables[ds].columns) for r in rows):
            raise ValueError("Unexpected columns in session repair")
    frames = {ds: pl.DataFrame(rows, schema=tables[ds].schema) for ds, rows in output.items()}
    if states == {"published"}:
        # A commit can survive a crash before its external receipt is written.
        for ds, frame in frames.items():
            current = tables[ds].join(frame.select(_KEYS), on=_KEYS, how="semi")
            if not current.sort(_KEYS).equals(frame.sort(_KEYS)):
                raise ValueError("Published rows differ from reviewed result")
        return {}
    if states != {"original"}:
        raise ValueError("Partially changed review")
    return frames


def _stage(checkout, name, frame):
    labels = _partition_values(frame, "trade_date", granularity_for_dataset(name))
    for (value,), group in (
        frame.with_columns(labels.alias("_label")).partition_by("_label", as_dict=True).items()
    ):
        label = f"trade_date={value}"
        current = checkout.rows(label)
        group = group.drop("_label")
        if not current.is_empty():
            rest = current.join(group.select(_KEYS), on=_KEYS, how="anti")
            if current.height - rest.height != (group.height if name == _STATUS else 0):
                raise ValueError("Unexpected rows in reviewed partition")
            group = pl.concat([rest, group.select(current.columns)])
        elif name == _STATUS:
            raise ValueError("Missing status partition")
        checkout.rewrite(label, group)


def _publish(config, frames, batch, digest, inputs, run):
    from cnequity.query import catalog_read

    require_writable_lake(config)
    catalog_read.close(config)
    run_id = f"repair-{batch['kind']}-{uuid4().hex}"
    rows = batch["rows"]
    with LakeWrite(config, run_id) as write:
        for name, revision in inputs.items():
            write.expect(name, revision)
        for name, frame in frames.items():
            _stage(write.checkout(name), name, frame)
        files = {
            name: [p for paths in write.checkout(name).changed().values() for p in paths]
            for name in frames
        }
        if not all(files.values()):
            raise ValueError("Incomplete staged correction")
        report = evaluate_publication(
            replace(config, publication_gate="block"),
            run_id,
            datetime.now(UTC).date(),
            {name: write.checkout(name).root for name in frames},
            files,
            repair_symbols=frozenset(r["symbol"] for r in rows),
            lake_write=write,
        )
        if report["blocked"]:
            raise RuntimeError(f"Session repair blocked: {report['report_path']}")
        metadata = dict(
            reason=batch["kind"],
            approval_sha256=digest,
            input_revisions=inputs,
            prior_rows=rows,
            publication_audit=report["report_path"],
        )
        publications = {
            name: DatasetPublish(
                int(dataset_contract(name)["schema_version"]),
                data_contract_fingerprint(name),
                metadata,
            )
            for name in frames
        }

        def check_answers(catalog):
            if _answers(catalog, rows, run) != {"original"}:
                return "Coverage moved before commit"
            return None

        def record(tx):
            now = datetime.now(UTC)
            tx.record_frame(
                coverage.ATTEMPTS,
                pl.DataFrame(
                    [
                        dict(
                            dataset=_BARS,
                            period=r["trade_date"],
                            entity=r["symbol"],
                            run=run,
                            asked_at=now,
                            outcome="complete",
                            note="Reviewed stock print",
                        )
                        for r in rows
                    ]
                ),
            )

        if _BARS in frames:
            write.check("reviewed answers", check_answers)
        revisions = write.publish(
            publications,
            message=f"Reviewed {batch['kind']}",
            record=record if _BARS in frames else None,
        )
        return dict(
            revisions={k: r.revision_id for k, r in revisions.items()},
            publication_audit=report["report_path"],
        )


def reviewed_sessions(config, batch, digest, apply):
    from cnequity.storage.repairs.reviewed import held_bar_keys

    if proof_digest(batch) != digest or held_bar_keys(config).intersection(
        (r["symbol"], r["trade_date"]) for r in batch["rows"]
    ):
        raise ValueError("Changed or held session review")
    run = f"repair:{batch['kind']}:{digest}"
    inputs = (*_INPUTS, "corporate_actions") if batch["kind"] in BAR_KINDS else _INPUTS
    with planned_on(config):
        context = ReadContext.capture(config, inputs, {})
        frames = _plan(config, batch, context, run)
        if not frames:
            return dict(applied=False, rows=0, recovered=True)
        result = (
            _publish(config, frames, batch, digest, dict(context.revisions), run) if apply else {}
        )
        return dict(applied=apply, rows=len(batch["rows"]), **result)
