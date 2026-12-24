"""One reviewed batch of terminal halts for one interrupted bars derivation.

The per-user approval is named after the debt, outside the lake. It binds
the lake, the exact debt file, each expected prior status and an archived
Baostock response. Never discover or authorize additional cases on a retry.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import polars as pl

from cnequity.config import Config
from cnequity.config.locate import user_config_path
from cnequity.datasets.daily_bars.baostock_history import reviewed_suspension
from cnequity.derive.owed import Owed
from cnequity.domain.schemas import with_provenance
from cnequity.domain.symbols import is_all_a_symbol, is_baostock_stock, to_baostock_symbol
from cnequity.domain.trading_status import DERIVED_BAR_GAP_SOURCE, STATUS_SUSPENDED
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.lake_write import planned_on
from cnequity.storage.read_context import ReadContext, revision_store
from cnequity.storage.repairs.publish import publish_staged

_INPUTS = ("instruments", "trading_calendar", "delisting_evidence", "daily_bars", "trading_status")


def approval_path(debt: Owed) -> Path:
    return user_config_path().parent / "approvals" / "terminal-suspensions" / debt.path.name


def _evidence(batch: dict, windows: list[tuple[date, date]]) -> list[dict]:
    seen: set[str] = set()
    evidence = []
    for item in batch["rows"]:
        symbol = item["symbol"]
        code, _, exchange = symbol.partition(".")
        day = date.fromisoformat(item["trade_date"])
        removal = date.fromisoformat(item["delist_date"])
        if (
            symbol in seen
            or not is_all_a_symbol(code, exchange)
            or not is_baostock_stock(symbol)
            or not any(start <= day <= end for start, end in windows)
            or day >= removal
            or item["prior_source"] not in (None, DERIVED_BAR_GAP_SOURCE)
        ):
            raise ValueError(f"Invalid terminal suspension scope for {symbol} on {day}")
        seen.add(symbol)
        capture = item["baostock"]
        raw = reviewed_suspension(capture, to_baostock_symbol(symbol), day)
        if item["risk_warning"] is not (raw["isST"] == "1"):
            raise ValueError(f"ST designation differs for {symbol} on {day}")
        evidence.append(
            {
                **{k: v for k, v in item.items() if k != "baostock"},
                "captured_at": capture["captured_at"],
                "sha256": capture["sha256"],
                "observation": raw,
            }
        )
    if not evidence:
        raise ValueError("Empty terminal suspension approval")
    return evidence


def _plan(config, context, evidence):
    symbols = [item["symbol"] for item in evidence]

    def scan(name):
        # Do not collapse duplicate keys before checking for conflicts.
        return scan_dataset(config, name, context=context, symbols=symbols).collect()

    def observations(name):
        days = [date.fromisoformat(item["trade_date"]) for item in evidence]
        return (
            scan_dataset(
                config,
                name,
                context=context,
                symbols=symbols,
                partition_col="trade_date",
                start=min(days),
                end=max(days),
            )
            .filter(pl.col("trade_date").is_in(days))
            .collect()
        )

    master = scan("instruments")
    delistings = scan("delisting_evidence")
    calendar = (
        scan_dataset(config, "trading_calendar", context=context)
        .select("trade_date", "is_trading")
        .collect()
    )
    sessions = dict(calendar.iter_rows())
    if len(sessions) != calendar.height:
        raise ValueError("Ambiguous published calendar")
    bars, statuses = observations("daily_bars"), observations("trading_status")
    changes, prior = [], []
    for item in evidence:
        symbol = item["symbol"]
        day = date.fromisoformat(item["trade_date"])
        removal = date.fromisoformat(item["delist_date"])
        stock = pl.col("symbol") == symbol
        key = stock & (pl.col("trade_date") == day)
        listings = master.filter(stock)
        directory = delistings.filter(stock)
        if (
            listings.height != 1
            or listings["asset_type"].item() != "stock"
            or listings["delist_date"].item() != removal
            or listings["list_date"].item() is None
            or listings["list_date"].item() > day
            or directory.filter(pl.col("source") == "baostock")
            .select("status", "delist_date")
            .rows()
            != [("delisted", removal)]
            or not directory.filter(
                (pl.col("status") != "delisted")
                | (pl.col("delist_date") != removal)
                | (pl.col("last_traded_date") >= day)
            ).is_empty()
            or sessions.get(day) is not True
            or removal not in sessions
            or any(
                sessions.get(day + timedelta(days=n)) is not False
                for n in range(1, (removal - day).days)
            )
        ):
            raise ValueError(f"Unverified last listed session for {symbol} on {day}")
        if "last_traded_date" in item:
            last = date.fromisoformat(item["last_traded_date"])
            reported = directory.filter(pl.col("source") == "sina")["last_traded_date"]
            if last >= day or reported.to_list() != [last]:
                raise ValueError(f"Last trade changed for {symbol} on {day}")
        printed = bars.filter(key)
        if "prior_bar" in item:
            expected_bar = [] if item["prior_bar"] is None else [item["prior_bar"]]
            if json.loads(printed.write_json()) != expected_bar:
                raise ValueError(f"Daily bar changed since review for {symbol} on {day}")
        if printed.height > 1 or (
            printed.height
            and (printed["volume"].item() != 0 or printed["amount"].item() not in (0, None))
        ):
            raise ValueError(f"Conflicting daily bar for {symbol} on {day}")

        previous = statuses.filter(key)
        risk = item["risk_warning"]
        state = previous.select("source", "is_trading", "status", "risk_warning").rows()
        if state == [("baostock", False, STATUS_SUSPENDED, risk)]:
            continue  # the publish committed before a downstream interruption
        expected = (
            [(DERIVED_BAR_GAP_SOURCE, False, STATUS_SUSPENDED, risk)]
            if item["prior_source"]
            else []
        )
        if "prior_status" in item:
            expected_rows = [] if item["prior_status"] is None else [item["prior_status"]]
            if json.loads(previous.write_json()) != expected_rows:
                raise ValueError(f"Historical status changed for {symbol} on {day}")
        if state != expected:
            raise ValueError(f"Status changed since review for {symbol} on {day}")
        prior.extend(json.loads(previous.write_json()))
        changes.append(
            dict(
                symbol=symbol,
                trade_date=day,
                is_trading=False,
                status=STATUS_SUSPENDED,
                risk_warning=risk,
                fetched_at=datetime.fromisoformat(item["captured_at"]),
            )
        )
    return changes, prior


def repair_terminal_suspensions(
    config: Config, debt: Owed, windows: list[tuple[date, date]], *, apply: bool = False
) -> dict:
    """Validate the entire approval before committing a single gated revision."""
    path = approval_path(debt)
    if debt.kind != "daily_bars" or not path.is_file():
        return {}
    raw = path.read_bytes()
    batch = json.loads(raw)
    if (
        batch["data_root"] != str(config.data_root.resolve())
        or batch["debt_sha256"] != hashlib.sha256(debt.path.read_bytes()).hexdigest()
        or not config.sources.get("baostock", False)
    ):
        raise ValueError("Terminal suspension approval does not match this lake and derivation")
    return publish_terminal_suspensions(
        config, batch, windows, hashlib.sha256(raw).hexdigest(), debt=debt.path.name, apply=apply
    )


def publish_terminal_suspensions(
    config: Config,
    batch: dict,
    windows: list[tuple[date, date]],
    digest: str,
    *,
    debt: str | None = None,
    apply: bool = False,
) -> dict:
    """Revalidate a reviewed batch for a debt or a separate maintenance approval."""
    if not config.sources.get("baostock", False):
        raise ValueError("Baostock source disabled")
    evidence = _evidence(batch, windows)
    with planned_on(config):
        context = ReadContext.capture(config, _INPUTS, {})
        changes, prior = _plan(config, context, evidence)
        report = {
            "applied": False,
            "approved": len(evidence),
            "added": len(changes) - len(prior),
            "replaced": len(prior),
            "already_confirmed": len(evidence) - len(changes),
            "approval_sha256": digest,
        }
        if not apply or not changes:
            return report
        rows = with_provenance(
            pl.DataFrame(changes), source="baostock", data_version="v1", preserve_fetched_at=True
        )
        published = publish_staged(
            config,
            revision_store(config),
            "trading_status",
            rows,
            run_id=f"terminal-suspensions-{uuid4().hex}",
            input_revisions=dict(context.revisions),
            metadata={
                "reason": "reviewed_terminal_suspensions",
                "debt": debt,
                "approval_sha256": report["approval_sha256"],
                "prior_rows": prior,
                "evidence": evidence,
            },
        )
        if published is None:
            raise RuntimeError("Terminal suspension repair produced no revision")
        return {**report, **published, "applied": True}
