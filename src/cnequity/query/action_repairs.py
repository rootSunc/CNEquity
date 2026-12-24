"""Read the latest published XD/XR identity correction and verify the affected paths."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date

import polars as pl

from cnequity.query.reader import load, resolve_config
from cnequity.storage.revisions import RevisionStore


def _hash(value):
    return hashlib.sha256(
        json.dumps(value, default=str, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def rebuild_cash_paths(bars, factors, actions, removed):
    """Anchor to the first observed level. Recompute every subsequent HFQ step.

    This repair handles a complete window of cash-only events. Do not silently
    anchor after the first disputed event, carry missing prices or rewrite a
    vendor series if a factor discrepancy needs its own adjudication.
    """
    series = []
    for symbol in sorted(removed["symbol"].unique()):
        selected = pl.col("symbol") == symbol
        prices = bars.filter(selected).sort("trade_date")
        vendor = factors.filter(selected & (pl.col("adjust_type") == "hfq")).sort("trade_date")
        days = prices["trade_date"].to_list()
        if not days or days != vendor["trade_date"].to_list() or len(set(days)) != len(days):
            raise ValueError(f"{symbol}: incomplete daily price/factor pairs")
        retained = actions.filter(selected).sort("ex_date")
        disputed = removed.filter(selected)
        cash = {}
        for item in retained.iter_rows(named=True):
            day = item["ex_date"]
            if (
                item["action_type"] != "cash_dividend"
                or day in cash
                or item.get("bonus_ratio")
                or item.get("transfer_ratio")
                or item.get("allotment_ratio")
                or item.get("split_factor") not in (1, None)
            ):
                raise ValueError(f"{symbol}: independent review required for other terms")
            cash[day] = item["cash_dividend"]
        if (set(cash) | set(disputed["ex_date"])) - set(days[1:]):
            raise ValueError(f"{symbol}: missing ex-day or previous close")
        level = vendor["factor"][0]
        previous = None
        for day, price, observed in zip(days, prices["close"], vendor["factor"], strict=True):
            if not all(x is not None and math.isfinite(x) and x > 0 for x in (price, observed)):
                raise ValueError(f"{symbol}: invalid price or factor")
            if day in cash:
                if not 0 < cash[day] < previous:
                    raise ValueError(f"{symbol}: invalid dividend")
                level *= previous / (previous - cash[day])
            if not math.isclose(level, observed, rel_tol=1e-10):
                raise ValueError(f"{symbol}: published factor still disagrees on {day}")
            series.append(
                dict(
                    symbol=symbol,
                    trade_date=day,
                    close=price,
                    cash=cash.get(day, 0.0),
                    rebuilt=level,
                    observed=observed,
                )
            )
            previous = price
    return pl.DataFrame(series)


def _latest(config):
    base = config.meta_root / "repairs"
    root = base / "xdxr_identity"
    if root.is_symlink() or base.is_symlink():
        raise ValueError("invalid action evidence directory")
    published = []
    for folder in root.glob("*"):
        if not re.fullmatch("[0-9a-f]{64}", folder.name):
            continue
        if folder.is_symlink() or any(p.is_symlink() for p in folder.iterdir()):
            raise ValueError("invalid evidence path")
        receipt = folder / "publication.json"
        if receipt.is_file():
            publication = json.loads(receipt.read_text())
            if publication["id"] != folder.name or type(publication["revision"]) is not int:
                raise ValueError("mismatched repair receipt")
            published.append((folder, publication))
    return max(published, key=lambda entry: entry[1]["revision"], default=None)


def action_repair_report(*, data_root=None, config=None):
    """Check original plan, catalog receipt, replay packets, rollback and live cash paths."""
    cfg = resolve_config(data_root=data_root, config=config)
    found = _latest(cfg)
    if found is None:
        return None
    folder, publication = found
    plan = json.loads((folder / "plan.json").read_text())
    store = RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root, create=False)
    commit = store.recorded_revision("corporate_actions", publication["revision"])
    if (
        _hash(plan) != folder.name
        or commit is None
        or commit.revision_id != publication["revision_id"]
        or commit.metadata.get("repair_id") != folder.name
        or publication["run_id"] != commit.run_id
        or commit.metadata.get("base_revision_id") != plan["inputs"]["corporate_actions"]
    ):
        raise ValueError("unverified repair revision")
    originals = pl.read_parquet(folder / "removed.parquet")
    factors = pl.read_parquet(folder / "factors.parquet")
    replies = pl.read_parquet(folder / "responses.parquet")
    hashes = {s: hashlib.sha256(wire).hexdigest() for s, wire in replies.iter_rows()}
    if (
        _hash(originals.to_dicts()) != _hash(plan["removed"])
        or _hash(factors.to_dicts()) != plan["factor_digest"]
        or replies.height != len(plan["repairs"])
        or hashes != {r["requested"]: r["replacement"] for r in plan["repairs"]}
    ):
        raise ValueError("corrupt repair evidence")
    symbols = sorted(originals["symbol"].unique())
    start, end = date.fromisoformat(plan["start"]), date.fromisoformat(plan["end"])

    def published(dataset: str) -> pl.DataFrame:
        return load(dataset, config=cfg, symbols=symbols, start=start, end=end)

    current = published("corporate_actions").sort("symbol", "ex_date", "action_type")
    consistent = _hash(current.to_dicts()) == _hash(plan["kept"])
    if consistent:
        try:
            rebuilt = rebuild_cash_paths(
                published("daily_bars"), published("adj_factors"), current, originals
            )
            consistent = _hash(rebuilt.to_dicts()) == plan["factor_digest"]
        except ValueError:
            consistent = False
    return {**plan, **publication, "consistent": consistent, "series": factors.to_dicts()}
