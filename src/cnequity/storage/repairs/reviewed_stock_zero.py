"""Reviewed historical zero-turnover observations. No trading state is inferred."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import re
from datetime import UTC, date, datetime
from decimal import Decimal

import polars as pl

from cnequity.datasets.daily_bars.baostock_history import reviewed_observation
from cnequity.domain.symbols import is_baostock_stock, to_baostock_symbol
from cnequity.meta_layout import lake_dir
from cnequity.query.parquet_scan import scan_dataset
from equitylake_core import coverage
from equitylake_core.lock import lake_mutation_lock

KINDS = ("stock_zero", "stock_zero_notice", "stock_zero_sse")
_PRICES = ("open", "high", "low", "close")


def _notice(proof: dict, rows: list[dict]) -> None:
    """Check the pages and interval the operator reviewed, without discovering new dates."""
    from pypdf import PdfReader

    raw = base64.b64decode(proof["payload"], validate=True)
    symbol = proof["symbol"]
    start, resume = (date.fromisoformat(proof[k]) for k in ("start", "resume"))
    if (
        hashlib.sha256(raw).hexdigest() != proof["sha256"]
        or not proof["url"].startswith("https://static.cninfo.com.cn/finalpage/")
        or any(
            row["symbol"] != symbol or not start <= date.fromisoformat(row["trade_date"]) < resume
            for row in rows
        )
    ):
        raise ValueError("Unverified disclosure or dates")
    pdf = PdfReader(io.BytesIO(raw))

    def text(page):
        if not 1 <= page <= len(pdf.pages):
            raise ValueError("Invalid disclosure page")
        return re.sub(r"\s+", "", pdf.pages[page - 1].extract_text())

    def stamp(day):
        return f"{day.year}年{day.month}月{day.day}日"  # i18n-ignore

    identity = f"{proof['name']}股票代码：{symbol[:6]}"  # i18n-ignore
    history = text(proof["history_page"])
    if (
        not proof["name"]
        or identity not in text(proof["identity_page"])
        or proof["name"] not in history
        or f"{stamp(start)}在深交所停牌交易" not in history  # i18n-ignore
        or f"{stamp(resume)}在深交所恢复挂牌交易" not in history  # i18n-ignore
        or not symbol.endswith(".SZ")
    ):
        raise ValueError("Disclosure does not confirm the reviewed suspension interval")


def _check_sse(item, day, price, obs):
    """Require an explicit, flat exchange print for this exact held Shanghai session."""
    from cnequity.datasets.daily_bars.exchange_history import PARAMS, URL_ROOT, parse_sse_dayk
    from cnequity.sources.exchange import full_url

    symbol, state, proof = item["symbol"], item["prior_status"], item["dayk"]
    captured = datetime.fromisoformat(proof["captured_at"])
    raw = base64.b64decode(proof["payload"], validate=True)
    if (
        not symbol.endswith(".SH")
        or proof["url"] != full_url(URL_ROOT + symbol[:6], PARAMS)
        or captured.tzinfo is None
        or captured.date() <= day
        or captured > datetime.now(UTC)
        or hashlib.sha256(raw).hexdigest() != proof["sha256"]
        or not state
        or state["symbol"] != symbol
        or state["trade_date"] != str(day)
        or state["source"] != "baostock"
        or state["status"] != "normal"
        or state["is_trading"] is not True
        or state["risk_warning"] is not (obs["isST"] == "1")
    ):
        raise ValueError("Invalid Shanghai stock evidence or trading state")
    # The trade parser checks identity, completeness and duplicate dates, then
    # discards zero prints. Read the actual row, never infer a zero from absence.
    parse_sse_dayk(raw, symbol, trade_dates={day})
    rows = json.loads(raw, parse_float=Decimal)["kline"]
    stamp = int(day.strftime("%Y%m%d"))
    [row] = [r for r in rows if r[0] == stamp]
    if row[1:] != [price] * 4 + [0, 0]:
        raise ValueError("Shanghai stock feeds disagree")


def _check_print(item, day, *, kind):
    from cnequity.sources.ths import unwrap_jsonp

    symbol = item["symbol"]
    bar = item["prior_bar"]
    obs = reviewed_observation(item["baostock"], to_baostock_symbol(symbol), day)
    price = Decimal(str(bar["close"]))
    if (
        not is_baostock_stock(symbol)
        or bar["symbol"] != symbol
        or bar["trade_date"] != str(day)
        or bar["source"] != ("ths" if kind == "stock_zero" else "baostock")
        or not price.is_finite()
        or price <= 0
        or any(Decimal(str(bar[k])) != price or Decimal(obs[k]) != price for k in _PRICES)
        or any(bar[k] != 0 or Decimal(obs[k]) != 0 for k in ("volume", "amount"))
        or obs["tradestatus"] != "1"
        or obs["isST"] not in ("0", "1")
    ):
        raise ValueError(f"Unverified stock zero for {symbol} on {day}")
    if kind == "stock_zero_sse":
        _check_sse(item, day, price, obs)
    elif kind == "stock_zero":
        raw = item["ths"]
        if not raw.startswith(f"quotebridge_v6_line_hs_{symbol[:6]}_00_{day.year}("):
            raise ValueError("Unexpected unadjusted stock response")
        lines = unwrap_jsonp(raw)["data"].split(";")
        [line] = [v for v in lines if v.startswith(day.strftime("%Y%m%d,"))]
        values = [Decimal(x) for x in line.split(",")[1:7]]
        if values != [price] * 4 + [0, 0]:
            raise ValueError("Stock feeds disagree")


def _check_current(config, rows):
    days = [date.fromisoformat(item["trade_date"]) for item in rows]
    names = sorted({item["symbol"] for item in rows})

    def read(dataset):
        return (
            scan_dataset(
                config,
                dataset,
                symbols=names,
                partition_col="trade_date",
                start=min(days),
                end=max(days),
            )
            .filter(pl.col("trade_date").is_in(days))
            .collect()
        )

    bars, states = read("daily_bars"), read("trading_status")
    master = scan_dataset(config, "instruments", symbols=names).collect()
    for item, day in zip(rows, days, strict=True):
        symbol = item["symbol"]
        stock = pl.col("symbol") == symbol
        key = stock & (pl.col("trade_date") == day)
        previous = item["prior_status"]
        if (
            master.filter(
                stock
                & (pl.col("asset_type") == "stock")
                & (pl.col("list_date") <= day)
                & (pl.col("delist_date").is_null() | (pl.col("delist_date") > day))
            ).height
            != 1
            or json.loads(bars.filter(key).write_json()) != [item["prior_bar"]]
            or json.loads(states.filter(key).write_json())
            != ([] if previous is None else [previous])
        ):
            raise ValueError(f"Stock session changed for {symbol} on {day}")


def _validate(batch):
    rows = batch["rows"]
    kind = batch["kind"]
    if kind not in KINDS or (kind == "stock_zero_sse" and len(rows) != 1):
        raise ValueError("Invalid stock review scope")
    if kind == "stock_zero_notice":
        _notice(batch["notice"], rows)
    for item in rows:
        _check_print(item, date.fromisoformat(item["trade_date"]), kind=kind)


def _evidence_hash(batch):
    encoded = json.dumps(batch, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _check_hold(config, batch):
    from cnequity.storage.repairs.reviewed import approval_directory

    [item] = batch["rows"]
    key = {k: item[k] for k in ("symbol", "trade_date")}
    raw = (approval_directory(config) / "daily-bars-hold.json").read_bytes()
    hold = json.loads(raw)
    if (
        hashlib.sha256(raw).hexdigest() != batch["hold_sha256"]
        or hold["data_root"] != batch["data_root"]
        or hold["rows"].count(key) != 1
    ):
        raise ValueError("Shanghai stock hold changed after review")


def reviewed_stock_zero(config, batch, digest, apply):
    from cnequity.quality.planned_coverage import ledger, owed_cells, record_cell_answers

    _validate(batch)
    rows = batch["rows"]
    keys = [(item["trade_date"], item["symbol"]) for item in rows]
    run = f"repair:{batch['kind']}:{digest}"
    with lake_mutation_lock(lake_dir(config.meta_root)):
        if batch["kind"] == "stock_zero_sse":
            _check_hold(config, batch)
        _check_current(config, rows)
        with ledger(config) as catalog:
            attempts = coverage.attempted(catalog, "daily_bars")
        previous = {
            (p, s): (r, o)
            for p, s, r, o in attempts.filter(pl.col("period").is_in(sorted({d for d, _ in keys})))
            .select("period", "entity", "run", "outcome")
            .iter_rows()
        }
        if all(previous.get(k) == (run, "empty") for k in keys):
            return {"applied": False, "rows": 0, "evidence_sha256": _evidence_hash(batch)}
        days = [date.fromisoformat(d) for d, _ in keys]
        gaps = set(owed_cells(config, "daily_bars", min(days), max(days)))
        if any((d, s) in previous or (s, date.fromisoformat(d)) not in gaps for d, s in keys):
            raise ValueError("Stock coverage changed after review")
        if apply:
            record_cell_answers(
                config, "daily_bars", keys, run=run, note="Reviewed historical zero turnover"
            )
        return {"applied": apply, "rows": len(keys), "evidence_sha256": _evidence_hash(batch)}


def reviewed_zero_keys(
    config, start: date, end: date, *, hold_sha256: str | None = None
) -> set[tuple[str, date]]:
    """An empty answer alone is insufficient for the independent bar audit."""
    from cnequity.quality.planned_coverage import ledger

    directory = config.meta_root / "repairs" / "reviewed"
    files = list(directory.glob("stock_zero*-*.json"))
    if not files:
        return set()
    with ledger(config) as catalog:
        attempts = coverage.attempted(catalog, "daily_bars")
    empty = attempts.filter(
        (pl.col("outcome") == "empty")
        & pl.col("period").is_between(pl.lit(str(start)), pl.lit(str(end)))
        & pl.col("run").str.starts_with("repair:stock_zero")
    )
    keys = set()
    for run in empty["run"].unique():
        if run.count(":") != 2:
            continue
        _, kind, digest = run.split(":")
        if kind not in KINDS or (hold_sha256 is not None and kind != "stock_zero_sse"):
            continue
        path = directory / f"{kind}-{digest}.json"
        if path not in files:
            continue
        try:
            record = json.loads(path.read_bytes())
            batch = record["batch"]
            if (
                record["approval_sha256"] != digest
                or batch["kind"] != kind
                or (hold_sha256 is not None and batch.get("hold_sha256") != hold_sha256)
                or batch["data_root"] != str(config.data_root.resolve())
                or record["result"]["evidence_sha256"] != _evidence_hash(batch)
            ):
                continue
            _validate(batch)
            _check_current(config, batch["rows"])
        except (
            OSError,
            KeyError,
            ValueError,
            TypeError,
            ArithmeticError,
            pl.exceptions.PolarsError,
        ):
            continue
        approved = {(row["symbol"], row["trade_date"]) for row in batch["rows"]}
        matches = empty.filter(pl.col("run") == run).select("entity", "period")
        keys.update(
            (s, date.fromisoformat(d)) for s, d in matches.iter_rows() if (s, d) in approved
        )
    return keys
