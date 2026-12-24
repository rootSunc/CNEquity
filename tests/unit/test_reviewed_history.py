"""Approved share remainders and a deferred fund report have disjoint evidence."""

import base64
import hashlib
import json
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_bse_renames import DAYS, NEW, OLD, _master
from tests.unit.test_fund_no_print import SYMBOL, workbook
from tests.unit.test_reviewed_repairs import _approve

from cnequity.config import Config
from cnequity.datasets.daily_bars.fund_quotes import URL, parameters
from cnequity.domain.schemas import with_provenance
from cnequity.quality.planned_coverage import ledger, record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.fund_no_print import approved_no_print_keys
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs.reviewed import approval_directory, held_bar_keys, run_reviewed
from equitylake_core import coverage

STAMP = datetime(2024, 2, 1, tzinfo=UTC)
CAPTURED = (STAMP + timedelta(days=1)).isoformat()


@pytest.fixture
def lake(tmp_path, monkeypatch):
    for k in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(k, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "data")
    cfg.sources.update(exchange=True)
    return cfg


def _market(cfg, *, mapped, trading=True):
    publish_rows(cfg, "instruments", _master())
    rows = []
    for day in DAYS:
        market = dict(
            trade_date=day, open=9.0, high=9.8, low=8.9, close=9.1, pre_close=9.2, fetched_at=STAMP
        )
        if mapped:
            rows.append(dict(**market, symbol=OLD, volume=10099, amount=None, source="sina"))
        rows.append(
            dict(
                **market,
                symbol=NEW,
                volume=10000,
                amount=91000.0 if mapped else None,
                source="tdx_protocol" if mapped else "sina",
            )
        )
    frame = pl.DataFrame(rows, schema_overrides={"amount": pl.Float64}).with_columns(
        pl.lit("v2").alias("data_version")
    )
    publish_rows(cfg, "daily_bars", frame)
    for dataset, fields in [
        ("trading_status", dict(is_trading=trading, status="normal" if trading else "suspended")),
        ("adj_factors", dict(factor=1.0, adjust_type="hfq")),
    ]:
        publish_rows(
            cfg, dataset, pl.DataFrame([dict(symbol=NEW, trade_date=day, **fields) for day in DAYS])
        )
    bars = _bars(cfg)
    batch = []
    for day in DAYS[:2]:
        selected = bars.filter(pl.col("trade_date") == day)
        prior = json.loads(selected.filter(pl.col("symbol") == NEW).write_json())[0]
        quote = {k: prior[k] for k in ["symbol", "trade_date", "open", "high", "low", "close"]}
        item = dict(
            symbol=NEW,
            trade_date=str(day),
            prior_bar=prior,
            sina=dict(**quote, volume=10099),
            ths=dict(**quote, volume=10099, amount=91000.0),
            tdx=dict(**quote, volume=10000, amount=91000.0),
        )
        if mapped:
            legacy = json.loads(selected.filter(pl.col("symbol") == OLD).write_json())[0]
            item.update(
                prev_symbol=OLD, legacy_bar=legacy, legacy_sina={**item["sina"], "symbol": OLD}
            )
        batch.append(item)
    return batch


def _bars(cfg):
    return scan_dataset(cfg, "daily_bars").sort("symbol", "trade_date").collect()


@pytest.mark.parametrize("mapped", [True, False])
def test_review_changes_only_exact_current_shares_and_recovers_receipt(lake, mapped):
    rows = _market(lake, mapped=mapped)
    before = _bars(lake)
    kind = "renamed_volume" if mapped else "stock_volume"
    path = _approve(lake, kind, rows, captured_at=CAPTURED)
    assert run_reviewed(lake, date(2024, 2, 3), kind=kind) == {"applied": False, "rows": 2}
    assert _bars(lake).equals(before)
    result = run_reviewed(lake, date(2024, 2, 3), kind=kind, apply=True)
    assert result["rows"] == 2
    after = _bars(lake)
    active = (pl.col("symbol") == NEW) & pl.col("trade_date").is_in(DAYS[:2])
    assert after.filter(~active).equals(before.filter(~active))
    assert after.drop("source", "volume", "fetched_at").equals(
        before.drop("source", "volume", "fetched_at")
    )
    assert after.filter(active)["volume"].to_list() == [10099, 10099]
    assert after.filter(active)["source"].to_list() == ["sina", "sina"]
    latest = revision_store(lake).latest("daily_bars")
    assert latest.metadata["prior_rows"] == [x["prior_bar"] for x in rows]
    (lake.meta_root / "repairs" / "reviewed" / path.name).unlink()
    assert run_reviewed(lake, date(2024, 2, 3), kind=kind, apply=True) == {
        "applied": False,
        "rows": 0,
    }
    assert revision_store(lake).latest("daily_bars").revision == latest.revision


@pytest.mark.parametrize(
    "reason",
    [
        "lots",
        "price",
        "amount",
        "legacy",
        "source",
        "date",
        "symbol",
        "prior",
        "status",
        "fraction",
    ],
)
def test_one_conflict_blocks_the_complete_volume_batch(lake, reason):
    rows = _market(lake, mapped=True, trading=reason != "status")
    before = _bars(lake)
    row = rows[1]
    if reason == "lots":
        row["sina"]["volume"] = row["ths"]["volume"] = 10100
    if reason == "price":
        row["sina"]["high"] = 9.81
    if reason == "amount":
        row["tdx"]["amount"] = 91001.0
    if reason == "legacy":
        row["legacy_bar"]["volume"] = 10001
    if reason == "source":
        row["ths"]["volume"] = 10098
    if reason == "date":
        row["tdx"]["trade_date"] = str(DAYS[0])
    if reason == "symbol":
        row["legacy_sina"]["symbol"] = NEW
    if reason == "prior":
        row["prior_bar"]["pre_close"] = 9.5
    if reason == "fraction":
        row["sina"]["volume"] = 10099.2
    _approve(lake, "renamed_volume", rows, captured_at=CAPTURED)
    with pytest.raises(ValueError):
        run_reviewed(lake, date(2024, 2, 3), kind="renamed_volume", apply=True)
    assert _bars(lake).equals(before)


def _lots(cfg, kind):
    items = _market(cfg, mapped=False)
    days = DAYS[:2] if kind != "lot_history" else DAYS[2:]
    blocks = pl.DataFrame(
        [
            dict(
                symbol=NEW,
                trade_date=d,
                price=7.0,
                volume=0.1,
                amount=0.7,
                source="eastmoney",
                fetched_at=STAMP,
                data_version="v1",
            )
            for d in days
        ]
    )
    publish_rows(cfg, "block_trades", blocks)
    if kind == "lot_history":
        return items
    stored = scan_dataset(cfg, "block_trades").sort("trade_date").collect()
    for item, block in zip(items, json.loads(stored.write_json()), strict=True):
        item["block_trade"] = block
        item["block_report"] = block.copy()
        item["prints"] = [
            dict(
                SECUCODE=NEW,
                TRADE_DATE=item["trade_date"] + " 00:00:00",
                CLOSE_PRICE=9.1,
                DAILY_RANK=rank,
                DEAL_VOLUME=volume,
                DEAL_PRICE=7,
                DEAL_AMT=volume * 7,
            )
            for rank, volume in enumerate((600, 400), start=1)
        ]
        if kind == "lot_block":
            item["ths"]["volume"] += 1000
            item["tdx"]["volume"] += 1000
        item["ths"]["amount"] = item["tdx"]["amount"] = 98000.0 if kind == "lot_block" else 89000.0
    return items


@pytest.mark.parametrize(
    ("kind", "source", "shares"),
    [
        ("lot_history", "sina", 10099),
        ("lot_inclusive", "sina", 10099),
        ("lot_block", "ths", 11099),
    ],
)
def test_reviewed_lots_use_the_reported_total_once(lake, kind, source, shares):
    rows = _lots(lake, kind)
    before = _bars(lake)
    _approve(lake, kind, rows, captured_at=CAPTURED)
    day = date(2024, 2, 3)
    assert run_reviewed(lake, day, kind=kind) == {"applied": False, "rows": 2}
    assert _bars(lake).equals(before)
    assert run_reviewed(lake, day, kind=kind, apply=True)["rows"] == 2
    after = _bars(lake)
    assert before.drop("volume", "source", "fetched_at").equals(
        after.drop("volume", "source", "fetched_at")
    )
    assert after["volume"].to_list() == [shares, shares, 10000]
    assert after["source"].to_list() == [source, source, "sina"]
    assert after.tail(1).equals(before.tail(1))
    latest = revision_store(lake).latest("daily_bars")
    assert latest.metadata["evidence"] == rows
    assert (
        latest.metadata["input_revisions"]["block_trades"]
        == revision_store(lake).latest("block_trades").revision_id
    )
    assert not run_reviewed(lake, day, kind=kind, apply=True)


def test_missing_block_can_be_the_only_difference(lake):
    rows = _lots(lake, "lot_block")
    rows[0]["sina"]["volume"] = 10000
    rows[0]["ths"]["volume"] = 11000
    _approve(lake, "lot_block", rows, captured_at=CAPTURED)
    assert run_reviewed(lake, date(2024, 2, 3), kind="lot_block", apply=True)["rows"] == 2
    assert _bars(lake)["volume"].to_list() == [11000, 11099, 10000]


@pytest.mark.parametrize(
    "reason",
    [
        "missing",
        "duplicate",
        "trade",
        "date",
        "summary",
        "extra",
        "amount",
        "residual",
        "total",
        "changed",
        "shares",
    ],
)
def test_block_conflict_prevents_the_entire_batch(lake, reason):
    kind = "lot_history" if reason in ("extra", "residual") else "lot_block"
    rows = _lots(lake, kind)
    before = _bars(lake)
    item = rows[-1]
    if reason == "missing":
        item["prints"].pop()
    if reason == "duplicate":
        item["prints"][1]["DAILY_RANK"] = 1
    if reason == "trade":
        item["prints"][1]["DEAL_PRICE"] = 8
    if reason == "date":
        item["prints"][0]["TRADE_DATE"] = str(DAYS[-1]) + " 00:00:00"
    if reason == "summary":
        item["block_report"]["volume"] = 0.2
    if reason == "extra":
        item["prints"] = []
    if reason == "amount":
        item["tdx"]["amount"] += 500
    if reason == "residual":
        item["tdx"]["amount"] = item["ths"]["amount"] = 102000.0
    if reason == "total":
        item["ths"]["volume"] -= 1
    if reason == "shares":
        item["tdx"]["volume"] -= 100
    if reason == "changed":
        item["block_trade"]["data_version"] = "v2"
    _approve(lake, kind, rows, captured_at=CAPTURED)
    with pytest.raises(ValueError):
        run_reviewed(lake, date(2024, 2, 3), kind=kind, apply=True)
    assert _bars(lake).equals(before)


def _fund_attempt(cfg):
    with ledger(cfg) as c:
        return coverage.attempted(c, "daily_bars").filter(pl.col("entity") == SYMBOL).to_dicts()[0]


def _fund_approval(cfg, *, fail=""):
    day = DAYS[0]
    publish_rows(
        cfg,
        "instruments",
        pl.DataFrame(
            {
                "symbol": [SYMBOL],
                "name": ["Listed fund"],
                "asset_type": ["lof"],
                "list_date": [day],
                "delist_date": [None],
            },
            schema_overrides={"delist_date": pl.Date},
        ),
    )
    if fail == "bar":
        bar = pl.DataFrame({"symbol": [SYMBOL], "trade_date": [day], "volume": [1]})
        publish_rows(cfg, "daily_bars", with_provenance(bar, source="exchange", data_version="v2"))
    record_cell_answers(cfg, "daily_bars", [(str(day), SYMBOL)], run="prior", outcome="partial")
    previous = _fund_attempt(cfg)
    key = dict(symbol=SYMBOL, trade_date=str(day))
    directory = approval_directory(cfg)
    directory.mkdir(parents=True, exist_ok=True)
    hold = directory / "daily-bars-hold.json"
    hold.write_text(json.dumps(dict(data_root=str(cfg.data_root.resolve()), rows=[key])))
    raw = workbook(**{"交易日期": str(day), "成交金额(元)": "0.001" if fail == "traded" else "0"})
    fields = dict(
        captured_at=CAPTURED,
        workbook=base64.b64encode(raw).decode(),
        url=URL,
        request_params=parameters(day),
        hold_sha256=hashlib.sha256(hold.read_bytes()).hexdigest(),
    )
    if fail == "hold":
        hold.write_bytes(hold.read_bytes() + b" ")
    if fail == "date":
        fields["request_params"] = parameters(DAYS[1])
    row = dict(
        **key,
        prior_at=previous["at"].isoformat(),
        prior_run=previous["run"],
        proof_sha256=hashlib.sha256(raw).hexdigest(),
    )
    if fail == "digest":
        row["proof_sha256"] = "0" * 64
    if fail == "prior":
        row["prior_run"] = "changed"
    return _approve(cfg, "fund_zero", [row], **fields)


def test_held_fund_releases_after_proof_and_ledger_only(lake, monkeypatch):
    from cnequity.storage.repairs import reviewed

    path = _fund_approval(lake)
    day = DAYS[0]

    def run(apply=True):
        return run_reviewed(lake, date(2024, 2, 3), kind="fund_zero", apply=apply)

    held = {(SYMBOL, str(day))}
    assert run(False) == {"applied": False, "rows": 1}
    assert held_bar_keys(lake) == held and not approved_no_print_keys(lake)

    def interrupted(*args, **kwargs):
        raise RuntimeError("interrupted")

    with monkeypatch.context() as m:
        m.setattr(reviewed, "record_cell_answers", interrupted)
        with pytest.raises(RuntimeError, match="interrupted"):
            run()
    assert held_bar_keys(lake) == held and _fund_attempt(lake)["outcome"] == "partial"
    assert run() == {"applied": True, "rows": 1}
    assert not held_bar_keys(lake)
    assert approved_no_print_keys(lake) == {(SYMBOL, day)}
    latest = _fund_attempt(lake)
    assert latest["outcome"] == "complete"
    (lake.meta_root / "repairs" / "reviewed" / path.name).unlink()
    assert held_bar_keys(lake) == held
    assert run() == {"applied": False, "rows": 0}
    assert latest == _fund_attempt(lake) and not held_bar_keys(lake)
    assert run() == {}
    proof = lake.meta_root / "repairs" / "fund_no_print" / f"{day}-{SYMBOL}.json"
    proof.unlink()
    assert held_bar_keys(lake) == held
    assert all(
        revision_store(lake).latest(name) is None
        for name in ("daily_bars", "trading_status", "adj_factors")
    )


def test_cached_plan_reopens_fund_gap_when_only_archived_bytes_disappear(lake, monkeypatch):
    from cnequity.quality import planned_coverage as planner

    day = DAYS[0]
    lake.ingest_listed_funds = True
    monkeypatch.setattr(planner, "list_trading_dates", lambda *_: [day])
    _fund_approval(lake)
    run_reviewed(lake, date(2024, 2, 3), kind="fund_zero", apply=True)
    proof = lake.meta_root / "repairs" / "fund_no_print" / f"{day}-{SYMBOL}.json"
    payload = lake.meta_root / json.loads(proof.read_bytes())["archive"]["payload_path"]
    assert planner.owed_cells(lake, "daily_bars", day, day) == []
    offline = payload.rename(payload.with_suffix(".offline"))
    assert held_bar_keys(lake) == {(SYMBOL, str(day))}
    assert planner.owed_cells(lake, "daily_bars", day, day) == [(SYMBOL, day)]
    offline.rename(payload)
    assert not held_bar_keys(lake)
    assert planner.owed_cells(lake, "daily_bars", day, day) == []


@pytest.mark.parametrize("reason", ["hold", "date", "traded", "digest", "prior", "bar"])
def test_conflicting_fund_evidence_keeps_hold_and_ledger(lake, reason):
    _fund_approval(lake, fail=reason)
    before = _fund_attempt(lake)
    with pytest.raises(ValueError):
        run_reviewed(lake, date(2024, 2, 3), kind="fund_zero", apply=True)
    assert held_bar_keys(lake) == {(SYMBOL, str(DAYS[0]))}
    assert before == _fund_attempt(lake) and not approved_no_print_keys(lake)
