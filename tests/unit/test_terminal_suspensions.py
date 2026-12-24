"""One approval cannot authorize other debts, replacement keys or conflicting evidence."""

import hashlib
import json
from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.derive import owed
from cnequity.domain.schemas import with_provenance
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs.terminal_suspensions import approval_path, repair_terminal_suspensions

DAY = date(2024, 1, 5)
REMOVAL = date(2024, 1, 8)
SPAN = (date(2024, 1, 1), date(2024, 1, 1), date(2024, 1, 31))
WINDOWS = [(SPAN[0], SPAN[-1])]


def _digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def _item(code, prior):
    raw = [[str(DAY), "sh." + code, "", "", "", "", "0", "0.00", "", "0", "", "", "", "1"]]
    return dict(
        symbol=code + ".SH",
        trade_date=str(DAY),
        delist_date=str(REMOVAL),
        prior_source=prior,
        risk_warning=True,
        baostock=dict(
            version=1, captured_at="2024-01-09T01:00:00+00:00", rows=raw, sha256=_digest(raw)
        ),
    )


@pytest.fixture
def batch(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.setenv("APPDATA", str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "data")
    cfg.sources["baostock"] = True
    with owed.owe(cfg, "daily_bars", ["600010.SH"], [SPAN]) as debt:
        pass
    items = [_item("600001", None), _item("600002", "derived_bar_gap")]
    payload = {
        "data_root": str(cfg.data_root.resolve()),
        "debt_sha256": hashlib.sha256(debt.path.read_bytes()).hexdigest(),
        "rows": items,
    }
    path = approval_path(debt)
    path.parent.mkdir(parents=True, exist_ok=True)
    return cfg, debt, path, payload


def _seed(
    cfg, *, amount=0.0, volume=0, risk=True, source="derived_bar_gap", extra=False, removal=REMOVAL
):
    names = ["600001.SH", "600002.SH", "600003.SH"]

    def put(name, data, provider):
        publish_rows(
            cfg, name, with_provenance(pl.DataFrame(data), source=provider, data_version="v1")
        )

    put(
        "instruments",
        dict(
            symbol=names,
            exchange=["SH"] * 3,
            asset_type=["stock"] * 3,
            list_date=[date(2020, 1, 2)] * 3,
            delist_date=[removal] * 3,
        ),
        "sina",
    )
    put(
        "delisting_evidence",
        dict(
            symbol=names,
            status=["delisted"] * 3,
            last_traded_date=[date(2024, 1, 4)] * 3,
            delist_date=[REMOVAL] * 3,
        ),
        "baostock",
    )
    put(
        "trading_calendar",
        dict(
            trade_date=[DAY, date(2024, 1, 6), date(2024, 1, 7), REMOVAL],
            is_trading=[True, False, extra, True],
        ),
        "exchange_calendar",
    )
    put(
        "daily_bars",
        dict(
            symbol=names[1:],
            trade_date=[DAY] * 2,
            volume=[volume, 0],
            amount=[amount, 0.0],
            close=[1.0, 1.0],
        ),
        "baostock",
    )
    put(
        "trading_status",
        dict(
            symbol=names[1:],
            trade_date=[DAY] * 2,
            is_trading=[False, False],
            status=["suspended"] * 2,
            risk_warning=[risk, True],
        ),
        source,
    )


def test_one_batch_keeps_evidence_and_unreviewed_neighbors(batch):
    cfg, debt, path, payload = batch
    _seed(cfg)
    assert not repair_terminal_suspensions(cfg, debt, WINDOWS, apply=True)
    path.write_text(json.dumps(payload))
    with owed.owe(cfg, "daily_bars", debt.symbols, debt.spans) as other:
        assert not repair_terminal_suspensions(cfg, other, WINDOWS, apply=True)
        other.settled = True
    store = revision_store(cfg)
    before = store.latest("trading_status").revision
    report = repair_terminal_suspensions(cfg, debt, WINDOWS)
    assert not report["applied"] and report["added"] == report["replaced"] == 1
    assert store.latest("trading_status").revision == before
    result = repair_terminal_suspensions(cfg, debt, WINDOWS, apply=True)
    assert result["applied"] and result["revision"] == before + 1
    meta = store.latest("trading_status").metadata
    assert len(meta["input_revisions"]) == 5 and len(meta["evidence"]) == 2
    assert [r["symbol"] for r in meta["prior_rows"]] == ["600002.SH"]
    from cnequity.query.parquet_scan import scan_dataset

    rows = scan_dataset(cfg, "trading_status").sort("symbol").collect()
    assert rows["source"].to_list() == ["baostock", "baostock", "derived_bar_gap"]
    assert rows["risk_warning"].to_list() == [True] * 3
    assert repair_terminal_suspensions(cfg, debt, WINDOWS, apply=True)["already_confirmed"] == 2
    assert store.latest("trading_status").revision == before + 1


@pytest.mark.parametrize(
    "conflict",
    [
        {"volume": 1},
        {"amount": 1.0},
        {"risk": False},
        {"source": "exchange"},
        {"extra": True},
        {"removal": date(2024, 1, 9)},
    ],
)
def test_one_conflict_blocks_whole_batch(batch, conflict):
    cfg, debt, path, payload = batch
    _seed(cfg, **conflict)
    path.write_text(json.dumps(payload))
    before = revision_store(cfg).latest("trading_status").revision
    with pytest.raises(ValueError):
        repair_terminal_suspensions(cfg, debt, WINDOWS, apply=True)
    assert revision_store(cfg).latest("trading_status").revision == before


@pytest.mark.parametrize(
    "index,value",
    [(0, "2024-01-04"), (1, "sh.600002"), (6, "2"), (7, "0.1"), (9, "1"), (13, "0"), (13, "?")],
)
def test_source_must_explicitly_confirm_exact_key_and_st(batch, index, value):
    cfg, debt, path, payload = batch
    capture = payload["rows"][0]["baostock"]
    capture["rows"][0][index] = value
    capture["sha256"] = _digest(capture["rows"])
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError):
        repair_terminal_suspensions(cfg, debt, WINDOWS, apply=True)


@pytest.mark.parametrize(
    "reason", ["root", "debt", "duplicate", "captured", "outside", "bj", "duplicate_day"]
)
def test_mismatched_review_cannot_apply(batch, reason):
    cfg, debt, path, payload = batch
    item = payload["rows"][0]
    if reason == "root":
        payload["data_root"] = "/other"
    if reason == "debt":
        payload["debt_sha256"] = "changed"
    if reason == "duplicate":
        payload["rows"].append(item)
    if reason == "captured":
        item["baostock"]["sha256"] = "changed"
    if reason == "bj":
        item["symbol"] = "920001.BJ"
    if reason == "duplicate_day":
        item["baostock"]["rows"] *= 2
        item["baostock"]["sha256"] = _digest(item["baostock"]["rows"])
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError):
        repair_terminal_suspensions(cfg, debt, [] if reason == "outside" else WINDOWS, apply=True)


def test_failed_review_leaves_debt_for_retry(batch, monkeypatch):
    from cnequity.cli import backfill_cmds

    cfg, debt, path, payload = batch
    path.write_text("{}")

    def derive(cfg, result, affected, spans):
        result["adj_factors_sync"] = {"synchronized": True}
        return True

    monkeypatch.setattr(backfill_cmds, "_bar_derives", derive)
    [outcome] = backfill_cmds.settle_owed_derivations(cfg)
    assert not outcome["settled"] and outcome["status"] == "degraded"
    assert outcome["terminal_suspensions"]["error"]
    assert owed.pending(cfg)[0].path == debt.path
