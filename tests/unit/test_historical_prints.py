"""Reviewed historical cells require independent prices and a stable original row."""

from __future__ import annotations

import hashlib
import json
from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_reviewed_empty import (
    DAY,
    LATER,
    STAMP,
    SYMBOL,
    TODAY,
    _approve,
    _dayk,
    _latest,
    _packet,
    _read,
)
from tests.unit.test_reviewed_sessions import _bao, _proof, _seed

from cnequity.domain.schemas import with_provenance
from cnequity.quality import historical_prints as history
from cnequity.quality.legacy_answers import FIELDS
from cnequity.quality.session_evidence import confirmed_halt
from cnequity.storage.repairs import reviewed_sessions as repair
from cnequity.storage.repairs.reviewed import run_reviewed

PREV = date(2020, 1, 6)


def _digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def _captures(monkeypatch, change=None):
    rows = []
    series = []
    lines = []
    tdx = []
    annual = []
    for d in [PREV, DAY, LATER]:
        prev = "1" if change == "previous" and d == DAY else "2"
        rows.append(
            [str(d), "sh.600123", "2", "2", "2", "2", prev, "101", "202", "3", "1", "0", "0"]
        )
        annual.append([str(d), *_bao()["rows"][0][1:]])
        series.append([str(d), "2", "2", "2", "2", "101" if change == "lots" else "1.01"])
        lines.append([int(d.strftime("%Y%m%d")), 2, 2, 2, 2, 101, 202])
        tdx.append(
            dict(
                symbol=SYMBOL, trade_date=d, open=2, high=2, low=2, close=2, volume=101, amount=202
            )
        )
    if change == "tdx_amount":
        tdx[1]["amount"] = 201.49
    if change == "missing":
        tdx.pop(1)
    if change == "duplicate":
        series.append(series[-1])
    if change == "adjusted":
        rows[1][9] = "2"
    packet = dict(
        code="sh.600123",
        fields=history._DETAIL,
        start=str(PREV),
        end=str(LATER),
        frequency="d",
        adjustflag="3",
        captured_at=STAMP,
        rows=rows,
        sha256=_digest(rows),
    )
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh600123,day,2020-01-01,2020-12-31,640,"
    qq = _packet(url, json.dumps({"code": 0, "data": {"sh600123": {"day": series}}}).encode())
    if change == "symbol":
        qq["url"] = url.replace("sh600123", "sh600124")
    monkeypatch.setattr(history.DailyBars, "parse", lambda *_: tdx)
    raw = _packet(history.page_request(SYMBOL, 0).url, b"page")
    if change == "hash":
        raw["sha256"] = "invalid"
    return dict(
        snapshot=packet,
        dayk=_dayk(lines),
        tdx=dict(raw, offset=0),
        bao={"2020": dict(_bao(), rows=annual, sha256=_digest(annual))},
        hfq=_proof()["hfq"],
        qq={"2020": qq},
    )


@pytest.mark.parametrize(
    "change",
    ["hash", "symbol", "previous", "lots", "duplicate", "adjusted", "tdx_amount", "missing"],
)
def test_any_unconfirmed_input_vetoes_the_print(monkeypatch, change):
    with pytest.raises(ValueError):
        proof = _captures(monkeypatch, change)
        obs = history.StockHistory(SYMBOL, proof, PREV, LATER)
        obs.bar("historical_prints", dict(amount=202, volume=101, pre_close=2, factor=1), DAY, PREV)


def test_replacement_does_not_change_other_fields(monkeypatch):
    proof = _captures(monkeypatch)
    obs = history.StockHistory(SYMBOL, proof, PREV, LATER)
    old = dict(
        symbol=SYMBOL,
        trade_date=str(DAY),
        pre_close=1,
        source="tushare",
        open=2,
        high=2,
        low=2,
        close=2,
        volume=101,
        amount=None,
        data_version="v2",
        fetched_at=STAMP,
    )
    result = obs.bar("previous_closes", dict(prior_bar=old, pre_close=2), DAY, PREV)
    assert result["pre_close"] == 2 and result["amount"] is None and result["source"] == "tushare"
    assert all(result[k] == old[k] for k in FIELDS)
    item = dict(
        prior_bar=dict(old, pre_close=2, volume=50),
        replacement=dict(open=2, high=2, low=2, close=2, volume=101, amount=202),
    )
    result = obs.bar("duplicated_print", item, DAY, PREV)
    assert result["volume"] == 101 and result["source"] == "exchange" and result["pre_close"] == 2
    item["replacement"]["amount"] = 203
    with pytest.raises(ValueError, match="duplicate replacement"):
        obs.bar("duplicated_print", item, DAY, PREV)


def test_inferred_halt_needs_matching_state_st_and_explicit_halt():
    old = dict(status="suspended", is_trading=False, risk_warning=True, source="derived_bar_gap")
    proof = dict(bao=_bao(volume=0, amount="0", trading="0", warning="1"), dayk=_dayk([]))
    new = confirmed_halt("inferred_halts", SYMBOL, DAY, proof, old)
    assert new["risk_warning"] and not new["is_trading"] and new["source"] == "baostock"
    for altered in [
        dict(old, source="eastmoney"),
        dict(old, risk_warning=False),
        dict(old, status="normal"),
    ]:
        with pytest.raises(ValueError):
            confirmed_halt("inferred_halts", SYMBOL, DAY, proof, altered)
    with pytest.raises(ValueError):
        confirmed_halt("inferred_halts", SYMBOL, DAY, dict(proof, bao=_bao()), old)


def _seed_history(tmp_path, monkeypatch):
    cfg, batch = _seed(tmp_path, monkeypatch, "listing_bars")
    assert cfg.data_root.is_relative_to(tmp_path)
    batch["kind"] = "historical_prints"
    proof = batch["proofs"][SYMBOL]
    proof.update(_captures(monkeypatch))
    proof["master"]["list_date"] = str(PREV)
    inst = pl.DataFrame([dict(proof["master"], list_date=PREV, delist_date=date(2021, 1, 1))])
    publish_rows(cfg, "instruments", with_provenance(inst, source="sina", data_version="v1"))
    cal = pl.DataFrame(dict(trade_date=[PREV, DAY, LATER], is_trading=[True] * 3))
    publish_rows(cfg, "trading_calendar", with_provenance(cal, source="sina", data_version="v1"))
    state = _read(cfg, "trading_status").with_columns(
        source=pl.lit("derived_bar_gap"), is_trading=pl.lit(False), status=pl.lit("suspended")
    )
    publish_rows(cfg, "trading_status", state)
    item = batch["rows"][0]
    item.update(
        prior_status=json.loads(state.write_json())[0],
        prior_bar=None,
        prior_factor=None,
        pre_close=2,
    )
    for ds in ["daily_bars", "adj_factors"]:
        frame = _read(cfg, ds)
        publish_rows(cfg, ds, pl.concat([frame.with_columns(trade_date=pl.lit(PREV)), frame]))
    bars = json.loads(
        _read(cfg, "daily_bars")
        .select("symbol", "trade_date", "close", "volume", "source")
        .write_json()
    )
    factors = json.loads(_read(cfg, "adj_factors").write_json())
    proof["anchors"] = [dict(bar=b, factor=f) for b, f in zip(bars, factors, strict=True)]
    return cfg, batch


def test_repair_and_receipt_recovery_are_atomic(tmp_path, monkeypatch):
    cfg, batch = _seed_history(tmp_path, monkeypatch)
    receipt = _approve(cfg, batch)
    kind = batch["kind"]
    assert run_reviewed(cfg, TODAY, kind=kind)["rows"] == 1
    assert _latest(cfg)["outcome"] == "empty" and not receipt.exists()
    result = run_reviewed(cfg, TODAY, kind=kind, apply=True)
    assert set(result["revisions"]) == {"daily_bars", "adj_factors", "trading_status"}
    assert _latest(cfg)["outcome"] == "complete"
    assert _read(cfg, "daily_bars")["trade_date"].to_list() == [PREV, DAY, LATER]
    assert _read(cfg, "adj_factors")["factor"].to_list() == [1, 1, 1]
    assert _read(cfg, "trading_status")["status"].item() == "normal"
    assert run_reviewed(cfg, TODAY, kind=kind, apply=True) == {}
    receipt.unlink()
    assert run_reviewed(cfg, TODAY, kind=kind, apply=True)["recovered"]


def test_changed_ledger_rolls_back_three_tables(tmp_path, monkeypatch):
    from equitylake_core.write import WriteRejected

    cfg, batch = _seed_history(tmp_path, monkeypatch)
    receipt = _approve(cfg, batch)
    states = iter([{"original"}, {"published"}])
    monkeypatch.setattr(repair, "_answers", lambda *a: next(states))
    with pytest.raises(WriteRejected):
        run_reviewed(cfg, TODAY, kind=batch["kind"], apply=True)
    assert not receipt.exists() and _latest(cfg)["outcome"] == "empty"
    assert _read(cfg, "trading_status")["status"].item() == "suspended"
    for ds in ("daily_bars", "adj_factors"):
        assert _read(cfg, ds)["trade_date"].to_list() == [PREV, LATER]
