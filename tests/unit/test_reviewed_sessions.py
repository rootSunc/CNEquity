"""One reviewed session never authorizes other sessions, fields or sources."""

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
    _batch,
    _dayk,
    _latest,
    _packet,
    _read,
)

from cnequity.config import Config
from cnequity.datasets.daily_bars.sina import _KLINE_URL
from cnequity.domain.schemas import with_provenance
from cnequity.quality import session_evidence as evidence
from cnequity.quality.planned_coverage import record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.repairs import reviewed_sessions as repair
from cnequity.storage.repairs.reviewed import run_reviewed


def _bao(*, price="2", volume=101, amount="202", trading="1", warning="0"):
    packet = _batch()["bao"]["2020"]
    obs = packet["rows"][0]
    obs[2:8] = [price] * 4 + [str(volume), amount]
    obs[9], obs[13] = trading, warning
    packet["sha256"] = hashlib.sha256(json.dumps([obs], separators=(",", ":")).encode()).hexdigest()
    return packet


def _proof(price=2, amount="202", yuan=202):
    quote = dict(day=str(DAY), open=price, high=price, low=price, close=price, volume=101)
    return dict(
        bao=_bao(price=str(price), amount=amount),
        dayk=_dayk([[20200107, *[price] * 4, 101, yuan]]),
        sina=_packet(
            _KLINE_URL + "?symbol=sh600123&scale=240&ma=no&datalen=22", json.dumps([quote]).encode()
        ),
        hfq=_packet(
            "https://finance.sina.com.cn/realstock/company/sh600123/hfq.js",
            b'var sh600123hfq={"total":1,"data":[{"d":"2019-12-01","f":"1"}]}',
        ),
    )


def test_exchange_rounded_listing_or_exact_interruption():
    proof = _proof(2.99, "301", 302)
    print_ = evidence.confirmed_print("listing_bars", SYMBOL, DAY, proof)
    assert (print_["volume"], print_["amount"], print_["pre_close"], print_["source"]) == (
        101,
        302,
        None,
        "exchange",
    )
    with pytest.raises(ValueError, match="turnover"):
        evidence.confirmed_print("interrupted_bars", SYMBOL, DAY, proof)
    assert (
        evidence.confirmed_print("interrupted_bars", SYMBOL, DAY, _proof(2.99, "301.99", 302))[
            "amount"
        ]
        == 301.99
    )
    with pytest.raises(ValueError, match="turnover"):
        evidence.confirmed_print("listing_bars", SYMBOL, DAY, _proof(2.99, "301", 301))


@pytest.mark.parametrize("change", ["digest", "url", "date", "volume", "duplicate", "hfq"])
def test_untrusted_or_wrong_day_evidence(change):
    proof = _proof()
    if change == "digest":
        proof["bao"]["sha256"] = "invalid"
    if change == "url":
        proof["sina"]["url"] = proof["sina"]["url"].replace("600123", "600124")
    if change == "date":
        proof["dayk"]["captured_at"] = "2020-01-07T01:00:00+00:00"
    if change == "volume":
        proof["dayk"] = _dayk([[20200107, 2, 2, 2, 2, 100, 202]])
    if change == "duplicate":
        proof["dayk"] = _dayk([[20200107, 2, 2, 2, 2, 101, 202]] * 2)
    if change == "hfq":
        proof["hfq"]["url"] = proof["hfq"]["url"].replace("hfq", "qfq")
    with pytest.raises(ValueError):
        evidence.confirmed_print("listing_bars", SYMBOL, DAY, proof)
        evidence.factor_levels(proof["hfq"], SYMBOL, DAY)


def test_halt_does_not_infer_st_from_missing_print(monkeypatch):
    prior = dict(status="normal", is_trading=True, risk_warning=False, source="eastmoney")
    proof = dict(bao=_bao(volume=0, amount="0", trading="0"), dayk=_dayk([]))
    result = evidence.confirmed_halt("snapshot_halts", SYMBOL, DAY, proof, prior)
    assert not result["is_trading"] and not result["risk_warning"]
    proof["bao"] = _bao(volume=0, amount="0", trading="0", warning="1")
    with pytest.raises(ValueError, match="Risk"):
        evidence.confirmed_halt("snapshot_halts", SYMBOL, DAY, proof, prior)
    proof.update(start=str(DAY), resume=str(LATER))
    monkeypatch.setattr(evidence, "_issuer_text", lambda *_: "")
    with pytest.raises(ValueError, match="Unconfirmed"):
        evidence.confirmed_halt("warning_halts", SYMBOL, DAY, proof, prior)
    notice = "证券代码：600123证券简称：ST甲于2020年1月7日至2020年1月7日停牌"  # i18n-ignore
    monkeypatch.setattr(evidence, "_issuer_text", lambda *_: notice)
    assert evidence.confirmed_halt("warning_halts", SYMBOL, DAY, proof, prior)["risk_warning"]
    proof["dayk"] = _proof()["dayk"]
    with pytest.raises(ValueError, match="print"):
        evidence.confirmed_halt("warning_halts", SYMBOL, DAY, proof, prior)


def test_issuer_resumption_is_exclusive(monkeypatch):
    prior = dict(status="normal", is_trading=True, risk_warning=False, source="tdx_protocol")
    proof = dict(start=str(DAY), resume=str(LATER), notice=dict(captured_at=STAMP))
    notice = "自2020年1月7日起停牌自2020年1月8日起复牌"  # i18n-ignore
    monkeypatch.setattr(evidence, "_issuer_text", lambda *_: notice)
    result = evidence.confirmed_halt("issuer_halts", "920123.BJ", DAY, proof, prior)
    assert result["source"] == "cninfo" and not result["is_trading"]
    with pytest.raises(ValueError, match="outside"):
        evidence.confirmed_halt("issuer_halts", "920123.BJ", LATER, proof, prior)


def _seed(tmp_path, monkeypatch, kind):
    for name in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "lake")
    assert cfg.data_root.is_relative_to(tmp_path)

    def put(ds, source, **kwargs):
        frame = pl.DataFrame([dict(symbol=SYMBOL, **kwargs)])
        publish_rows(
            cfg,
            ds,
            with_provenance(
                frame, source=source, data_version="v2" if ds == "daily_bars" else "v1"
            ),
        )
        return json.loads(scan_dataset(cfg, ds).collect().write_json())[0]

    cal = pl.DataFrame(dict(trade_date=[DAY, LATER], is_trading=[True, True]))
    publish_rows(cfg, "trading_calendar", with_provenance(cal, source="sina", data_version="v1"))
    master = put(
        "instruments",
        "sina",
        asset_type="stock",
        list_date=DAY,
        delist_date=date(2021, 1, 1),
        prev_symbol=None,
    )
    put(
        "announcement_index",
        "cninfo",
        announce_date=DAY,
        announcement_id="1",
        title="Annual report",
        url="test",
    )
    put("corporate_actions", "sina", ex_date=date(2020, 2, 20), action_type="cash_dividend")
    status = put(
        "trading_status",
        "baostock" if kind == "listing_bars" else "eastmoney",
        trade_date=DAY,
        status="normal",
        is_trading=True,
        risk_warning=False,
    )
    bar = put(
        "daily_bars",
        "baostock",
        trade_date=LATER,
        open=2.0,
        high=2.0,
        low=2.0,
        close=2.0,
        pre_close=2.0,
        volume=100,
        amount=200.0,
    )
    factor = put("adj_factors", "sina", trade_date=LATER, adjust_type="hfq", factor=1.0)
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="seed:meta-state:answered")
    row = dict(symbol=SYMBOL, trade_date=str(DAY), prior_status=status)
    if kind == "listing_bars":
        row.update(prior_at=_latest(cfg)["at"].isoformat(), volume=101, amount=202, factor=1.0)
        proof = dict(**_proof(), anchors=[dict(bar=bar, factor=factor)])
    else:
        row.update(prior_bar=None, prior_factor=None)
        proof = dict(bao=_bao(volume=0, amount="0", trading="0"), dayk=_dayk([]))
    proof["master"] = {
        k: master[k] for k in ("symbol", "asset_type", "list_date", "delist_date", "prev_symbol")
    }
    batch = dict(
        schema_version=1,
        data_root=str(cfg.data_root.resolve()),
        kind=kind,
        rows=[row],
        proofs={SYMBOL: proof},
    )
    monkeypatch.setattr(
        repair, "evaluate_publication", lambda *a, **kw: dict(blocked=False, report_path="test")
    )
    return cfg, batch


@pytest.mark.parametrize("kind", ["listing_bars", "snapshot_halts"])
def test_review_publishes_only_approved_keys_and_recovers_receipt(tmp_path, monkeypatch, kind):
    cfg, batch = _seed(tmp_path, monkeypatch, kind)
    receipt = _approve(cfg, batch)
    assert run_reviewed(cfg, TODAY, kind=kind) == dict(applied=False, rows=1)
    assert not receipt.exists()
    result = run_reviewed(cfg, TODAY, kind=kind, apply=True)
    assert result["applied"] and result["rows"] == 1
    prints = kind == "listing_bars"
    assert _latest(cfg)["outcome"] == ("complete" if prints else "empty")
    assert _read(cfg, "trading_status")["status"].item() == ("normal" if prints else "suspended")
    for ds in ("daily_bars", "adj_factors"):
        assert _read(cfg, ds)["trade_date"].to_list() == ([DAY, LATER] if prints else [LATER])
    assert not run_reviewed(cfg, TODAY, kind=kind, apply=True)
    receipt.unlink()
    assert run_reviewed(cfg, TODAY, kind=kind, apply=True) == dict(
        applied=False, rows=0, recovered=True
    )


@pytest.mark.parametrize("change", ["factor", "anchor", "ledger", "gate", "commit"])
def test_refusal_keeps_both_tables_and_prior_answer(tmp_path, monkeypatch, change):
    kind = "listing_bars"
    cfg, batch = _seed(tmp_path, monkeypatch, kind)
    error = ValueError
    if change == "factor":
        batch["rows"][0]["factor"] = 1.5
    if change == "anchor":
        batch["proofs"][SYMBOL]["anchors"][0]["bar"]["volume"] = 99
    if change == "ledger":
        record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="later")
    if change == "gate":
        monkeypatch.setattr(
            repair, "evaluate_publication", lambda *a, **kw: dict(blocked=True, report_path="test")
        )
        error = RuntimeError
    if change == "commit":
        from equitylake_core.write import WriteRejected

        checks = iter([{"original"}, {"published"}])
        monkeypatch.setattr(repair, "_answers", lambda *a: next(checks))
        error = WriteRejected
    prior = _latest(cfg)
    receipt = _approve(cfg, batch)
    with pytest.raises(error):
        run_reviewed(cfg, TODAY, kind=kind, apply=True)
    assert _latest(cfg) == prior and not receipt.exists()
    for ds in ("daily_bars", "adj_factors"):
        assert _read(cfg, ds)["trade_date"].to_list() == [LATER]


def test_issuer_proof_uses_a_registered_repair_source_only():
    from cnequity.compliance.source_policy import policies_for_dataset
    from cnequity.diagnostics.substitutes import _declared_sources

    assert "cninfo" in {item.name for item in policies_for_dataset("trading_status").repair}
    assert "cninfo" not in {name for name, _role in _declared_sources("trading_status")}
