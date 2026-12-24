"""Reviewed historical stock coverage preserves all prices and trading states."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import date
from types import SimpleNamespace

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_reviewed_repairs import _approve

from cnequity.config import Config
from cnequity.domain.schemas import with_provenance
from cnequity.quality.planned_coverage import record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.repairs.reviewed import run_reviewed
from cnequity.storage.repairs.reviewed_stock_zero import _notice, reviewed_zero_keys

DAY = date(2024, 1, 5)
TODAY = date(2024, 1, 9)
SYMBOL = "600123.SH"


@pytest.fixture
def zero(tmp_path, monkeypatch):
    for name in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "lake")

    def put(name, source, **fields):
        frame = pl.DataFrame({"symbol": [SYMBOL], **{k: [v] for k, v in fields.items()}})
        publish_rows(cfg, name, with_provenance(frame, source=source, data_version="v1"))
        return json.loads(scan_dataset(cfg, name).collect().write_json())[0]

    put(
        "instruments",
        "sina",
        asset_type="stock",
        list_date=date(2020, 1, 1),
        delist_date=date(2025, 1, 1),
    )
    bar = put(
        "daily_bars",
        "ths",
        trade_date=DAY,
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        volume=0,
        amount=0.0,
    )
    state = put(
        "trading_status",
        "baostock",
        trade_date=DAY,
        is_trading=True,
        status="normal",
        risk_warning=False,
    )
    obs = [[str(DAY), "sh.600123", "1", "1", "1", "1", "0", "0", "", "1", "", "", "", "0"]]
    digest = hashlib.sha256(json.dumps(obs, separators=(",", ":")).encode()).hexdigest()
    item = dict(
        symbol=SYMBOL,
        trade_date=str(DAY),
        prior_bar=bar,
        prior_status=state,
        baostock=dict(rows=obs, version=1, sha256=digest, captured_at="2024-01-08T12:00:00+00:00"),
        ths='quotebridge_v6_line_hs_600123_00_2024({"data":"20240105,1,1,1,1,0,0"})',
    )
    monkeypatch.setattr("cnequity.quality.planned_coverage.owed_cells", lambda *a: [(SYMBOL, DAY)])
    return cfg, item


def test_only_confirmed_observations_can_answer_a_zero_print(zero):
    cfg, item = zero
    path = _approve(cfg, "stock_zero", [item])
    result = run_reviewed(cfg, TODAY, kind="stock_zero", apply=True)
    assert result["applied"] and result["rows"] == 1
    assert reviewed_zero_keys(cfg, DAY, DAY) == {(SYMBOL, DAY)}
    assert not reviewed_zero_keys(cfg, TODAY, TODAY)
    assert not run_reviewed(cfg, TODAY, kind="stock_zero", apply=True)
    (cfg.meta_root / "repairs" / "reviewed" / path.name).unlink()
    assert not reviewed_zero_keys(cfg, DAY, DAY)
    retry = run_reviewed(cfg, TODAY, kind="stock_zero", apply=True)
    assert not retry["applied"] and retry["rows"] == 0
    assert retry["evidence_sha256"] == result["evidence_sha256"]
    assert scan_dataset(cfg, "trading_status").collect()["is_trading"].item() is True
    assert scan_dataset(cfg, "daily_bars").collect()["volume"].item() == 0
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="other")
    assert not reviewed_zero_keys(cfg, DAY, DAY)


def test_stock_approval_rejects_conflicts_and_prior_answers(zero):
    cfg, item = zero
    for changes in [
        {"ths": item["ths"].replace("600123", "600124")},
        {"ths": item["ths"].replace(",0,0", ",1,0")},
        {"ths": item["ths"].replace(",0,0", ",0,")},
        {"baostock": {**item["baostock"], "sha256": "wrong"}},
        {"prior_bar": {**item["prior_bar"], "open": 2.0}},
        {"prior_status": None},
    ]:
        path = _approve(cfg, "stock_zero", [{**item, **changes}])
        with pytest.raises((ValueError, ArithmeticError)):
            run_reviewed(cfg, TODAY, kind="stock_zero", apply=True)
        path.unlink()
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="other")
    _approve(cfg, "stock_zero", [item])
    with pytest.raises(ValueError, match="coverage changed"):
        run_reviewed(cfg, TODAY, kind="stock_zero", apply=True)


def test_notice_binds_the_symbol_and_excludes_resumption(monkeypatch):
    pages = [
        SimpleNamespace(extract_text=lambda: "示例股票代码：000123"),
        SimpleNamespace(
            extract_text=lambda: (
                "示例于2024年1月5日在深交所停牌交易，2024年1月8日在深交所恢复挂牌交易"
            )
        ),
    ]
    monkeypatch.setattr("pypdf.PdfReader", lambda _: SimpleNamespace(pages=pages))
    proof = dict(
        symbol="000123.SZ",
        name="示例",
        start=str(DAY),
        resume="2024-01-08",
        url="https://static.cninfo.com.cn/finalpage/report.pdf",
        identity_page=1,
        history_page=2,
        payload=base64.b64encode(b"proof").decode(),
        sha256=hashlib.sha256(b"proof").hexdigest(),
    )
    row = dict(symbol="000123.SZ", trade_date=str(DAY))
    _notice(proof, [row])
    for change in [{"symbol": "000124.SZ"}, {"trade_date": "2024-01-08"}]:
        with pytest.raises(ValueError):
            _notice(proof, [{**row, **change}])
    for change in [{"name": "other"}, {"resume": "2024-01-09"}, {"sha256": "other"}]:
        with pytest.raises(ValueError):
            _notice({**proof, **change}, [row])
