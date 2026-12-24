"""A migrated answer may suppress collection but cannot by itself prove a zero."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, date, datetime

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.datasets.daily_bars.exchange_history import PARAMS, URL_ROOT
from cnequity.domain.schemas import with_provenance
from cnequity.quality.legacy_answers import legacy_zero_keys, verified_print
from cnequity.quality.planned_coverage import ledger, record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.sources.exchange import full_url
from cnequity.storage.repairs.reviewed import approval_directory, run_reviewed
from equitylake_core import coverage

DAY = date(2020, 1, 7)
LATER = date(2020, 1, 8)
TODAY = date(2024, 1, 9)
SYMBOL = "600123.SH"
STAMP = "2023-01-08T12:00:00+00:00"


def _packet(url, raw):
    return dict(
        url=url,
        payload=base64.b64encode(raw).decode(),
        sha256=hashlib.sha256(raw).hexdigest(),
        captured_at=STAMP,
    )


def _dayk(values):
    raw = json.dumps(
        dict(code="600123", begin=0, end=len(values), total=len(values), kline=values)
    ).encode()
    return _packet(full_url(URL_ROOT + "600123", PARAMS), raw)


def _batch(zero=False):
    qty, amount = (0, 0) if zero else (101, 202)
    obs = [
        [str(DAY), "sh.600123", "2", "2", "2", "2", str(qty), str(amount), "", "1", "", "", "", "0"]
    ]
    state = dict(
        symbol=SYMBOL,
        trade_date=str(DAY),
        source="derived_bar_gap",
        status="suspended",
        is_trading=False,
        risk_warning=False,
    )
    return dict(
        schema_version=1,
        kind="legacy_zero" if zero else "restated_volume",
        symbol=SYMBOL,
        rows=[
            dict(
                symbol=SYMBOL, trade_date=str(DAY), factor=None if zero else 1.5, prior_status=state
            )
        ],
        dayk=_dayk([[20200107, 2, 2, 2, 2, qty, amount]]),
        bao={
            "2020": dict(
                rows=obs,
                version=1,
                captured_at=STAMP,
                sha256=hashlib.sha256(json.dumps(obs, separators=(",", ":")).encode()).hexdigest(),
            )
        },
    )


@pytest.mark.parametrize(
    "lines",
    [
        [],
        [[20200106, 2, 2, 2, 2, 101, 202]],
        [[20200107, 2, 2, 2, 2, 101, 202]] * 2,
        [[20200107, 2, 2, 2, 2, 100, 202]],
        [[20200107, 2, 2, 2, 2, 101, 202.01]],
        [[20200107, 2, 2, 2, 2, 0, 0]],
    ],
)
def test_incomplete_or_conflicting_exchange_print(lines):
    with pytest.raises(ValueError):
        verified_print(dict(_batch(), dayk=_dayk(lines)))


def test_wrong_state_or_wrong_instrument_cannot_certify_zero():
    batch = _batch(True)
    batch["rows"][0]["prior_status"]["risk_warning"] = True
    with pytest.raises(ValueError, match="prior state"):
        verified_print(batch)
    batch = _batch(True)
    batch["dayk"]["url"] += "0"
    with pytest.raises(ValueError, match="capture"):
        verified_print(batch)
    batch = _batch()
    batch["kind"] = "legacy_zero"
    with pytest.raises(ValueError, match="explicit zero"):
        verified_print(batch)


def _read(cfg, dataset):
    return scan_dataset(cfg, dataset, symbols=[SYMBOL]).sort("trade_date").collect()


def _latest(cfg):
    with ledger(cfg) as catalog:
        return coverage.attempted(catalog, "daily_bars").row(0, named=True)


def _prepare(tmp_path, monkeypatch, *, zero=False):
    for name in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "lake")
    assert cfg.data_root.is_relative_to(tmp_path)
    batch = _batch(zero)
    batch["data_root"] = str(cfg.data_root.resolve())

    def put(name, source, **fields):
        frame = pl.DataFrame([dict(symbol=SYMBOL, **fields)])
        publish_rows(cfg, name, with_provenance(frame, source=source, data_version="v1"))
        return json.loads(scan_dataset(cfg, name).collect().write_json())[0]

    batch["master"] = put(
        "instruments",
        "sina",
        asset_type="stock",
        list_date=date(2020, 1, 1),
        delist_date=date(2021, 1, 1),
    )
    row = batch["rows"][0]
    row["prior_status"] = put(
        "trading_status",
        "derived_bar_gap",
        trade_date=DAY,
        status="suspended",
        is_trading=False,
        risk_warning=False,
    )
    put("adj_factors", "sina", trade_date=LATER, adjust_type="hfq", factor=1.5)
    put(
        "daily_bars",
        "baostock",
        trade_date=LATER,
        open=2.0,
        high=2.0,
        low=2.0,
        close=2.0,
        volume=100,
        amount=200.0,
        pre_close=2.0,
    )
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="seed:meta-state:answered")
    row["prior_at"] = _latest(cfg)["at"].isoformat()
    monkeypatch.setattr("cnequity.quality.legacy_answers.list_trading_dates", lambda *_: [DAY])
    if not zero:
        current = "600128.SH"
        monkeypatch.setattr(
            "cnequity.storage.repairs.reviewed_empty.restated_listings", lambda _: {SYMBOL: current}
        )
        for name, field, source, values in [
            (
                "daily_bars",
                "current_bar",
                "tushare",
                dict(
                    open=2.0, high=2.0, low=2.0, close=2.0, volume=100, amount=202.0, pre_close=1.99
                ),
            ),
            (
                "trading_status",
                "current_status",
                "derived_traded",
                dict(status="normal", is_trading=True, risk_warning=False),
            ),
            ("adj_factors", "current_factor", "sina", dict(factor=1.1, adjust_type="hfq")),
        ]:
            prior = _read(cfg, name)
            frame = pl.DataFrame(
                [
                    dict(
                        symbol=current,
                        trade_date=DAY,
                        source=source,
                        **values,
                        data_version="v2" if name == "daily_bars" else "v1",
                        fetched_at=datetime(2021, 5, 5, tzinfo=UTC),
                    )
                ],
                schema=prior.schema,
            )
            publish_rows(cfg, name, pl.concat([prior, frame]))
            row[field] = json.loads(
                scan_dataset(cfg, name, symbols=[current]).collect().write_json()
            )[0]
    return cfg, batch


def _approve(cfg, batch):
    raw = json.dumps(batch, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    folder = approval_directory(cfg)
    folder.mkdir(exist_ok=True, parents=True)
    name = f"{batch['kind']}-{hashlib.sha256(raw).hexdigest()}.json"
    (folder / name).write_bytes(raw)
    return cfg.meta_root / "repairs" / "reviewed" / name


def test_only_successor_quantity_changes(tmp_path, monkeypatch):
    cfg, batch = _prepare(tmp_path, monkeypatch)
    receipt = _approve(cfg, batch)

    def run(apply=True):
        return run_reviewed(cfg, TODAY, kind="restated_volume", apply=apply)

    with monkeypatch.context() as context:
        halt = pl.DataFrame(
            {
                "symbol": [SYMBOL],
                "trade_date": [DAY],
                "source": ["announcement"],
                "is_trading": [False],
            }
        )
        context.setattr(
            "cnequity.quality.legacy_answers.load_curated_trading_status", lambda *a, **kw: halt
        )
        with pytest.raises(ValueError, match="trading halt"):
            run()
    assert run(False) == {"applied": False, "rows": 1}
    prior = _latest(cfg)
    monkeypatch.setattr(
        "cnequity.quality.publication.check_repair_publication",
        lambda *a, **kw: {"report_path": "audit"},
    )
    assert run()["rows"] == 1
    assert _read(cfg, "daily_bars")["trade_date"].to_list() == [LATER]
    assert _read(cfg, "trading_status")["status"].to_list() == ["suspended"]
    assert _read(cfg, "adj_factors")["trade_date"].to_list() == [LATER]
    current = scan_dataset(cfg, "daily_bars", symbols=["600128.SH"]).collect()
    assert current.select("volume", "amount", "source").row(0) == (101, 202.0, "tushare")
    assert _latest(cfg) == prior and run() == {}
    receipt.unlink()
    assert run()["recovered"]


def test_legacy_zero_needs_exact_receipt_and_latest_answer(tmp_path, monkeypatch):
    cfg, batch = _prepare(tmp_path, monkeypatch, zero=True)
    receipt = _approve(cfg, batch)
    assert not legacy_zero_keys(cfg, DAY, DAY)
    assert run_reviewed(cfg, TODAY, kind="legacy_zero", apply=True)["rows"] == 1
    assert legacy_zero_keys(cfg, DAY, DAY) == {(SYMBOL, DAY)}
    assert _read(cfg, "daily_bars")["trade_date"].to_list() == [LATER]
    assert _read(cfg, "adj_factors")["trade_date"].to_list() == [LATER]
    assert _read(cfg, "trading_status")["source"].to_list() == ["derived_bar_gap"]
    original = receipt.read_bytes()
    receipt.write_bytes(original.replace(b"derived_bar_gap", b"baostock"))
    assert not legacy_zero_keys(cfg, DAY, DAY)
    receipt.write_bytes(original)
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="another")
    assert not legacy_zero_keys(cfg, DAY, DAY)


def test_changed_factor_or_prior_ledger_blocks_repair(tmp_path, monkeypatch):
    cfg, batch = _prepare(tmp_path, monkeypatch)
    batch["rows"][0]["current_factor"]["factor"] = 2.0
    receipt = _approve(cfg, batch)
    with pytest.raises(ValueError, match="Conflicting successor"):
        run_reviewed(cfg, TODAY, kind="restated_volume", apply=True)
    record_cell_answers(cfg, "daily_bars", [(str(DAY), SYMBOL)], run="later")
    with pytest.raises(ValueError, match="coverage answer"):
        run_reviewed(cfg, TODAY, kind="restated_volume", apply=True)
    assert not receipt.exists()
