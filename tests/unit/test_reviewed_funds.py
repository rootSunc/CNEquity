"""Reviewed closing prints and factor rebuilds must match their entire batch."""

import base64
import hashlib
import json
from datetime import date, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_reviewed_repairs import _approve

from cnequity.config import Config
from cnequity.datasets.daily_bars import tdx
from cnequity.derive.fund_factors import SOURCE
from cnequity.quality import planned_coverage
from cnequity.storage.fund_no_print import approved_no_print_keys
from cnequity.storage.repairs.reviewed import run_reviewed
from cnequity.storage.repairs.reviewed_factors import check_rebuild

DAY = date(2024, 1, 2)
NEXT = DAY + timedelta(days=1)
SYMBOL = "160515.SZ"


@pytest.fixture
def lake(tmp_path, monkeypatch):
    for k in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(k, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "lake", ingest_listed_funds=True)
    cfg.sources.update(exchange=True, tdx_protocol=True)
    return cfg


def _closing(symbol):
    dayk = json.dumps(
        dict(code=symbol[:6], begin=0, end=1, total=1, kline=[[20240102, 1, 1, 1, 1, 0, 0]])
    ).encode()
    item = dict(symbol=symbol, trade_date=str(DAY), prior=None, close=1.0)
    for feed, raw in (("tdx", b"close"), ("dayk", dayk)):
        item[feed] = base64.b64encode(raw).decode()
        item[f"{feed}_sha256"] = hashlib.sha256(raw).hexdigest()
        item[f"{feed}_at"] = f"{DAY}T15:15:00+08:00"
    return item


def _page(request, frame):
    assert frame == b"close"
    return [dict(date=str(DAY), open=1, high=1, low=1, close=1, amount=0, vol=0)]


def test_replayed_closings_are_exact_and_recover_an_interrupted_receipt(lake, monkeypatch):
    monkeypatch.setattr(tdx, "records", _page)
    monkeypatch.setattr(planned_coverage, "owed_cells", lambda *a: [(SYMBOL, DAY)])
    publish_rows(
        lake,
        "instruments",
        pl.DataFrame(
            dict(
                symbol=[SYMBOL],
                asset_type=["lof"],
                name=["Fund"],
                list_date=[DAY],
                delist_date=[None],
            ),
            schema_overrides={"delist_date": pl.Date},
        ),
    )
    kind = "fund_closing"
    path = _approve(lake, kind, [_closing(SYMBOL)])
    assert run_reviewed(lake, NEXT, kind=kind) == {"applied": False, "rows": 1}
    assert not approved_no_print_keys(lake)
    assert run_reviewed(lake, NEXT, kind=kind, apply=True) == {"applied": True, "rows": 1}
    assert approved_no_print_keys(lake) == {(SYMBOL, DAY)}
    (lake.meta_root / "repairs" / "reviewed" / path.name).unlink()
    assert run_reviewed(lake, NEXT, kind=kind, apply=True) == {"applied": False, "rows": 0}
    assert not run_reviewed(lake, NEXT, kind=kind, apply=True)


@pytest.mark.parametrize(
    "change",
    [
        {"dayk_sha256": "bad"},
        {"tdx_at": "2024-01-02T15:04:59+08:00"},
        {"dayk_at": "2024-01-03T15:15:00+08:00"},
        {"close": 2.0},
    ],
)
def test_one_conflicting_payload_blocks_every_answer(lake, monkeypatch, change):
    monkeypatch.setattr(tdx, "records", _page)
    kind = "fund_closing"
    _approve(lake, kind, [_closing(SYMBOL), {**_closing("501071.SH"), **change}])
    with pytest.raises(ValueError, match="closing evidence|Conflicting fund prints"):
        run_reviewed(lake, NEXT, kind=kind, apply=True)
    assert not (lake.meta_root / "repairs" / "reviewed").exists()


def test_rebuild_requires_exact_prior_proposal_and_evidence(lake, monkeypatch):
    terms = pl.DataFrame(dict(ex_date=[DAY], _dividend=[0.1]))
    monkeypatch.setattr("cnequity.derive.adj_factors._action_terms", lambda *a, **k: terms)
    path = lake.meta_root / "adj_factors_cache" / "160515_SZ_hfq.parquet"
    path.parent.mkdir(parents=True)
    vendor = pl.DataFrame(dict(trade_date=[DAY], factor=[0.2]))
    vendor.write_parquet(path)
    events = [dict(trade_date=str(DAY), correction=5.0)]
    keys = dict(symbol=[SYMBOL], trade_date=[DAY], adjust_type=["hfq"], source=[SOURCE])
    prior = pl.DataFrame(dict(**keys, factor=[0.2]))
    changed = prior.with_columns(pl.lit(1.0).alias("factor"))
    item = dict(
        symbol=SYMBOL, trade_date=str(DAY), prior=json.loads(prior.write_json())[0], factor=1.0
    )
    batch = dict(
        rows=[item],
        vendor=json.loads(vendor.write_json()),
        terms=json.loads(terms.write_json()),
        events=events,
    )
    check_rebuild(lake, None, batch, prior, changed, events)
    check_rebuild(lake, None, batch, changed, changed.clear(), events)
    extra = changed.with_columns(pl.lit(NEXT).alias("trade_date"))
    for old, proposal in (
        (prior, changed.clear()),
        (prior, pl.concat([changed, extra])),
        (prior, changed.with_columns(pl.lit(2.0).alias("factor"))),
        (prior.with_columns(pl.lit(0.5).alias("factor")), changed),
    ):
        with pytest.raises(ValueError):
            check_rebuild(lake, None, batch, old, proposal, events)
    with pytest.raises(ValueError, match="evidence"):
        check_rebuild(lake, None, batch, prior, changed, [])
    vendor.with_columns(pl.lit(0.5).alias("factor")).write_parquet(path)
    with pytest.raises(ValueError, match="evidence"):
        check_rebuild(lake, None, batch, prior, changed, events)
