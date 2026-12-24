"""One approval, one lake, one frozen set of securities and dates."""

import hashlib
import json
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_bse_daily_quotes import _row
from tests.unit.test_fund_no_print import DAY, SH_SYMBOL, sse_report
from tests.unit.test_terminal_suspensions import _item, _seed

from cnequity.config import Config
from cnequity.datasets.daily_bars.fund_quotes import SSE_URL, sse_parameters
from cnequity.domain.schemas import with_provenance
from cnequity.quality.planned_coverage import ledger, record_cell_answers
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.raw_archive import RawPayloadArchive
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs.reviewed import approval_directory, run_reviewed
from equitylake_core import coverage
from equitylake_core.files import write_json_atomic

TODAY = DAY + timedelta(days=1)


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    for name in ("XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.setenv(name, str(tmp_path / "xdg"))
    cfg = Config(data_root=tmp_path / "data")
    cfg.sources.update(bse=True, baostock=True)
    return cfg


def _approve(cfg, kind, rows, **fields):
    batch = dict(
        schema_version=1, data_root=str(cfg.data_root.resolve()), kind=kind, rows=rows, **fields
    )
    raw = json.dumps(batch).encode()
    folder = approval_directory(cfg)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{kind}-{hashlib.sha256(raw).hexdigest()}.json"
    path.write_bytes(raw)
    return path


def test_approval_scope_and_digest(cfg):
    assert not run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    item = _item("600002", "derived_bar_gap")
    path = _approve(cfg, "suspensions", [item])
    other = Config(data_root=cfg.data_root.parent / "other")
    assert not run_reviewed(other, TODAY, kind="suspensions", apply=True)
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="approved batch"):
        run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    path.unlink()
    _approve(cfg, "suspensions", [item, item])
    with pytest.raises(ValueError, match="unique"):
        run_reviewed(cfg, TODAY, kind="suspensions", apply=True)


def test_separate_terminal_upgrade_needs_no_debt_and_cannot_insert(cfg):
    _seed(cfg)
    path = _approve(cfg, "suspensions", [_item("600001", None)])
    with pytest.raises(ValueError, match="upgrades"):
        run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    path.unlink()
    _approve(cfg, "suspensions", [_item("600002", "derived_bar_gap")])
    result = run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    assert result["rows"] == result["replaced"] == 1
    assert not run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    assert revision_store(cfg).latest("trading_status").metadata["debt"] is None


def _attempts(cfg):
    with ledger(cfg) as c:
        return coverage.attempted(c, "daily_bars").sort("entity")


def test_only_approved_partials_settle_and_new_evidence_is_never_assumed(cfg):
    stock = "000001.SZ"
    publish_rows(
        cfg,
        "instruments",
        pl.DataFrame(
            {
                "symbol": [SH_SYMBOL],
                "asset_type": ["etf"],
                "list_date": [DAY],
                "delist_date": [None],
            },
            schema_overrides={"delist_date": pl.Date},
        ),
    )
    bar = with_provenance(
        pl.DataFrame({"symbol": [stock], "trade_date": [DAY], "volume": [8]}),
        source="baostock",
        data_version="v2",
    )
    publish_rows(cfg, "daily_bars", bar)
    archive = RawPayloadArchive(cfg.meta_root, enabled=True, datasets=["daily_bars"])
    record = archive.archive(
        "daily_bars",
        sse_report(),
        source="exchange",
        url=SSE_URL,
        request_params=sse_parameters(SH_SYMBOL, DAY),
        payload_format="json",
    )
    proof = cfg.meta_root / "repairs" / "fund_no_print" / f"{DAY}-{SH_SYMBOL}.json"
    write_json_atomic(
        proof,
        dict(schema_version=1, trade_date=str(DAY), symbols=[SH_SYMBOL], archive=record.to_dict()),
    )
    cells = [(str(DAY), s) for s in [stock, SH_SYMBOL, "600000.SH"]]
    record_cell_answers(cfg, "daily_bars", cells, run="earlier", outcome="partial")
    original = _attempts(cfg)
    rows = [
        dict(
            symbol=s,
            trade_date=str(DAY),
            prior_at=original["at"][0].isoformat(),
            prior_run="earlier",
        )
        for s in (stock, SH_SYMBOL)
    ]
    rows[0]["prior_bar"] = json.loads(scan_dataset(cfg, "daily_bars").collect().write_json())[0]
    rows[1]["proof_sha256"] = record.payload_sha256
    path = _approve(cfg, "coverage", rows)
    assert run_reviewed(cfg, TODAY, kind="coverage")["rows"] == 2
    assert _attempts(cfg).equals(original)
    data = proof.read_bytes()
    proof.unlink()
    with pytest.raises(ValueError, match="excused"):
        run_reviewed(cfg, TODAY, kind="coverage", apply=True)
    assert _attempts(cfg).equals(original)
    proof.write_bytes(data)
    assert run_reviewed(cfg, TODAY, kind="coverage", apply=True)["rows"] == 2
    assert _attempts(cfg)["outcome"].to_list() == ["complete", "complete", "partial"]
    (cfg.meta_root / "repairs" / "reviewed" / path.name).unlink()
    assert not run_reviewed(cfg, TODAY, kind="coverage", apply=True)["applied"]
    record_cell_answers(cfg, "daily_bars", cells[:1], run="later", outcome="partial")
    assert not run_reviewed(cfg, TODAY, kind="coverage", apply=True)
    assert _attempts(cfg)["outcome"][0] == "partial"


@pytest.fixture
def comparison(cfg):
    day = date(2024, 1, 5)
    symbol = "920571.BJ"
    row = _row(trade_date="20240105")
    row.update(hqcjsl="10500", hqcjje="94700.26")
    bar = dict(
        symbol=symbol,
        trade_date=day,
        open=9.09,
        high=9.66,
        low=9.06,
        close=9.60,
        pre_close=9.10,
        volume=10000,
        amount=None,
        fetched_at=datetime(2024, 1, 5, 7, 30, tzinfo=UTC),
    )
    bars = with_provenance(
        pl.DataFrame([bar], schema_overrides={"amount": pl.Float64}),
        source="sina",
        data_version="v2",
        preserve_fetched_at=True,
    )
    publish_rows(cfg, "daily_bars", bars)
    [prior] = json.loads(scan_dataset(cfg, "daily_bars").collect().write_json())
    key = dict(symbol=symbol, trade_date=str(day))
    item = dict(
        **key,
        prior_bar=prior,
        sina_quote={**prior, "amount": 90200.26},
        block_trade=dict(**key, price=9, volume=0.05, amount=0.45),
    )
    return dict(
        rows=[item],
        board=[row],
        total=1,
        trade_date=str(day),
        captured_at="2024-01-05T08:00:00+00:00",
    )


def test_official_volume_and_amount_require_both_equalities(cfg, comparison):
    _approve(cfg, "bse", **comparison)
    assert not run_reviewed(cfg, TODAY, kind="bse")["applied"]
    result = run_reviewed(cfg, TODAY, kind="bse", apply=True)
    assert result["applied"] and result["rows"] == 1
    latest = revision_store(cfg).latest("daily_bars")
    assert latest.metadata["prior_rows"][0]["volume"] == 10000
    current = scan_dataset(cfg, "daily_bars").collect()
    assert current.select("volume", "amount", "pre_close", "source").rows() == [
        (10500, 94700.26, 9.1, "bse")
    ]


@pytest.mark.parametrize(
    "reason", ["price", "amount", "shares", "date", "prior", "board", "premature", "older"]
)
def test_any_conflict_stops_the_whole_bse_review(cfg, comparison, reason):
    item = comparison["rows"][0]
    if reason == "price":
        comparison["board"][0]["hqzjcj"] = "9.61"
    elif reason == "amount":
        item["sina_quote"]["amount"] += 0.01
    elif reason == "shares":
        comparison["board"][0]["hqcjsl"] = "10501"
    elif reason == "date":
        item["block_trade"]["trade_date"] = "2024-01-04"
    elif reason == "prior":
        item["prior_bar"]["pre_close"] = 8.99
    elif reason == "board":
        comparison["total"] = 2
    elif reason == "older":
        comparison["captured_at"] = "2024-01-05T07:15:00+00:00"
    else:
        comparison["captured_at"] = "2024-01-05T06:00:00+00:00"
    _approve(cfg, "bse", **comparison)
    with pytest.raises(ValueError):
        run_reviewed(cfg, TODAY, kind="bse", apply=True)
    assert scan_dataset(cfg, "daily_bars").collect()["volume"].item() == 10000


def test_terminal_insert_requires_its_own_approval_and_absent_bar_and_status(cfg):
    _seed(cfg)
    directory = scan_dataset(cfg, "delisting_evidence").collect()
    secondary = directory.with_columns(pl.lit("sina").alias("source"))
    publish_rows(cfg, "delisting_evidence", pl.concat([directory, secondary]))
    item = {
        **_item("600001", None),
        "prior_bar": None,
        "prior_status": None,
        "last_traded_date": "2024-01-04",
    }
    for conflict, reason in [
        ({"prior_source": "derived_bar_gap"}, "absent"),
        ({"prior_bar": {}}, "absent"),
        ({"prior_status": {}}, "absent"),
        ({"last_traded_date": "2024-01-03"}, "Last trade"),
        ({"symbol": "600002.SH", "baostock": _item("600002", None)["baostock"]}, "Daily bar"),
    ]:
        path = _approve(cfg, "terminal_missing", [{**item, **conflict}])
        with pytest.raises(ValueError, match=reason):
            run_reviewed(cfg, TODAY, kind="terminal_missing", apply=True)
        path.unlink()
    path = _approve(cfg, "terminal_missing", [item])
    assert not run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
    preview = run_reviewed(cfg, TODAY, kind="terminal_missing")
    assert not preview["applied"] and preview["added"] == preview["rows"] == 1
    result = run_reviewed(cfg, TODAY, kind="terminal_missing", apply=True)
    assert result["rows"] == result["added"] == 1 and not result["replaced"]
    assert not run_reviewed(cfg, TODAY, kind="terminal_missing", apply=True)
    (cfg.meta_root / "repairs" / "reviewed" / path.name).unlink()
    retry = run_reviewed(cfg, TODAY, kind="terminal_missing", apply=True)
    assert retry["already_confirmed"] == 1 and not retry["rows"]


def test_terminal_upgrade_rechecks_reviewed_originals(cfg):
    _seed(cfg)
    item = _item("600002", "derived_bar_gap")
    for key in ["prior_bar", "prior_status"]:
        path = _approve(cfg, "suspensions", [{**item, key: None}])
        with pytest.raises(ValueError, match="changed"):
            run_reviewed(cfg, TODAY, kind="suspensions", apply=True)
        path.unlink()
