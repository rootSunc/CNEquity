"""Only a confirmed trade within a restored listing invalidates an inferred exit."""

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS, with_provenance
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.lake_write import InputChanged
from cnequity.storage.read_context import revision_store
from cnequity.storage.repairs import routine
from cnequity.storage.repairs.status_beijing import repair_beijing_delisted_status

DAY = date(2026, 6, 26)
START = DAY - timedelta(days=1)
SYMBOL = "920001.BJ"


def _seed(cfg, *, day=DAY):
    # Only the first symbol has all three proofs. Every other row fails
    # a different condition, including a trade on the wrong session.
    symbols = [f"92{n:04}.BJ" for n in range(1, 13)] + ["600000.SH"]
    instruments, bars, statuses = [], [], []
    for n, symbol in enumerate(symbols, 1):
        instruments.append(
            {
                "symbol": symbol,
                "name": symbol,
                "asset_type": "etf" if n == 2 else "stock",
                "source": "baostock" if n == 3 else "bse",
                "list_date": None if n == 4 else day + timedelta(days=1) if n == 5 else day,
                "delist_date": day if n == 6 else None,
            }
        )
        bars.append(
            {
                "symbol": symbol,
                "trade_date": day - timedelta(days=1) if n == 7 else day,
                "volume": 0 if n == 8 else 100,
                "close": float("nan") if n == 9 else 10.0,
                "source": "bse_cached" if n == 10 else "sina",
            }
        )
        statuses.append(
            {
                "symbol": symbol,
                "trade_date": day,
                "is_trading": False,
                "status": "suspended" if n == 11 else "delisted",
                "source": "bse" if n == 12 else "derived_delisted",
                "risk_warning": False,
                "data_version": "v1",
                "fetched_at": datetime(2026, 6, 26, tzinfo=UTC),
            }
        )
    for name, rows in [
        ("instruments", instruments),
        ("daily_bars", bars),
        ("trading_status", statuses),
    ]:
        frame = pl.DataFrame(rows, schema=DATASET_SCHEMAS[name])
        publish_rows(cfg, name, with_provenance(frame, source="seed", data_version="v1"))


def _statuses(config, revision=None):
    return (
        scan_dataset(config, "trading_status", partition_col="trade_date", revision=revision)
        .sort("symbol")
        .collect()
    )


def test_maintenance_replaces_only_proven_inferences_in_one_archived_revision(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    _seed(cfg)
    store = revision_store(cfg)
    previous = store.latest("trading_status")
    before = _statuses(cfg)
    preview = repair_beijing_delisted_status(cfg, start=START, end=DAY)
    assert preview["rows"] == preview["symbols"] == 1 and not preview["applied"]
    assert store.latest("trading_status").revision_id == previous.revision_id

    repair = dict(routine.ROUTINE)["status_beijing_delisted"]
    report = repair(cfg, DAY)
    assert report["applied"] and report["removed_rows"] == 1
    assert report["by_date"] == {str(DAY): 1}
    after = _statuses(cfg)
    assert after.filter(pl.col("symbol") != SYMBOL).equals(
        before.filter(pl.col("symbol") != SYMBOL)
    )
    row = after.filter(pl.col("symbol") == SYMBOL)
    assert row.select("source", "status", "is_trading", "risk_warning").rows() == [
        ("derived_traded", "normal", True, None)
    ]
    new = store.latest("trading_status")
    assert new.revision == previous.revision + 1
    assert new.metadata["input_revisions"] == preview["input_revisions"]
    archived = pl.read_parquet(new.metadata["removed_rows_archive"])
    assert archived.equals(before.filter(pl.col("symbol") == SYMBOL))
    assert _statuses(cfg, previous.revision_id).equals(before)
    assert not repair(cfg, DAY)["applied"]
    assert store.latest("trading_status").revision_id == new.revision_id


def test_status_repair_leaves_older_debt_and_pre_exchange_trades_alone(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    assert repair_beijing_delisted_status(cfg, start=START, end=DAY)["rows"] == 0
    assert not cfg.data_root.exists()
    _seed(cfg, day=date(2019, 6, 26))
    assert not dict(routine.ROUTINE)["status_beijing_delisted"](cfg, DAY)["applied"]
    assert not repair_beijing_delisted_status(cfg, start=date(2019, 6, 26), end=DAY)["rows"]


@pytest.mark.parametrize("changed", ["daily_bars", "instruments", "blocked"])
def test_no_stale_or_blocked_correction_is_published(tmp_path, monkeypatch, changed):
    from cnequity.quality import publication

    cfg = Config(data_root=tmp_path / "data")
    _seed(cfg)
    before = _statuses(cfg)
    original = publication.check_repair_publication

    def change_during_gate(*args, **kwargs):
        if changed == "blocked":
            raise RuntimeError("gate blocked")
        checked = original(*args, **kwargs)
        rows = scan_dataset(cfg, changed).collect()
        if changed == "daily_bars":
            rows = rows.with_columns(pl.lit(0, dtype=pl.Int64).alias("volume"))
        else:
            rows = rows.with_columns(pl.lit(DAY).alias("delist_date"))
        publish_rows(cfg, changed, rows, run_id="newer")
        return checked

    monkeypatch.setattr(publication, "check_repair_publication", change_during_gate)
    with pytest.raises(
        RuntimeError if changed == "blocked" else InputChanged,
        match="gate blocked" if changed == "blocked" else changed,
    ):
        repair_beijing_delisted_status(cfg, start=START, end=DAY, apply=True)
    assert _statuses(cfg).equals(before)
    assert not list((cfg.meta_root / "repairs" / "removed").rglob("*.parquet"))
