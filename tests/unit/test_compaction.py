from datetime import date
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.query import catalog_read
from cnequity.query.reader import load
from cnequity.storage import compaction
from cnequity.storage.catalog_bridge import lake_root
from cnequity.storage.compaction import MERGED_FOLDER, compact_dataset
from cnequity.storage.lake_write import verify_revisions
from cnequity.storage.snapshots import SnapshotStore
from equitylake_core.catalog import Catalog

TODAY = date(2024, 12, 20)
MONTHS = [date(2024, month, 3) for month in range(1, 13)]


@pytest.fixture(autouse=True)
def _small_groups(monkeypatch):
    # A test month is a few kilobytes: merge any run of two or more.
    monkeypatch.setattr(compaction, "MIN_GROUP_FILES", 2)


def _bars(days, close=10.0) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600519.SH"] * len(days),
            "trade_date": days,
            "open": [close] * len(days),
            "high": [close] * len(days),
            "low": [close] * len(days),
            "close": [close] * len(days),
            "volume": [1000] * len(days),
            "amount": [close * 1000] * len(days),
            "source": ["tdx_protocol"] * len(days),
            "data_version": ["v1"] * len(days),
            "fetched_at": ["2024-12-01T00:00:00+00:00"] * len(days),
        }
    ).with_columns(pl.col("fetched_at").str.to_datetime(time_zone="UTC"))


def _folders(cfg: Config) -> list[str]:
    catalog_read.close(cfg)
    with Catalog(lake_root(cfg), read_only=True) as catalog:
        return sorted(
            Path(row[0]).parent.name
            for row in catalog.execute(
                "SELECT data_file FROM ducklake_list_files('lake', 'daily_bars')"
            ).fetchall()
        )


def _seeded(tmp_path) -> Config:
    cfg = Config(data_root=tmp_path / "lake")
    publish_rows(cfg, "daily_bars", _bars(MONTHS))
    return cfg


def test_settled_months_merge_into_one_file_holding_the_same_rows(tmp_path):
    cfg = _seeded(tmp_path)
    before = load("daily_bars", data_root=cfg.data_root)

    assert compact_dataset(cfg, "daily_bars", apply=False, today=TODAY)["files_merged"] == 10
    report = compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)

    assert report["applied"] and report["groups"] == 1
    # November ended within the settling window and December is being
    # written; January to October are one merged file.
    assert _folders(cfg) == ["2024-11", "2024-12", MERGED_FOLDER]
    assert load("daily_bars", data_root=cfg.data_root).equals(before)
    with Catalog(lake_root(cfg), read_only=True) as catalog:
        assert {check.status for check in verify_revisions(catalog, "daily_bars")} == {"match"}
    assert compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)["groups"] == 0


def test_a_write_to_a_merged_month_splits_the_file_back(tmp_path):
    cfg = _seeded(tmp_path)
    compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)

    publish_rows(cfg, "daily_bars", _bars([date(2024, 3, 3)], close=11.0), run_id="fix")

    folders = _folders(cfg)
    assert MERGED_FOLDER not in folders and len(folders) == 12
    rows = load("daily_bars", data_root=cfg.data_root)
    assert rows.height == 12
    assert rows.filter(pl.col("close") == 11.0)["trade_date"].to_list() == [date(2024, 3, 3)]


def test_rewriting_every_merged_month_asks_the_catalog_once(tmp_path, monkeypatch):
    """Which partitions share a merged file is one question for all of them,
    not one per partition: a full rebuild of a daily dataset has thousands."""
    from cnequity.storage import lake_write
    from cnequity.storage.lake_write import LakeWrite

    cfg = _seeded(tmp_path)
    compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)
    asked = []
    original = lake_write.Checkout._labels_where
    monkeypatch.setattr(
        lake_write.Checkout,
        "_labels_where",
        lambda self, scope: asked.append(scope) or original(self, scope),
    )
    catalog_read.close(cfg)
    with LakeWrite(cfg, "rebuild") as write:
        checkout = write.checkout("daily_bars")
        labels = checkout.labels()
        for label in labels[:6]:
            checkout.rewrite(label, checkout.rows(label))
        asked.clear()
        changed = checkout.changed()
    # The six rewritten, and the other four months the merged file held.
    assert len(asked) == 1 and len(changed) == 10


def test_a_snapshot_of_a_merged_dataset_restores_its_rows(tmp_path):
    cfg = _seeded(tmp_path)
    compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)
    store = SnapshotStore(cfg, tmp_path / "snapshots")

    store.create("merged", ["daily_bars"])

    assert store.verify("merged").passed
    restored = store.restore("merged", tmp_path / "restored")
    assert load("daily_bars", data_root=restored).equals(
        load("daily_bars", data_root=cfg.data_root)
    )


def test_a_write_to_a_recent_month_leaves_the_merged_file_alone(tmp_path):
    cfg = _seeded(tmp_path)
    compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)

    days = [date(2024, 12, 3), date(2024, 12, 4)]
    publish_rows(cfg, "daily_bars", _bars(days), run_id="daily")

    assert _folders(cfg) == ["2024-11", "2024-12", MERGED_FOLDER]
    assert load("daily_bars", data_root=cfg.data_root).height == 13


def test_a_checked_out_merged_month_left_unchanged_keeps_its_rows(tmp_path):
    """A writer checks out the months a scoped refetch touches; one it leaves
    as it was still shares the merged file the changed one drops, so its rows
    are written out too (share_structure lost 15 years this way, 2026-12-19)."""
    from cnequity.storage.lake_write import DatasetPublish, LakeWrite

    cfg = _seeded(tmp_path)
    compact_dataset(cfg, "daily_bars", apply=True, today=TODAY)
    catalog_read.close(cfg)
    with LakeWrite(cfg, "scoped") as write:
        checkout = write.checkout("daily_bars")
        labels = checkout.labels()
        changed, untouched = labels[2], labels[5]
        checkout.partition(untouched)
        checkout.rewrite(changed, checkout.rows(changed).with_columns(pl.col("volume") * 2))
        write.publish({"daily_bars": DatasetPublish(1, "test")})
    catalog_read.close(cfg)

    rows = load("daily_bars", data_root=cfg.data_root)
    assert rows.height == 12
    assert rows.filter(pl.col("volume") == 2000).height == 1
