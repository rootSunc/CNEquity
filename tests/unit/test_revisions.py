import shutil
import uuid
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import commit_tree, compact_into_lake, publish_rows

from cnequity.config import Config
from cnequity.query import dataset_revisions, dataset_state
from cnequity.storage.parquet import StagingWriter, compact_dataset
from cnequity.storage.revisions import RevisionStore


def _bars(day: date, close: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [day],
            "open": [close],
            "high": [close],
            "low": [close],
            "close": [close],
            "volume": [100.0],
            "amount": [1000.0],
            "source": ["test"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-18T10:00:00+00:00"],
        }
    )


def _store(cfg: Config) -> RevisionStore:
    return RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root, create=False)


def test_revision_publish_records_the_current_revision(tmp_path):
    cfg = Config(data_root=tmp_path / "data")

    published = publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), 10.0), run_id="run-1")

    assert published is not None
    assert published.revision == 1
    assert published.changed_partitions == ("daily_bars/trade_date=2024-06",)
    latest = _store(cfg).latest("daily_bars")
    assert latest is not None
    assert latest.revision == 1
    assert latest.revision_id == published.revision_id
    assert latest.content_digest == published.content_digest
    assert latest.changed_partitions == published.changed_partitions


def test_revision_increments_when_an_old_partition_changes(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    day = date(2024, 6, 18)
    first = publish_rows(cfg, "daily_bars", _bars(day, 10.0), run_id="run-1")
    second = publish_rows(cfg, "daily_bars", _bars(day, 9.0), run_id="run-2")

    assert first is not None and second is not None
    assert second.revision == first.revision + 1
    assert second.content_digest != first.content_digest


def test_compact_reports_only_physical_dataset_changes(tmp_path):
    staging = tmp_path / "staging"
    curated = tmp_path / "curated"
    writer = StagingWriter(staging)
    row = pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [date(2024, 6, 18)],
            "open": [10.0],
            "high": [10.5],
            "low": [9.8],
            "close": [10.2],
            "volume": [100.0],
            "amount": [1020.0],
            "source": ["test"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-18T10:00:00+00:00"],
        }
    )
    writer.write_batch("daily_bars", "run-1", "batch-1", row)
    first_changes: list[Path] = []
    compact_dataset(
        staging, curated, "daily_bars", "run-1", changed_files=first_changes, out_root=curated
    )
    assert len(first_changes) == 1

    writer.write_batch("daily_bars", "run-2", "batch-1", row)
    second_changes: list[Path] = []
    compact_dataset(
        staging, curated, "daily_bars", "run-2", changed_files=second_changes, out_root=curated
    )
    assert second_changes == []


def test_compact_ignores_fetch_timestamp_churn_but_keeps_business_changes(tmp_path):
    from cnequity.query import load

    cfg = Config(data_root=tmp_path / "lake")
    writer = StagingWriter(cfg.staging_root)
    revisions = _store(cfg)
    first = _bars(date(2024, 6, 18), 10.2).with_columns(
        open=pl.lit(10.0), high=pl.lit(10.5), low=pl.lit(9.8)
    )

    writer.write_batch("daily_bars", "run-1", "batch-1", first)
    first_changes: list[Path] = []
    compact_into_lake(cfg, "daily_bars", "run-1", changed_files=first_changes)
    assert len(first_changes) == 1
    first_revision = revisions.latest("daily_bars")
    assert first_revision is not None and first_revision.revision == 1

    # Reconciliation stamps a fresh observation time, but it is not a new
    # business row. The canonical partition and the revision stay untouched.
    same_business = first.with_columns(pl.lit("2024-06-18T11:00:00+00:00").alias("fetched_at"))
    writer.write_batch("daily_bars", "run-2", "batch-1", same_business)
    second_changes: list[Path] = []
    compact_into_lake(cfg, "daily_bars", "run-2", changed_files=second_changes)
    assert second_changes == []
    assert revisions.latest("daily_bars").revision_id == first_revision.revision_id

    changed_business = same_business.with_columns(pl.lit(10.3).alias("close"))
    writer.write_batch("daily_bars", "run-3", "batch-1", changed_business)
    third_changes: list[Path] = []
    compact_into_lake(cfg, "daily_bars", "run-3", changed_files=third_changes)
    assert len(third_changes) == 1
    third_revision = revisions.latest("daily_bars")
    assert third_revision is not None and third_revision.revision == 2
    assert load("daily_bars", config=cfg)["close"].to_list() == [10.3]


def test_public_dataset_state_reads_committed_identity(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    path = cfg.curated_root / "daily_bars" / "trade_date=2024-06-18" / "part-merged.parquet"
    path.parent.mkdir(parents=True)
    _bars(date(2024, 6, 18), 10.0).write_parquet(path)
    receipt = commit_tree(
        RevisionStore(cfg.meta_root, cfg.curated_root),
        "daily_bars",
        run_id="run-1",
        changed_files=[path],
        schema_version=3,
        contract_fingerprint="contract-sha",
    )
    assert receipt is not None

    state = dataset_state("daily_bars", config=cfg)
    assert state.revision == 1
    assert state.revision_id == receipt.revision_id
    assert state.schema_version == 3
    assert state.contract_fingerprint == "contract-sha"
    assert state.changed_partitions == ("daily_bars/trade_date=2024-06",)


def test_revision_store_rejects_user_meta_symlink_but_allows_macos_var_alias(tmp_path):
    real_meta = tmp_path / "real-meta"
    real_meta.mkdir()
    linked_meta = tmp_path / "linked-meta"
    linked_meta.symlink_to(real_meta, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        RevisionStore(linked_meta, tmp_path / "curated")

    # macOS exposes /var as a root-owned alias to /private/var.  It is a
    # trusted system boundary, not a user-controlled lake link; allow a
    # temporary child while still rejecting the configured child itself when
    # it is a user symlink.
    alias_root = Path("/var/tmp") / f"cnequity-revision-{uuid.uuid4().hex}"
    try:
        store = RevisionStore(alias_root / "meta", alias_root / "curated")
        assert store.meta_root == alias_root / "meta"
    finally:
        shutil.rmtree(alias_root, ignore_errors=True)


def test_revision_queries_do_not_initialize_an_empty_lake(tmp_path):
    from cnequity.storage.revisions import committed_revision

    lake = tmp_path / "absent_lake"
    logical = lake / "curated" / "futures_bars"
    assert RevisionStore(lake / "meta", lake / "curated", create=False).revision_id("x") is None
    assert committed_revision(logical) is None
    assert not lake.exists()


def test_public_dataset_revisions_lists_changes_after_a_revision(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    store = RevisionStore(cfg.meta_root, cfg.curated_root)
    first_path = cfg.curated_root / "daily_bars" / "trade_date=2024-06-18" / "part.parquet"
    first_path.parent.mkdir(parents=True)
    _bars(date(2024, 6, 18), 10.0).write_parquet(first_path)
    first = commit_tree(
        store,
        "daily_bars",
        run_id="run-1",
        changed_files=[first_path],
        schema_version=1,
        contract_fingerprint="contract-a",
    )
    later = cfg.curated_root / "daily_bars" / "trade_date=2026-10-28" / "part.parquet"
    later.parent.mkdir(parents=True)
    _bars(date(2026, 10, 28), 11.0).write_parquet(later)
    second = commit_tree(
        store,
        "daily_bars",
        run_id="run-2",
        changed_files=[later],
        schema_version=1,
        contract_fingerprint="contract-b",
    )
    assert first is not None and second is not None

    changes = dataset_revisions("daily_bars", after=first.revision_id, config=cfg)
    assert [c.revision_id for c in changes] == [second.revision_id]
    assert changes[0].changed_partitions == ("daily_bars/trade_date=2026-10",)
    assert changes[0].contract_fingerprint == "contract-b"
    assert dataset_revisions("daily_bars", after=second.revision_id, config=cfg) == ()

    with pytest.raises(ValueError, match="not in the receipt history"):
        dataset_revisions("daily_bars", after="unknown", config=cfg)

    third = publish_rows(cfg, "daily_bars", _bars(date(2026, 10, 28), 12.0), run_id="run-3")
    assert third is not None
    changes = dataset_revisions("daily_bars", after=first.revision_id, config=cfg)
    assert [c.revision for c in changes] == [2, 3]
    assert [c.revision_id for c in changes] == [second.revision_id, third.revision_id]
