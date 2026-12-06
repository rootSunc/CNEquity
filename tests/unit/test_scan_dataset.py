"""``scan_dataset`` and ``has_dataset`` read a dataset by name, not by folder."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.read_context import ReadContext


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
            "fetched_at": ["2024-06-19T10:00:00+00:00"],
        }
    )


@pytest.fixture
def cfg(tmp_path) -> Config:
    return Config(data_root=tmp_path / "lake")


def _closes(frame: pl.LazyFrame) -> list[float]:
    return frame.collect().sort("trade_date")["close"].to_list()


def test_a_dataset_reads_by_name_at_its_current_or_a_pinned_revision(cfg):
    day = date(2024, 6, 18)
    first = publish_rows(cfg, "daily_bars", _bars(day, 10.0), run_id="a")
    publish_rows(cfg, "daily_bars", _bars(day, 11.0), run_id="b")

    assert has_dataset(cfg, "daily_bars")
    assert _closes(scan_dataset(cfg, "daily_bars")) == [11.0]
    assert _closes(scan_dataset(cfg, "daily_bars", revision=first.revision)) == [10.0]
    assert has_dataset(cfg, "daily_bars", revision=first.revision_id)


def test_a_read_context_keeps_the_revision_it_captured(cfg):
    day = date(2024, 6, 18)
    first = publish_rows(cfg, "daily_bars", _bars(day, 10.0), run_id="a")
    context = ReadContext.capture(cfg, ["daily_bars"], {})
    publish_rows(cfg, "daily_bars", _bars(day, 11.0), run_id="b")

    assert dict(context.revisions) == {"daily_bars": first.revision_id}

    assert _closes(scan_dataset(cfg, "daily_bars", context=context)) == [10.0]
    assert has_dataset(cfg, "daily_bars", context=context)
    with pytest.raises(ValueError, match="not both"):
        scan_dataset(cfg, "daily_bars", context=context, revision=1)
    with pytest.raises(KeyError):
        scan_dataset(cfg, "valuation_metrics", context=context)


def test_a_read_context_keeps_a_dataset_unpublished_when_it_was(cfg):
    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), 10.0))
    context = ReadContext.capture(cfg, ["daily_bars", "valuation_metrics"], {})
    assert context.revisions["valuation_metrics"] is None
    assert not has_dataset(cfg, "valuation_metrics", context=context)
    with pytest.raises(FileNotFoundError):
        scan_dataset(cfg, "valuation_metrics", context=context)


def test_filters_apply_and_an_unpublished_dataset_has_no_rows(cfg):
    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), 10.0), run_id="a")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 19), 11.0), run_id="b")

    window = scan_dataset(cfg, "daily_bars", partition_col="trade_date", start=date(2024, 6, 19))
    assert _closes(window) == [11.0]
    assert not has_dataset(cfg, "valuation_metrics")
    with pytest.raises(FileNotFoundError):
        scan_dataset(cfg, "valuation_metrics")


def test_a_lake_folder_scanned_as_a_plain_folder_fails_loudly(cfg, tmp_path):
    from cnequity.query.parquet_scan import dataset_has_parquet, scan_parquet_root
    from cnequity.storage.revisions import LakeFolderRead

    publish_rows(cfg, "daily_bars", _bars(date(2024, 6, 18), 10.0), run_id="a")
    folder = cfg.curated_root / "daily_bars"

    with pytest.raises(LakeFolderRead, match="scan_dataset"):
        dataset_has_parquet(folder, committed=False)
    with pytest.raises(LakeFolderRead):
        scan_parquet_root(folder, committed=False)
    # The lake's own answers pass: a published revision, and "no revision yet".
    assert has_dataset(cfg, "daily_bars")
    assert not has_dataset(cfg, "valuation_metrics")
    pinned = ReadContext.capture(cfg, ("daily_bars", "valuation_metrics"), {})
    assert has_dataset(cfg, "daily_bars", context=pinned)
    assert not has_dataset(cfg, "valuation_metrics", context=pinned)
    # A folder outside any lake is scanned as it is.
    assert not dataset_has_parquet(tmp_path / "elsewhere" / "daily_bars", committed=False)
