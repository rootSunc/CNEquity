"""A cache under meta/ can be deleted: every answer read through it comes back the same."""

from __future__ import annotations

import shutil
from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_lake_write import _bars

from cnequity.config import Config
from cnequity.derive.factor_arbitration import _baostock_factors
from cnequity.domain.datasets import DATASETS
from cnequity.meta_layout import CACHES, METADATA_BACKUP_PATHS
from cnequity.quality.verify import _scanned_covered_days
from cnequity.storage.published import day_digests
from cnequity.storage.stats import (
    load_partition_stats,
    load_provenance_stats,
    load_summary,
    refresh_stats_if_stale,
)

SYMBOL = "600001.SH"
FIRST, LATER = date(2024, 1, 2), date(2024, 1, 3)


def _factors(names, start, end, *, config):
    frame = pl.DataFrame(
        {"symbol": [SYMBOL, SYMBOL], "trade_date": [FIRST, LATER], "factor": [1.0, 1.1]}
    )
    return frame.filter(pl.col("trade_date") <= end), []


def _answers(cfg: Config) -> dict:
    """Everything the lake answers through a cache under meta/."""
    refresh_stats_if_stale(cfg, force=True)
    summary = load_summary(cfg) or {}
    factors, failed = _baostock_factors(cfg, [SYMBOL], LATER, _factors)
    return {
        "covered_days": _scanned_covered_days(cfg, DATASETS["daily_bars"]),
        "day_digests": day_digests(cfg, "daily_bars"),
        "partition_stats": load_partition_stats(cfg).sort(pl.all(), nulls_last=True),
        "provenance_stats": load_provenance_stats(cfg).sort(pl.all(), nulls_last=True),
        "totals": {k: summary.get(k) for k in ("datasets", "partitions", "rows", "files")},
        "peer_factors": (factors, failed),
    }


def _same(left: dict, right: dict) -> None:
    assert left.keys() == right.keys()
    for key, value in left.items():
        other = right[key]
        if isinstance(value, pl.DataFrame):
            assert value.equals(other), key
        elif key == "peer_factors":
            assert value[0].equals(other[0]) and value[1] == other[1], key
        else:
            assert value == other, key


@pytest.fixture
def cfg(tmp_path):
    config = Config(data_root=tmp_path / "data")
    publish_rows(config, "daily_bars", _bars(FIRST, {"600000.SH": 10.0, "000001.SZ": 9.0}))
    publish_rows(config, "daily_bars", _bars(date(2024, 2, 1), {"600000.SH": 11.0}))
    return config


def test_deleting_every_cache_changes_no_answer(cfg):
    warm = _answers(cfg)
    assert warm["covered_days"] == [FIRST, date(2024, 2, 1)]
    for cache in CACHES:
        assert (cfg.meta_root / cache).is_dir(), cache  # each one was written
        shutil.rmtree(cfg.meta_root / cache)
    _same(warm, _answers(cfg))


def test_answers_read_through_a_warm_cache_match_a_cold_one(cfg):
    _answers(cfg)
    _same(_answers(cfg), _answers(cfg))


def test_a_cache_is_neither_archived_nor_carried_as_source_state():
    archived = {str(path) for path in METADATA_BACKUP_PATHS}
    carried = {name for spec in DATASETS.values() for name in spec.snapshot_meta_dirs}
    for cache in CACHES:
        assert str(cache) not in archived
        assert str(cache) not in carried
