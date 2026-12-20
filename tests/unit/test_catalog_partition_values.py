"""Partition labels of a catalog revision come from file statistics where they can."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.query import catalog_read
from equitylake_core.catalog import DataFile


def _bars(*days: date) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"] * len(days),
            "trade_date": list(days),
            "open": [10.0] * len(days),
            "high": [10.0] * len(days),
            "low": [10.0] * len(days),
            "close": [10.0] * len(days),
            "volume": [100.0] * len(days),
            "amount": [1000.0] * len(days),
            "source": ["test"] * len(days),
            "data_version": ["v1"] * len(days),
            "fetched_at": ["2024-06-18T10:00:00+00:00"] * len(days),
        }
    )


def _published(tmp_path, *days: date):
    cfg = Config(data_root=tmp_path / "lake")
    published = publish_rows(cfg, "daily_bars", _bars(*days))
    assert published is not None
    return cfg, published.revision_id


def test_labels_come_from_statistics_without_reading_a_file(tmp_path, monkeypatch):
    cfg, revision = _published(tmp_path, date(2024, 6, 18), date(2024, 7, 2))

    def no_scan(*_args, **_kwargs):
        raise AssertionError("a file whose range is one label was read")

    monkeypatch.setattr(catalog_read, "files_sql", no_scan)

    labels = catalog_read.catalog_partition_values(cfg, "daily_bars", revision, column="trade_date")

    assert labels == ["2024-06", "2024-07"]


def test_a_file_spanning_labels_is_read_and_only_it(tmp_path, monkeypatch):
    cfg, revision = _published(tmp_path, date(2024, 6, 18), date(2024, 7, 2))
    real_stats, real_sql = catalog_read.published_stats, catalog_read.files_sql
    read: list[list[str]] = []

    def one_file_spans(config, dataset, revision_id, *, column):
        files, unique, schema = real_stats(config, dataset, revision_id, column=column)
        spans = DataFile(files[0].path, files[0].rows, files[0].bytes, "2024-06-01", "2024-07-31")
        return [spans, *files[1:]], unique, schema

    def recorded_sql(table, con):
        read.append(list(table.files))
        return real_sql(table, con)

    monkeypatch.setattr(catalog_read, "published_stats", one_file_spans)
    monkeypatch.setattr(catalog_read, "files_sql", recorded_sql)

    labels = catalog_read.catalog_partition_values(cfg, "daily_bars", revision, column="trade_date")

    assert labels == ["2024-06", "2024-07"]
    # File statistics named every other file; only the spanning one may be opened.
    assert all(len(files) == 1 for files in read)


@pytest.mark.parametrize(
    ("value", "kind", "granularity", "label"),
    [
        ("2024-06-18", "DATE", "day", "2024-06-18"),
        ("2024-06-18", "DATE", "month", "2024-06"),
        ("2024-06-18", "DATE", "year", "2024"),
        ("2024-08-18", "DATE", "quarter", "2024Q3"),
        ("2024-06-18 09:30:00", "TIMESTAMP", "day", "2024-06-18"),
        ("2024-06-18 09:30:00+00", "TIMESTAMP WITH TIME ZONE", "day", None),
        ("18/06/2024", "DATE", "day", None),
        ("2024Q2", "VARCHAR", None, "2024Q2"),
        ("1.5", "DOUBLE", None, None),
        (None, "DATE", "day", None),
    ],
)
def test_a_statistic_is_labelled_only_when_the_scan_would_agree(value, kind, granularity, label):
    assert catalog_read._stat_label(value, kind, granularity) == label
