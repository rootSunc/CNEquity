"""A canonical scan collapses keys only when the published revision may repeat them."""

from __future__ import annotations

from datetime import date

import polars as pl
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.domain import canonical
from cnequity.query.parquet_scan import scan_parquet_root


def _bars(days: list[date], closes: list[float], fetched: list[str]) -> pl.DataFrame:
    n = len(days)
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"] * n,
            "trade_date": days,
            "open": closes,
            "high": closes,
            "low": closes,
            "close": closes,
            "volume": [100.0] * n,
            "amount": [1000.0] * n,
            "source": ["test"] * n,
            "data_version": ["v1"] * n,
            "fetched_at": fetched,
        }
    )


def test_unique_published_keys_are_not_collapsed_again(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    days = [date(2024, 6, 18), date(2024, 6, 19)]
    publish_rows(cfg, "daily_bars", _bars(days, [10.0, 11.0], ["2024-06-19T10:00:00+00:00"] * 2))

    def no_collapse(*_args, **_kwargs):
        raise AssertionError("keys the catalog records as unique were sorted and collapsed")

    monkeypatch.setattr(canonical, "dedupe_lazy_by_primary_key", no_collapse)

    rows = (
        scan_parquet_root(
            cfg.curated_root / "daily_bars", partition_col="trade_date", canonical="daily_bars"
        )
        .collect()
        .sort("trade_date")
    )

    assert rows["close"].to_list() == [10.0, 11.0]


def test_repeated_keys_still_read_as_the_latest_row(tmp_path):
    root = tmp_path / "daily_bars"
    day = date(2024, 6, 18)
    for name, close, fetched in (
        ("a", 10.0, "2024-06-18T10:00:00+00:00"),
        ("b", 10.5, "2024-06-19T10:00:00+00:00"),
    ):
        part = root / "trade_date=2024-06-18"
        part.mkdir(parents=True, exist_ok=True)
        _bars([day], [close], [fetched]).write_parquet(part / f"{name}.parquet")

    rows = scan_parquet_root(
        root, partition_col="trade_date", committed=False, canonical="daily_bars"
    ).collect()

    assert rows["close"].to_list() == [10.5]
