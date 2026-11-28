"""Curated instruments alone are not the universe while a run's own are still staged."""

from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.steps import common


def _rows(*symbols, delist=None):
    return pl.DataFrame(
        {
            "symbol": list(symbols),
            "name": [f"n{s}" for s in symbols],
            "list_date": [date(2000, 1, 1)] * len(symbols),
            "delist_date": [delist] * len(symbols),
            "asset_type": ["stock"] * len(symbols),
        }
    )


def _setup(tmp_path, monkeypatch, curated, staged):
    config = Config(data_root=tmp_path)
    monkeypatch.setattr(common, "load_curated_instruments", lambda _config: curated)
    if staged is not None:
        root = config.staging_root / "instruments"
        root.mkdir(parents=True)
        staged.write_parquet(root / "part.parquet")
    return config


def test_delisted_recovery_published_first_does_not_hide_the_staged_market(tmp_path, monkeypatch):
    # A fresh init: recovery published two delisted symbols, the market is staged.
    curated = _rows("000004.SZ", "600070.SH", delist=date(2024, 6, 1))
    staged = _rows("600519.SH", "000001.SZ", "000004.SZ")
    config = _setup(tmp_path, monkeypatch, curated, staged)
    assert sorted(common.load_symbols(config)) == [
        "000001.SZ",
        "000004.SZ",
        "600070.SH",
        "600519.SH",
    ]
    spans = common.instrument_metadata(config)
    assert spans.height == 4
    # The curated row wins for a symbol both hold.
    assert spans.filter(pl.col("symbol") == "000004.SZ")["delist_date"][0] == date(2024, 6, 1)


def test_curated_or_staged_alone_are_read_as_before(tmp_path, monkeypatch):
    config = _setup(tmp_path, monkeypatch, _rows("600519.SH"), None)
    assert common.load_symbols(config) == ["600519.SH"]
    config = _setup(tmp_path / "b", monkeypatch, None, _rows("000001.SZ"))
    assert common.load_symbols(config) == ["000001.SZ"]
