"""The audit's daily comparison of the SQL adjustment macros with load()."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.quality import adjustment_parity

DAY = date(2024, 7, 1)
STAMP = datetime(2024, 7, 2, tzinfo=timezone.utc)


@pytest.fixture
def cfg(tmp_path):
    """Two stocks (one suspended mid-window) and a fund with a payout."""
    from tests.catalog_seed import publish_folders

    root = tmp_path / "data"
    for folder in ("curated/daily_bars", "derived/adj_factors", "curated/instruments"):
        (root / folder).mkdir(parents=True)
    (root / "curated" / "corporate_actions").mkdir(parents=True)
    days = [DAY - timedelta(days=n) for n in (4, 3, 2, 1, 0)]
    bars, factors = [], []
    for symbol, base in (("600519.SH", 10.0), ("000001.SZ", 20.0), ("510300.SH", 4.0)):
        for n, day in enumerate(days):
            suspended = symbol == "000001.SZ" and n == 2
            bars.append(
                {
                    "symbol": symbol,
                    "trade_date": day,
                    **{p: base + n for p in ("open", "high", "low", "close")},
                    "volume": 0 if suspended else 100,
                    "amount": 1.0,
                }
            )
            if not suspended:
                factors.append({"symbol": symbol, "trade_date": day, "factor": 1.0 + n / 10})
    common = {"source": "test", "data_version": "v1", "fetched_at": STAMP}
    pl.DataFrame([{**row, **common} for row in bars]).write_parquet(
        root / "curated" / "daily_bars" / "part.parquet"
    )
    pl.DataFrame([{**row, "adjust_type": "hfq", **common} for row in factors]).write_parquet(
        root / "derived" / "adj_factors" / "part.parquet"
    )
    pl.DataFrame(
        [
            {"symbol": s, "name": s, "exchange": s[-2:], "asset_type": kind, **common}
            for s, kind in (("600519.SH", "stock"), ("000001.SZ", "stock"), ("510300.SH", "etf"))
        ]
    ).with_columns(
        pl.lit(date(2010, 1, 4)).alias("list_date"),
        pl.lit(None, dtype=pl.Date).alias("delist_date"),
        pl.lit(None, dtype=pl.String).alias("prev_symbol"),
    ).write_parquet(root / "curated" / "instruments" / "part.parquet")
    pl.DataFrame(
        [
            {
                "symbol": "510300.SH",
                "ex_date": days[3],
                "action_type": "cash_dividend",
                "cash_dividend": 0.5,
                **common,
            }
        ]
    ).write_parquet(root / "curated" / "corporate_actions" / "part.parquet")
    config = Config(data_root=root)
    publish_folders(config)
    return config


def test_macros_that_match_load_give_an_info(cfg):
    (finding,) = adjustment_parity.adjustment_parity_findings(cfg, DAY)

    assert finding["severity"] == "info"
    assert finding["check"] == "adjustment_sql_parity"
    assert finding["symbols"] == ["000001.SZ", "510300.SH", "600519.SH"]


def test_a_divergence_is_a_warning_naming_the_mode_and_column(cfg, monkeypatch):
    from cnequity.query import reader

    real = reader.load

    def skewed(*args, **kwargs):
        frame = real(*args, **kwargs)
        if kwargs.get("adjust") == "qfq":
            frame = frame.with_columns(pl.col("adj_close") * 1.01)
        return frame

    monkeypatch.setattr(reader, "load", skewed)
    (finding,) = adjustment_parity.adjustment_parity_findings(cfg, DAY)

    assert finding["severity"] == "warning"
    assert finding["check"] == "adjustment_sql_mismatch"
    assert finding["modes"] == ["qfq"]
    assert "qfq: close" in finding["message"]


def test_a_lake_without_recent_bars_makes_no_claim(cfg):
    assert adjustment_parity.adjustment_parity_findings(cfg, DAY + timedelta(days=400)) == []
