"""A publication records when it first moved a dataset's newest day forward."""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl

from cnequity.config import Config
from cnequity.quality import arrivals


def _attach(cfg, run, newest, at):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import Catalog
    from equitylake_core.write import Write

    with Catalog(lake_root(cfg), create=True) as catalog:
        write = Write(catalog)
        count = arrivals.attach(write, run, newest, at)
        if count:
            write.commit(message=f"run:{run}:arrivals")
    return count


def test_only_a_day_past_the_newest_on_record_arrives(tmp_path):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import Catalog

    cfg = Config(data_root=tmp_path / "data")
    first = datetime(2026, 12, 16, 9, 36, tzinfo=UTC)
    later = datetime(2026, 12, 17, 9, 36, tzinfo=UTC)
    assert _attach(cfg, "r1", {"margin_trading": date(2026, 12, 15)}, first) == 1
    # A re-read of an older day is no arrival; the next day is.
    assert _attach(cfg, "r2", {"margin_trading": date(2026, 12, 14)}, later) == 0
    assert _attach(cfg, "r3", {"margin_trading": date(2026, 12, 16)}, later) == 1
    with Catalog(lake_root(cfg)) as catalog:
        rows = arrivals.recorded(catalog).sort("period")
    assert rows.select("period", "baseline").rows() == [
        ("2026-12-15", True),
        ("2026-12-16", False),
    ]
    assert rows["first_at"][1] == later


def test_the_newest_staged_day_comes_from_the_files(tmp_path):
    path = tmp_path / "part.parquet"
    pl.DataFrame({"trade_date": [date(2026, 12, 15), date(2026, 12, 16)]}).write_parquet(path)
    assert arrivals.newest_day([path], "trade_date") == date(2026, 12, 16)
    assert arrivals.newest_day([], "trade_date") is None
    cfg = Config(data_root=tmp_path / "data")
    assert arrivals.tracked(cfg, "margin_trading", date(2026, 12, 16))
    assert arrivals.tracked(cfg, "daily_bars", date(2026, 12, 16))
    assert not arrivals.tracked(cfg, "instruments", date(2026, 12, 16))
