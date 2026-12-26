"""One scan over the vendor series, and one pass over many securities' actions."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.derive.action_factors import action_factor_series
from cnequity.derive.factor_cache import BACKUP_KIND, cache_path, load_caches, save_cache


def _series(**steps: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "trade_date": [date.fromisoformat(d[1:].replace("_", "-")) for d in steps],
            "factor": list(steps.values()),
        }
    )


def test_load_caches_reads_only_the_asked_symbols_and_kind(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    assert load_caches(cfg, ["600519.SH"]).is_empty()  # no cache directory yet

    save_cache(cfg, "600519.SH", _series(d2024_01_02=1.0, d2024_06_27=2.0))
    save_cache(cfg, "600519.SH", _series(d2024_01_02=7.0), BACKUP_KIND)
    save_cache(cfg, "000001.SZ", _series(d2024_01_02=3.0))
    # An empty file says no more than a missing one.
    _series(d2024_01_02=1.0).clear().write_parquet(cache_path(cfg, "000002.SZ"))

    wanted = ["600519.SH", "000002.SZ", "000004.SZ"]
    assert load_caches(cfg, wanted).sort("symbol", "trade_date").rows() == [
        ("600519.SH", date(2024, 1, 2), 1.0),
        ("600519.SH", date(2024, 6, 27), 2.0),
    ]
    assert load_caches(cfg, wanted, BACKUP_KIND)["factor"].to_list() == [7.0]


def test_action_factors_of_many_securities_do_not_mix():
    days = [date(2024, 1, d) for d in (2, 3, 4)]
    bars = pl.concat(
        pl.DataFrame({"symbol": [s] * 3, "trade_date": days, "close": closes})
        for s, closes in {
            "920001.BJ": [10.0, 5.0, 5.0],
            "920002.BJ": [20.0, 19.0, 19.0],
            "920003.BJ": [8.0, 8.0, 8.0],
        }.items()
    )
    zero = {"_bonus": 0.0, "_transfer": 0.0, "_allotment": 0.0, "_allot_cash": 0.0, "_split": 1.0}
    terms = pl.DataFrame(
        [
            {"symbol": "920001.BJ", "ex_date": days[1], "_dividend": 0.0, **zero, "_transfer": 1.0},
            {"symbol": "920002.BJ", "ex_date": days[1], "_dividend": 1.0, **zero},
            # Cash above the previous close cannot be priced: reported, not guessed.
            {"symbol": "920002.BJ", "ex_date": days[2], "_dividend": 50.0, **zero},
        ]
    )

    series, skipped = action_factor_series(bars, terms)

    rows = {(s, d): f for s, d, f in series.rows()}
    assert rows == {
        ("920001.BJ", days[0]): 1.0,
        ("920001.BJ", days[1]): pytest.approx(2.0),
        ("920002.BJ", days[0]): 1.0,
        ("920002.BJ", days[1]): pytest.approx(20 / 19),
        ("920003.BJ", days[0]): 1.0,
    }
    assert [(s["symbol"], s["ex_date"]) for s in skipped] == [("920002.BJ", "2024-01-04")]
