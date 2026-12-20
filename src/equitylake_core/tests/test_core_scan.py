"""Lake.scan is the lazy form of Lake.load."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
    partition="month",
    sort=("code", "day"),
)
REGISTRY = Registry([BARS])
D1, D2 = date(2024, 1, 2), date(2024, 1, 3)


@pytest.fixture
def lake(tmp_path):
    try:
        made = Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    with made.write("seed") as write:
        write.put(
            "bars",
            pl.DataFrame(
                {
                    "day": [D1, D2, D1],
                    "code": ["B", "A", "A"],
                    "close": [2.0, 3.0, 1.0],
                }
            ),
        )
        write.commit()
    return made


def test_scan_collects_what_load_returns(lake):
    loaded = lake.load("bars", start=D1, end=D2, columns=["code", "close"])
    scanned = lake.scan("bars", start=D1, end=D2, columns=["code", "close"]).collect()
    assert scanned.equals(loaded)


def test_scan_lazy_keeps_the_snapshot_until_collect(lake):
    with lake.scan("bars") as found:
        frame = found.lazy().filter(pl.col("code") == "A").collect()
    assert frame["close"].to_list() == [1.0, 3.0]
    with lake.write("later") as write:
        write.put("bars", pl.DataFrame({"day": [D2], "code": ["B"], "close": [9.0]}))
        write.commit()
    assert lake.load("bars").height == 4
