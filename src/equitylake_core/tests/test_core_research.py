"""A research snapshot copies one catalog snapshot; a later write does not change it."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.holds import HoldStore, snapshot_object
from equitylake_core.lake import Lake
from equitylake_core.research import freeze, lake_root, verify
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
)
REGISTRY = Registry([BARS])
D1 = date(2024, 1, 2)


@pytest.fixture
def lake(tmp_path):
    try:
        made = Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    with made.write("seed") as write:
        write.replace(
            "bars",
            pl.DataFrame({"day": [D1, D1], "code": ["A", "B"], "close": [10.0, 11.0]}),
        )
        write.commit()
    return made


def test_a_frozen_snapshot_keeps_its_rows_after_the_lake_moves_on(lake, tmp_path):
    original = lake.load("bars")
    held = HoldStore(tmp_path / "holds.json")
    frozen = freeze(
        lake,
        tmp_path / "paper",
        ["bars"],
        receipts=[{"dataset": "bars", "snapshot": lake.snapshot()}],
        results=[original],
        holds=held,
    )
    with lake.write("later") as write:
        write.replace(
            "bars",
            pl.DataFrame({"day": [D1], "code": ["A"], "close": [9.0]}),
        )
        write.commit()
    verify(frozen.path)
    copied = Lake(lake_root(frozen.path), REGISTRY)
    assert copied.snapshot() == frozen.snapshot
    assert copied.load("bars").sort("code").equals(original.sort("code"))
    assert lake.load("bars").height == 1
    assert snapshot_object(frozen.snapshot) in held.held()


def test_an_earlier_snapshot_can_be_frozen(lake, tmp_path):
    first = lake.snapshot()
    original = lake.load("bars", snapshot=first)
    with lake.write("later") as write:
        write.replace(
            "bars",
            pl.DataFrame({"day": [D1], "code": ["A"], "close": [9.0]}),
        )
        write.commit()
    frozen = freeze(lake, tmp_path / "paper", ["bars"], snapshot=first)
    copied = Lake(lake_root(frozen.path), REGISTRY)
    assert frozen.snapshot == first
    assert copied.load("bars", snapshot=first).sort("code").equals(original.sort("code"))
    assert lake.load("bars").height == 1
