"""A derived table is due when its rule version or its input revisions change."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from equitylake_core import derived
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
)
RETURNS = DatasetSpec(
    name="returns",
    columns={"day": "DATE", "code": "VARCHAR", "ret": "DOUBLE"},
    key=("day", "code"),
    time="day",
)
REGISTRY = Registry([BARS, RETURNS])
D1 = date(2024, 1, 2)


@pytest.fixture
def lake(tmp_path):
    try:
        made = Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    with made.write("seed") as write:
        write.put("bars", pl.DataFrame({"day": [D1], "code": ["A"], "close": [10.0]}))
        write.commit()
    return made


def _build(lake, version=1):
    with lake.write("returns") as write:
        write.replace(
            "returns",
            pl.DataFrame({"day": [D1], "code": ["A"], "ret": [0.0]}),
        )
        derived.record(write, "returns", version, ("bars",))
        write.commit()


def test_a_build_is_current_until_the_rule_or_an_input_changes(lake):
    assert derived.due(lake, "returns", 1, ("bars",), needs=("bars",))
    _build(lake)
    assert not derived.due(lake, "returns", 1, ("bars",), needs=("bars",))
    assert derived.due(lake, "returns", 2, ("bars",), needs=("bars",))
    with lake.write("later") as write:
        write.put("bars", pl.DataFrame({"day": [D1], "code": ["B"], "close": [11.0]}))
        write.commit()
    assert derived.due(lake, "returns", 1, ("bars",), needs=("bars",))


def test_an_input_written_with_the_build_is_part_of_the_digest(lake):
    with lake.write("together") as write:
        write.put("bars", pl.DataFrame({"day": [D1], "code": ["B"], "close": [11.0]}))
        write.replace("returns", pl.DataFrame({"day": [D1], "code": ["A"], "ret": [0.0]}))
        derived.record(write, "returns", 1, ("bars",))
        write.commit()
    found = derived.recorded(lake, "returns")
    assert found is not None
    assert found.inputs == derived.digest(lake.revisions(), ("bars",))
    assert not derived.due(lake, "returns", 1, ("bars",), needs=("bars",))


def test_nothing_is_due_before_the_needed_inputs_exist(tmp_path):
    try:
        lake = Lake.init(tmp_path / "empty", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    assert not derived.due(lake, "returns", 1, ("bars",), needs=("bars",))
