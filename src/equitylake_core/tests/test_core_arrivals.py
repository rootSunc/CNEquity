"""A publication records when it first moved a dataset's newest day forward."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from equitylake_core.arrivals import recorded, tracked
from equitylake_core.coverage import Coverage
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
    partition="month",
    coverage=Coverage("session", start=date(2026, 1, 2)),
)
CODES = DatasetSpec(
    name="codes",
    columns={"code": "VARCHAR", "name": "VARCHAR"},
    key=("code",),
)
REGISTRY = Registry([BARS, CODES])


@pytest.fixture
def lake(tmp_path):
    try:
        return Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))


def _bars(*rows):
    return pl.DataFrame(
        rows,
        schema={"day": pl.Date, "code": pl.String, "close": pl.Float64},
        orient="row",
    )


def test_only_a_dataset_covered_by_session_or_day_is_tracked():
    assert tracked(BARS)
    assert not tracked(CODES)
    weekly = DatasetSpec(
        name="weeks",
        columns={"day": "DATE", "code": "VARCHAR"},
        key=("day", "code"),
        time="day",
        coverage=Coverage("week"),
    )
    refreshed = DatasetSpec(
        name="listed",
        columns={"code": "VARCHAR"},
        key=("code",),
        coverage=Coverage("day", by="write"),
    )
    assert not tracked(weekly)
    assert not tracked(refreshed)


def test_only_a_day_past_the_newest_on_record_arrives(lake):
    with lake.write("first") as write:
        write.put("bars", _bars((date(2026, 12, 15), "A", 10.0)))
        write.commit()
    with lake.write("rewrite") as write:
        write.put("bars", _bars((date(2026, 12, 14), "A", 9.0)))
        write.commit()
    with lake.write("next") as write:
        write.put("bars", _bars((date(2026, 12, 16), "A", 11.0)))
        write.commit()
    with lake.write("codes") as write:
        write.put("codes", pl.DataFrame({"code": ["A"], "name": ["One"]}))
        write.commit()

    with lake.catalog() as catalog:
        rows = recorded(catalog).sort("period")
    assert rows.select("dataset", "period", "baseline", "run").rows() == [
        ("bars", "2026-12-15", True, "first"),
        ("bars", "2026-12-16", False, "next"),
    ]
