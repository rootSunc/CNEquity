"""A repair keeps the rows it drops or changes, and names them on the revision."""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.repairs import REMOVED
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


def test_a_repair_archives_dropped_and_changed_rows_on_the_revision(lake):
    before = lake.load("bars")
    after = before.filter(pl.col("code") == "A").with_columns(close=pl.lit(10.5))
    with lake.write("repair-bars") as write:
        path, rows = write.keep_removed("bars", before, after)
        write.replace("bars", after)
        write.commit()
    assert path is not None and rows == 2
    assert path.parent == lake.root / REMOVED / "bars"
    kept = pl.read_parquet(path).sort("code")
    assert kept["code"].to_list() == ["A", "B"]
    with lake.catalog() as catalog:
        recorded = catalog.records("_revisions", "dataset, run_id, metadata")
    row = recorded.filter(pl.col("run_id") == "repair-bars").row(0, named=True)
    metadata = json.loads(row["metadata"])
    assert metadata["removed_rows"] == 2
    assert metadata["removed_rows_archive"] == path.relative_to(lake.root).as_posix()


def test_an_uncommitted_repair_leaves_no_archive(lake):
    before = lake.load("bars")
    after = before.filter(pl.col("code") == "A")
    with lake.write("repair-abort") as write:
        path, rows = write.keep_removed("bars", before, after)
        assert path is not None and rows == 1
        write.replace("bars", after)
    assert path is not None and not path.exists()
    assert lake.load("bars").height == 2
