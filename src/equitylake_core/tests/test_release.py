"""A release must always refer to the snapshot that passed the gate."""

import json
from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from equitylake_core.catalog import read_snapshot
from equitylake_core.lake import Lake
from equitylake_core.release import build_release, publish_release
from equitylake_core.spec import DatasetSpec, Registry


def test_atomic_session_and_read_scope(tmp_path):
    spec = DatasetSpec(
        name="bars",
        columns={"symbol": "VARCHAR", "trade_date": "DATE", "close": "DOUBLE"},
        key=("symbol", "trade_date"),
        time="trade_date",
    )
    registry = Registry([spec], zone=timezone.utc)
    lake = Lake.init(tmp_path, registry)
    day = date(2026, 2, 4)
    now = datetime(2026, 2, 4, 22, tzinfo=timezone.utc)

    def put(value):
        with lake.write() as writer:
            writer.put(
                "bars", pl.DataFrame({"symbol": ["ABC"], "trade_date": [day], "close": [value]})
            )
            writer.commit()

    put(1.0)
    first = lake.snapshot()
    args = dict(root=tmp_path, market="us", session=day, snapshot=first)
    assert not build_release(lake, required=["bars", "absent"], **args)["quality_gate_ok"]
    initial = build_release(lake, required=["bars"], now=now, **args)
    assert initial["quality_gate_ok"]
    path = publish_release(lake, tmp_path, initial)
    repeated = build_release(lake, required=["bars"], now=now + timedelta(seconds=1), **args)
    publish_release(lake, tmp_path, repeated)
    assert json.loads(path.read_text()) == initial

    put(2.0)
    with pytest.raises(ValueError, match="snapshot changed"):
        publish_release(lake, tmp_path, initial)
    with read_snapshot(tmp_path, first):
        assert lake.snapshot() == first
        with pytest.raises(ValueError, match="conflicting"):
            lake.load("bars", snapshot=first + 1)
        assert lake.load("bars")["close"].item() == 1.0
        with pytest.raises(ValueError, match="conflicting"), read_snapshot(tmp_path, first + 1):
            pass
    assert lake.load("bars")["close"].item() == 2.0
    args["snapshot"] = lake.snapshot()
    current = build_release(lake, required=["bars"], **args)
    assert current["revisions"] != initial["revisions"]
    assert current["release_id"] != initial["release_id"]
    publish_release(lake, tmp_path, current)
    args["session"] = day - timedelta(days=1)
    with pytest.raises(ValueError, match="backwards"):
        publish_release(lake, tmp_path, build_release(lake, required=["bars"], **args))
    assert json.loads(path.read_text()) == current
