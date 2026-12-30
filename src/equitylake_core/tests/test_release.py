"""A release must always refer to the snapshot that passed the gate."""

import json
from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from equitylake_core import release
from equitylake_core.catalog import read_snapshot
from equitylake_core.lake import Lake
from equitylake_core.release import (
    build_release,
    publish_release,
    released_objects,
    stable_lake_id,
)
from equitylake_core.spec import DatasetSpec, Registry

DAY = date(2026, 2, 4)
NOW = datetime(2026, 2, 4, 22, tzinfo=timezone.utc)


def _spec(name):
    return DatasetSpec(
        name=name,
        columns={"symbol": "VARCHAR", "trade_date": "DATE", "close": "DOUBLE"},
        key=("symbol", "trade_date"),
        time="trade_date",
    )


@pytest.fixture
def lake(tmp_path):
    return Lake.init(tmp_path / "lake", Registry([_spec("bars"), _spec("news")], zone=timezone.utc))


def put(lake, value, name="bars"):
    with lake.write() as writer:
        writer.put(name, pl.DataFrame({"symbol": ["ABC"], "trade_date": [DAY], "close": [value]}))
        writer.commit()
    return lake.snapshot()


def build(lake, **changed):
    args = dict(
        lake_id="lake-1",
        market="xx",
        session=DAY,
        snapshot=lake.snapshot(),
        required=["bars"],
        data_versions={"bars": "v1"},
        now=NOW,
    )
    return build_release(lake, **{**args, **changed})


def test_atomic_session_and_read_scope(lake, tmp_path):
    first = put(lake, 1.0)
    target = tmp_path / "meta" / "release.json"
    target.parent.mkdir()
    assert not build(lake, required=["bars", "absent"])["quality_gate_ok"]
    initial = build(lake)
    assert initial["quality_gate_ok"]
    assert publish_release(lake, target, initial) == initial
    assert publish_release(lake, target, build(lake, now=NOW + timedelta(seconds=1))) == initial
    assert json.loads(target.read_text()) == initial

    put(lake, 2.0)
    with pytest.raises(ValueError, match="snapshot changed"):
        publish_release(lake, target, initial)
    with read_snapshot(lake.root, first):
        assert lake.snapshot() == first
        with pytest.raises(ValueError, match="conflicting"):
            lake.load("bars", snapshot=first + 1)
        assert lake.load("bars")["close"].item() == 1.0
        with pytest.raises(ValueError, match="conflicting"), read_snapshot(lake.root, first + 1):
            pass
    assert lake.load("bars")["close"].item() == 2.0
    current = build(lake)
    assert current["revisions"] != initial["revisions"]
    assert current["release_id"] != initial["release_id"]
    publish_release(lake, target, current)
    with pytest.raises(ValueError, match="backwards"):
        publish_release(lake, target, build(lake, session=DAY - timedelta(days=1)))
    assert json.loads(target.read_text()) == current


def test_the_release_names_each_table_at_its_revision_of_that_snapshot(lake):
    snapshots = [put(lake, float(value)) for value in range(1, 6)]
    recorded = {row["snapshot"]: row["revision_id"] for row in lake.revisions("bars")}
    for snapshot in snapshots:
        assert build(lake, snapshot=snapshot)["revisions"] == {"bars": recorded[snapshot]}


def test_a_write_to_another_table_makes_no_new_release(lake, tmp_path, monkeypatch):
    put(lake, 1.0)
    target = tmp_path / "release.json"
    initial = publish_release(lake, target, build(lake))
    put(lake, 1.0, name="news")
    later = build(lake)
    assert later["snapshot"] > initial["snapshot"]
    assert later["release_id"] == initial["release_id"]
    assert publish_release(lake, target, later) == initial

    # Retention expired the snapshot the file names: readers need one that exists.
    monkeypatch.setattr(release, "live_snapshots", lambda catalog: {later["snapshot"]})
    assert publish_release(lake, target, later) == later
    assert json.loads(target.read_text()) == later


def test_a_new_rule_version_or_verdict_is_a_new_release(lake):
    put(lake, 1.0)
    plain = build(lake)
    assert build(lake, data_versions={"bars": "v2"})["release_id"] != plain["release_id"]
    blocked = build(lake, issues=["bars: 1 symbol owed"])
    assert not blocked["quality_gate_ok"]
    assert blocked["release_id"] != plain["release_id"]
    assert build(lake, lake_id="lake-2")["release_id"] != plain["release_id"]


def test_labels_and_versions_are_checked(lake):
    put(lake, 1.0)
    for wrong in ({"market": " "}, {"lake_id": ""}, {"required": []}):
        with pytest.raises(ValueError, match="needed"):
            build(lake, **{"data_versions": {}, **wrong})
    with pytest.raises(ValueError, match="not named: news"):
        build(lake, data_versions={"news": "v1"})
    with pytest.raises(ValueError, match="time zone"):
        build(lake, now=datetime(2026, 2, 4))


def test_a_lake_is_named_by_its_record_or_else_by_its_place(tmp_path):
    record = tmp_path / "lake.json"
    placed = stable_lake_id(record, tmp_path, prefix="xx")
    assert placed.startswith("xx-path-")
    assert placed == stable_lake_id(record, tmp_path / "." / "", prefix="xx")
    assert placed != stable_lake_id(record, tmp_path / "other", prefix="xx")
    record.write_text(json.dumps({"lake_id": " "}))
    assert stable_lake_id(record, tmp_path, prefix="xx") == placed
    record.write_text(json.dumps({"lake_id": "mine"}))
    assert stable_lake_id(record, tmp_path, prefix="xx") == "mine"


def test_a_table_that_only_follows_renews_the_release_and_never_blocks_it(lake):
    put(lake, 1.0)
    without = build(lake, also=["news", "absent"], data_versions={"bars": "v1", "absent": "v1"})
    assert without["quality_gate_ok"] and without["data_versions"] == {"bars": "v1"}
    assert set(without["revisions"]) <= {"bars", "news"}
    put(lake, 1.0, "news")
    landed = build(lake, also=["news", "absent"])
    assert landed["quality_gate_ok"] and landed["revisions"]["news"]
    assert landed["release_id"] != without["release_id"]


def test_retention_keeps_the_released_snapshot_until_the_next_release(lake, tmp_path):
    from equitylake_core.retention import apply_retention

    target = tmp_path / "meta" / "release.json"
    assert released_objects(target) == set()

    def expire():
        with lake.catalog(read_only=False) as catalog:
            apply_retention(catalog, keep=1, held=released_objects(target), keep_days=0, apply=True)

    first = put(lake, 1.0)
    publish_release(lake, target, build(lake))
    # Later writes of any table pass the release by; its readers still ask for its snapshot.
    for value in (2.0, 3.0):
        put(lake, value)
    put(lake, 1.0, "news")
    expire()
    assert lake.load("bars", snapshot=first)["close"].to_list() == [1.0]

    second = put(lake, 4.0)
    publish_release(lake, target, build(lake))
    put(lake, 5.0)
    expire()
    assert lake.load("bars", snapshot=second)["close"].to_list() == [4.0]
    with lake.catalog() as catalog:
        assert first not in {
            row[0]
            for row in catalog.execute(
                "SELECT snapshot_id FROM ducklake_snapshots('lake')"
            ).fetchall()
        }


@pytest.mark.parametrize("text", ["{", "[]", "{}", '{"snapshot": "3"}', '{"snapshot": true}'])
def test_retention_refuses_a_release_it_cannot_read(tmp_path, text):
    target = tmp_path / "release.json"
    target.write_text(text)
    with pytest.raises(ValueError):
        released_objects(target)
