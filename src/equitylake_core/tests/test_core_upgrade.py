"""Upgrading a lake (`equitylake_core.upgrade`): what it owes, the run, the record."""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from equitylake_core import records
from equitylake_core.catalog import CATALOG_FILE, REVISIONS_TABLE, Catalog
from equitylake_core.catalog_cache import close_shared
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.holds import HoldStore
from equitylake_core.lake import Lake
from equitylake_core.spec import DatasetSpec, Registry
from equitylake_core.upgrade import (
    Migration,
    apply,
    format_migrations,
    owed,
    read_record,
    upgrade,
)

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
    partition="month",
)
REGISTRY = Registry([BARS])


@pytest.fixture(autouse=True)
def _fresh_readers():
    close_shared()
    yield
    close_shared()


def _fix(name, introduced_in=None, *, needed=None, optional=False, calls=None, fail=False):
    def run(*, apply):
        if calls is not None:
            calls.append((name, apply))
        if fail:
            raise RuntimeError("source down")
        return {"affected": 2}

    return Migration(name, name, run, needed, introduced_in, optional)


def test_a_repair_is_owed_until_recorded_unless_the_lake_was_built_by_its_release_or_later():
    first, second = _fix("first", "0.18.0"), _fix("second", "0.20.0")
    assert owed({}, [first, second]) == [first, second]
    assert owed({"created_with": "0.19.0"}, [first, second]) == [second]
    assert owed({"created_with": "0.17.0", "migrations": {"first": {}}}, [first, second]) == [
        second
    ]
    assert owed({}, [_fix("chosen", "0.1.0", optional=True)]) == []


def test_a_format_migration_is_owed_exactly_when_the_lake_says_so():
    state = {"lean": True}
    check = _fix("core.x", needed=lambda: state["lean"])
    # Even recorded as done: a lake restored from an older backup owes it again.
    record = {"created_with": "9.9.9", "migrations": {"core.x": {"status": "applied"}}}
    assert owed(record, [check]) == [check]
    state["lean"] = False
    assert owed({}, [check]) == []


def test_apply_records_each_and_stops_at_a_failure(tmp_path):
    path = tmp_path / "lake.json"
    calls = []
    steps = [_fix("a", calls=calls), _fix("b", calls=calls, fail=True), _fix("c", calls=calls)]
    result = apply(steps, record_path=path, version="1.0")
    assert result["done"] is False
    assert [item["id"] for item in result["migrations"]] == ["a", "b"]
    assert "source down" in result["migrations"][1]["error"]
    assert calls == [("a", True), ("b", True)]
    done = read_record(path)["migrations"]
    assert set(done) == {"a"}
    assert done["a"]["status"] == "applied" and done["a"]["version"] == "1.0"
    assert read_record(path)["format"] == 1
    # Run again: what was recorded is not owed, so it resumes at the failure.
    assert [m.id for m in owed(read_record(path), steps)] == ["b", "c"]


def _lean_lake(root):
    with Catalog(root, create=True) as catalog:
        catalog.execute(
            f"CREATE TABLE {REVISIONS_TABLE} (dataset VARCHAR, run VARCHAR, partitions VARCHAR, "
            "rows BIGINT, rows_digest VARCHAR, digest_algorithm VARCHAR, rejected BIGINT)"
        )
        for run in ("a", "b"):
            catalog.execute(
                f"INSERT INTO {REVISIONS_TABLE} VALUES ('bars', ?, '2024-01', 1, 'd', 'alg', 0)",
                [run],
            )


def test_upgrade_backs_up_moves_the_records_and_lets_writes_continue(tmp_path):
    root, record_path = tmp_path / "lake", tmp_path / "lake.json"
    try:
        _lean_lake(root)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    migrations = format_migrations(root)
    assert [m.id for m in owed({}, migrations)] == ["core.revision-history"]
    assert dict(owed({}, migrations)[0].run(apply=False)) == {
        "affected": 2
    }  # a preview changes nothing
    assert [m.id for m in owed({}, migrations)] == ["core.revision-history"]

    with Catalog(root, read_only=True) as catalog:
        before = catalog.snapshot()
    result = upgrade(
        root, migrations, record_path=record_path, version="0.1", backup_to=tmp_path / "backup"
    )

    assert result["done"] is True
    # The lake as the upgrade found it is held, with no last day.
    assert result["held"] == f"snapshot/{before}"
    holds = HoldStore(tmp_path / "holds.json")
    assert holds.held() == {result["held"]}
    assert "core.revision-history" in holds.holds()[result["held"]][0]["reason"]
    assert [(m["id"], m["affected"]) for m in result["migrations"]] == [
        ("core.revision-history", 2)
    ]
    assert (tmp_path / "backup" / CATALOG_FILE).is_file()
    with Catalog(tmp_path / "backup", read_only=True) as backup:
        assert records.lean_records(backup)  # the backup holds the lake as it was
    assert owed({}, migrations) == []
    assert (
        json.loads(record_path.read_text())["migrations"]["core.revision-history"]["affected"] == 2
    )

    lake = Lake(root, REGISTRY)
    assert [r["run"] for r in lake.revisions("bars")] == ["a", "b"]
    with lake.write("c") as write:
        write.put("bars", pl.DataFrame({"day": [date(2024, 2, 1)], "code": ["A"], "close": [1.0]}))
        write.commit()
    assert [r["revision"] for r in lake.revisions("bars")] == [1, 2, 3]

    again = upgrade(
        root, migrations, record_path=record_path, version="0.1", backup_to=tmp_path / "again"
    )
    assert again["migrations"] == [] and again["backup"] is None and again["held"] is None
    assert not (tmp_path / "again").exists()


def test_a_new_lake_owes_no_format_migration(tmp_path):
    try:
        Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    assert owed({}, format_migrations(tmp_path / "lake")) == []
    assert owed({}, format_migrations(tmp_path / "nowhere")) == []


def test_a_column_stored_narrower_than_declared_is_widened(tmp_path):
    from dataclasses import replace

    narrow = replace(BARS, columns={**BARS.columns, "n": "UINTEGER", "w": "FLOAT"})
    wide = replace(BARS, columns={**BARS.columns, "n": "BIGINT", "w": "DOUBLE"})
    try:
        lake = Lake.init(tmp_path / "lake", Registry([narrow]))
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    row = {"day": [date(2024, 1, 2)], "code": ["A"], "close": [1.0], "n": [3], "w": [0.5]}
    with lake.write("seed") as write:
        write.put("bars", pl.DataFrame(row))
        write.commit()
    close_shared()

    *_, widen = format_migrations(lake.root, Registry([wide]))
    assert widen.id == "core.declared-types" and widen.needed()
    assert widen.run(apply=False)["columns"] == [
        "bars.n: UINTEGER -> BIGINT",
        "bars.w: FLOAT -> DOUBLE",
    ]
    assert widen.run(apply=True)["affected"] == 2
    assert not widen.needed()
    with Catalog(lake.root, read_only=True) as catalog:
        assert catalog.column_types("bars")["n"] == "BIGINT"
        assert catalog.execute("SELECT n, w FROM bars").fetchall() == [(3, 0.5)]
        # The ALTER changes no file: a Polars read of the old file widens it too.
        from equitylake_core import read

        frame = read.scan(catalog, wide).collect()
        assert frame.schema["n"] == pl.Int64 and frame.schema["w"] == pl.Float64
        assert frame.select("n", "w").rows() == [(3, 0.5)]
    # A declared type the stored one does not widen into is left alone.
    *_, other = format_migrations(
        lake.root,
        Registry([replace(BARS, columns={**BARS.columns, "n": "INTEGER", "w": "DOUBLE"})]),
    )
    assert not other.needed()
