"""A lake's revision records: each publish numbered and named, the current one, the history."""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from equitylake_core import records
from equitylake_core.catalog import REVISIONS_TABLE, Catalog
from equitylake_core.catalog_cache import close_shared
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.spec import DatasetSpec, Registry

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


@pytest.fixture
def lake(tmp_path):
    try:
        return Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))


def _put(lake, day, close, run="run"):
    frame = pl.DataFrame({"day": [day], "code": ["A"], "close": [close]})
    with lake.write(run) as write:
        write.put("bars", frame)
        return write.commit()


def test_every_publish_is_a_numbered_revision_and_the_latest_is_current(lake):
    first = _put(lake, date(2024, 1, 2), 1.0, run="one")
    second = _put(lake, date(2024, 2, 1), 2.0, run="two")
    found = lake.revisions("bars")
    assert [(row["revision"], row["run"], row["snapshot"]) for row in found] == [
        (1, "one", first.snapshot),
        (2, "two", second.snapshot),
    ]
    assert found[1]["partitions"] == ("2024-02",)
    with Catalog(lake.root, read_only=True) as catalog:
        assert records.current_revision_id(catalog, "bars") == found[1]["revision_id"]
        assert records.keys_unique(catalog, "bars") is True
        assert records.revision_snapshot(catalog, "bars", found[0]["revision_id"]) == (
            first.snapshot,
            True,
        )
    held = records.records(lake.root)
    assert held.current["bars"].revision == 2
    assert [r.revision for r in held.history("bars")] == [1, 2]
    # Recorded as <dataset>/<label>; Lake.revisions() gives the labels.
    assert held.find("bars", found[0]["revision_id"]).changed_partitions == ("bars/2024-01",)


def _lean_lake(root):
    """A lake whose ``_revisions`` has the shape core lakes wrote before revision ids."""
    with Catalog(root, create=True) as catalog:
        catalog.execute(
            f"CREATE TABLE {REVISIONS_TABLE} (dataset VARCHAR, run VARCHAR, partitions VARCHAR, "
            "rows BIGINT, rows_digest VARCHAR, digest_algorithm VARCHAR, rejected BIGINT)"
        )
        snapshots = []
        for dataset, run, parts, rejected in (
            ("bars", "a", "2024-01,2024-02", 0),
            ("codes", "a", "", 1),
            ("bars", "b", "2024-03", 2),
        ):
            catalog.execute(
                f"INSERT INTO {REVISIONS_TABLE} VALUES (?, ?, ?, 5, 'd', 'alg', ?)",
                [dataset, run, parts, rejected],
            )
            snapshots.append(catalog.snapshot())
    return snapshots


def test_records_of_the_earlier_shape_move_into_the_history_at_their_snapshots(tmp_path):
    root = tmp_path / "lake"
    try:
        bars_1, codes_1, bars_2 = _lean_lake(root)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    # Read as they are before any write brings them over.
    before = Lake(root, REGISTRY).revisions()
    assert [(r["dataset"], r["run"], r["partitions"]) for r in before] == [
        ("bars", "a", ("2024-01", "2024-02")),
        ("codes", "a", ()),
        ("bars", "b", ("2024-03",)),
    ]
    with Catalog(root) as catalog:
        assert records.lean_record_count(catalog) == 3
        assert records.move_lean_records(catalog) == 3
        assert records.move_lean_records(catalog) == 0  # a second time changes nothing
        assert not records.lean_records(catalog)
        history = catalog.execute(
            f"SELECT dataset, revision, revision_id, snapshot, run_id, changed_partitions, "
            f"rows, rejected FROM {records.HISTORY_TABLE} ORDER BY snapshot"
        ).fetchall()
        assert catalog.execute(f"SELECT count(*) FROM {REVISIONS_TABLE}").fetchone() == (0,)
        assert records.next_revision(catalog, "bars") == 3
    assert [
        (d, n, s, run, json.loads(parts), rows, rej)
        for d, n, _, s, run, parts, rows, rej in history
    ] == [
        ("bars", 1, bars_1, "a", ["2024-01", "2024-02"], 5, 0),
        ("codes", 1, codes_1, "a", [], 5, 1),
        ("bars", 2, bars_2, "b", ["2024-03"], 5, 2),
    ]
    after = Lake(root, REGISTRY).revisions()
    assert [(r["dataset"], r["run"], r["partitions"], r["snapshot"]) for r in after] == [
        (r["dataset"], r["run"], r["partitions"], r["snapshot"]) for r in before
    ]
    held = records.records(root)
    assert held.current["bars"].revision == 2 and held.current["bars"].snapshot == bars_2
    assert held.current["codes"].revision == 1


def test_a_write_refuses_records_of_the_earlier_shape_and_continues_after_the_move(tmp_path):
    """Moving them rewrites the record tables: the upgrade's work, never a write's."""
    root = tmp_path / "lake"
    try:
        _lean_lake(root)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    lake = Lake(root, REGISTRY)
    with pytest.raises(records.LakeMigrationRequired, match="core.revision-history"):
        _put(lake, date(2024, 4, 1), 4.0, run="c")
    with Catalog(root, read_only=True) as catalog:
        assert records.lean_records(catalog)  # the refused write left the records alone
    assert len(lake.revisions("bars")) == 2
    with Catalog(root) as catalog:
        records.move_lean_records(catalog)
    _put(lake, date(2024, 4, 1), 4.0, run="c")
    found = lake.revisions("bars")
    assert [(row["revision"], row["run"]) for row in found] == [(1, "a"), (2, "b"), (3, "c")]
    assert records.records(root).current["bars"].revision == 3


def test_a_record_whose_snapshot_expired_moves_without_one(tmp_path):
    root = tmp_path / "lake"
    try:
        bars_1, _, bars_2 = _lean_lake(root)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    with Catalog(root) as catalog:
        catalog.execute(f"CALL ducklake_expire_snapshots('lake', versions => [{bars_1}])")
        records.move_lean_records(catalog)
        moved = catalog.execute(
            f"SELECT revision, revision_id, snapshot, committed_at, run_id FROM "
            f"{records.HISTORY_TABLE} WHERE dataset = 'bars' ORDER BY revision"
        ).fetchall()
    assert moved[0][0] == 1 and moved[0][1] == f"{bars_1}-1"
    assert moved[0][2:] == (None, None, "a")
    assert moved[1][:3] == (2, f"{bars_2}-2", bars_2)
    assert [r["revision"] for r in Lake(root, REGISTRY).revisions("bars")] == [2]


def test_a_core_revision_records_the_shape_and_the_files_it_wrote(lake):
    _put(lake, date(2024, 1, 2), 1.0, run="one")
    _put(lake, date(2024, 1, 3), 2.0, run="two")
    spec = lake.registry["bars"]
    with Catalog(lake.root, read_only=True) as catalog:
        rows = catalog.execute(
            "SELECT schema_version, contract_fingerprint, content_digest, changed_partitions,"
            " digest_where, metadata, revision_id FROM _revisions WHERE dataset = 'bars'"
            " ORDER BY revision"
        ).fetchall()
    first, second = rows
    assert first[0] == spec.schema_version == 1
    assert first[1] == spec.contract_fingerprint and len(first[1]) == 64
    assert len(first[2]) == 64 and first[2] != second[2]
    assert json.loads(first[3]) == ["bars/2024-01"]
    assert "2024-01" in first[4]
    assert json.loads(first[5]) == {"base_revision_id": None}
    assert json.loads(second[5]) == {"base_revision_id": first[6]}


def test_content_digest_matches_the_market_receipt_digest():
    files = [{"path": "bars/2024-01/part.parquet", "size_bytes": 10, "sha256": "ab" * 32}]
    import hashlib

    expected = hashlib.sha256(
        json.dumps(
            {"dataset": "bars", "schema_version": 2, "contract_fingerprint": "f", "files": files},
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    assert records.content_digest("bars", 2, "f", files) == expected


def test_current_pin_needs_no_history_and_history_is_lazy_by_dataset(lake):
    _put(lake, date(2024, 1, 2), 1.0, run="one")
    _put(lake, date(2024, 2, 1), 2.0, run="two")
    held = records.records(lake.root)
    tip = held.current["bars"]
    assert held.find("bars", tip.revision_id) == tip
    assert not held._history
    assert held.history("missing") == []
    assert "bars" not in held._history
    assert [r.revision for r in held.history("bars")] == [1, 2]
    assert held.find("bars", 1) == held.history("bars")[0]
    assert held.history("bars")[-1] == tip
