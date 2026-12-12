"""Retention (`equitylake_core.retention`) on a core lake: revisions, snapshot holds, counts."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from equitylake_core.catalog import ALIAS, Catalog
from equitylake_core.catalog_cache import close_shared
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.holds import snapshot_object
from equitylake_core.lake import Lake
from equitylake_core.retention import apply_retention, plan_retention
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
    partition="month",
)


@pytest.fixture(autouse=True)
def _fresh_readers():
    close_shared()
    yield
    close_shared()


@pytest.fixture
def lake(tmp_path):
    try:
        return Lake.init(tmp_path / "lake", Registry([BARS]))
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))


def _put(lake, close):
    with lake.write("run") as write:
        write.put(
            "bars", pl.DataFrame({"day": [date(2024, 1, 2)], "code": ["A"], "close": [close]})
        )
        return write.commit().snapshot


def _live(root):
    with Catalog(root, read_only=True) as catalog:
        rows = catalog.execute(f"SELECT snapshot_id FROM ducklake_snapshots('{ALIAS}')")
        return {int(row[0]) for row in rows.fetchall()}


def test_a_held_snapshot_stays_when_its_revision_would_not(lake):
    first = _put(lake, 1.0)
    _put(lake, 2.0)
    latest = _put(lake, 3.0)
    with Catalog(lake.root, read_only=True) as catalog:
        assert plan_retention(catalog, keep=1).keep == {latest}
        held = plan_retention(catalog, keep=1, held={snapshot_object(first)}).keep
        assert held == {first, latest}
        # A held snapshot the catalog no longer has is no snapshot to keep.
        assert plan_retention(catalog, keep=1, held={snapshot_object(10_000)}).keep == {latest}
    with Catalog(lake.root) as catalog:
        assert apply_retention(catalog, keep=1, held={snapshot_object(first)}, apply=True).applied
    assert first in _live(lake.root) and latest in _live(lake.root)
    assert lake.load("bars", snapshot=first)["close"].to_list() == [1.0]


def test_counts_must_be_whole_and_not_negative(lake):
    _put(lake, 1.0)
    with Catalog(lake.root, read_only=True) as catalog:
        for bad in (-1, True, 1.5):
            with pytest.raises(ValueError, match="keep"):
                apply_retention(catalog, keep=bad)
        # Zero turns retention off: nothing is planned away.
        assert apply_retention(catalog, keep=0).snapshots_expired == 0


def test_retention_settles_its_own_bookkeeping(tmp_path):
    # A kept revision read from a later snapshot is recorded in a commit of its
    # own; that commit must not become where the reads go next time, or every
    # run would make one snapshot and expire another.
    codes = DatasetSpec(name="codes", columns={"code": "VARCHAR", "n": "BIGINT"}, key=("code",))
    try:
        lake = Lake.init(tmp_path / "lake", Registry([BARS, codes]))
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    _put(lake, 1.0)
    for n in (1, 2, 3):
        with lake.write("run") as write:
            write.put("codes", pl.DataFrame({"code": ["A"], "n": [n]}))
            write.commit()

    def run():
        with Catalog(lake.root) as catalog:
            return apply_retention(catalog, keep=1, apply=True, grace_hours=0)

    data = max(_live(lake.root))
    assert run().snapshots_expired > 0
    run()  # the snapshot that only created the reads table goes
    settled = _live(lake.root)
    assert data in settled  # current revisions read from the last data snapshot
    again = run()
    assert again.snapshots_expired == 0 and _live(lake.root) == settled
    assert lake.load("bars")["close"].to_list() == [1.0]
    with Catalog(lake.root, read_only=True) as catalog:
        reads = plan_retention(catalog, keep=1).reads
    assert set(reads) == {("bars", next(iter(reads))[1])}
    assert all(snapshot in settled for snapshot, _ in reads.values())


def test_a_revision_retention_let_go_is_no_longer_held(lake):
    from equitylake_core.records import records, revision_snapshot

    _put(lake, 1.0)
    _put(lake, 2.0)
    _put(lake, 3.0)
    ids = [row["revision_id"] for row in lake.revisions("bars")]
    with Catalog(lake.root) as catalog:
        assert apply_retention(catalog, keep=1, apply=True).applied
    close_shared()
    # Only the newest revision's rows are left; the records still list all three.
    assert [row["revision_id"] for row in lake.revisions("bars")] == ids
    assert records(lake.root).revision_ids() == {("bars", ids[-1])}
    with Catalog(lake.root, read_only=True) as catalog:
        assert revision_snapshot(catalog, "bars", ids[0]) is None
        assert revision_snapshot(catalog, "bars", ids[-1]) is not None
