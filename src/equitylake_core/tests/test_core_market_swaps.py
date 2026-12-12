"""Partitions a market wrote itself, committed through the core writer (`LakeWrite.swap_partitions`)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from equitylake_core import records
from equitylake_core.catalog import Catalog, copy_catalog
from equitylake_core.catalog_cache import close_shared
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import InputChanged, Lake, PartitionFiles
from equitylake_core.spec import DatasetSpec, Registry
from equitylake_core.write import WriteRejected

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "code": "VARCHAR", "close": "DOUBLE"},
    key=("day", "code"),
    time="day",
    partition="month",
    schema_version=3,
    fingerprint="f" * 64,
)
# Keeps a row per fetch of one fact: never unique, never scanned.
HOLDERS = DatasetSpec(
    name="holders",
    columns={"day": "DATE", "code": "VARCHAR", "fetched": "VARCHAR"},
    key=("day", "code"),
    unique=False,
)
REGISTRY = Registry([BARS, HOLDERS])
MONTH = "day >= DATE '2024-01-01' AND day < DATE '2024-02-01'"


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


def _file(root: Path, label: str, rows: dict) -> Path:
    path = root / label / "part-merged.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    # A placed file is linked into the lake read-only: a new one replaces it here.
    path.unlink(missing_ok=True)
    pl.DataFrame(rows).write_parquet(path)
    return path


def _bars(root, closes, days=(date(2024, 1, 2),)):
    return _file(
        root,
        "day=2024-01",
        {"day": list(days), "code": ["A"] * len(days), "close": closes},
    )


def _swap(write, root, files, *, base=None, remove=(), **options):
    write.swap_partitions(
        "bars",
        [PartitionFiles("day=2024-01", MONTH, "2024-01", tuple(files), tuple(remove))],
        base=base,
        files_root=root,
        partition_column="day",
        **options,
    )


def _row(lake, dataset="bars"):
    with Catalog(lake.root, read_only=True) as catalog:
        cursor = catalog.execute(
            "SELECT * FROM _revisions WHERE dataset = ? ORDER BY revision DESC LIMIT 1", [dataset]
        )
        names = [column[0] for column in cursor.description]
        return dict(zip(names, cursor.fetchone(), strict=True))


def test_a_market_partition_commits_with_the_revision_the_market_defines(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write("run-1") as write:
        _swap(write, root, [_bars(root, [1.0])], metadata={"reason": "daily"})
        result = write.commit()
    assert result.rows["bars"] == 1 and result.partitions["bars"] == ("day=2024-01",)
    row = _row(lake)
    assert (row["revision"], row["run_id"], row["schema_version"]) == (1, "run-1", 3)
    assert row["contract_fingerprint"] == "f" * 64
    assert json.loads(row["changed_partitions"]) == ["bars/day=2024-01"]
    assert row["digest_where"] == f"({MONTH})" and row["unique_keys"] is True
    assert json.loads(row["metadata"]) == {"base_revision_id": None, "reason": "daily"}
    files = result.revisions["bars"]["files"]
    assert [entry["path"] for entry in files] == ["bars/day=2024-01/part-merged.parquet"]
    assert row["content_digest"] == records.content_digest("bars", 3, "f" * 64, files)
    assert lake.load("bars")["close"].to_list() == [1.0]


def test_a_dataset_moved_since_its_checkout_or_an_input_read_is_refused(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write() as write:
        _swap(write, root, [_bars(root, [1.0])])
        write.commit()
    first = _row(lake)["revision_id"]
    with lake.write() as write:
        _swap(write, root, [_bars(root, [2.0])], base=None)
        with pytest.raises(InputChanged, match="since checkout"):
            write.commit()
    with lake.write() as write:
        write.expect("holders", "some-other-revision")
        _swap(write, root, [_bars(root, [2.0])], base=first)
        with pytest.raises(InputChanged, match="holders"):
            write.commit()
    assert lake.load("bars")["close"].to_list() == [1.0]


def test_a_row_outside_its_partition_is_refused(lake, tmp_path):
    root = tmp_path / "checkout"
    stray = _bars(root, [1.0, 2.0], days=(date(2024, 1, 2), date(2024, 2, 1)))
    with lake.write() as write:
        _swap(write, root, [stray])
        with pytest.raises(WriteRejected, match="1 row"):
            write.commit()


def test_uniqueness_is_computed_unless_the_spec_keeps_every_fetch(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write() as write:
        _swap(write, root, [_bars(root, [1.0, 2.0], days=(date(2024, 1, 2), date(2024, 1, 2)))])
        write.commit()
    assert _row(lake)["unique_keys"] is False
    folder = root / "holders"
    held = _file(folder, "", {"day": [date(2024, 1, 2)], "code": ["A"], "fetched": ["t1"]})
    with lake.write() as write:
        write.swap_partitions(
            "holders", [PartitionFiles("", None, "", (held,))], base=None, files_root=folder
        )
        write.commit()
    assert _row(lake, "holders")["unique_keys"] is False


def test_a_republished_revision_keeps_its_number_id_and_shape(lake, tmp_path):
    root = tmp_path / "checkout"
    identity = {
        "revision": 7,
        "revision_id": "r7",
        "run_id": "elsewhere",
        "content_digest": "d" * 64,
    }
    with lake.write() as write:
        _swap(
            write,
            root,
            [_bars(root, [1.0])],
            identity=identity,
            schema_version=2,
            contract_fingerprint="e" * 64,
        )
        write.commit()
    row = _row(lake)
    assert (row["revision"], row["revision_id"], row["run_id"]) == (7, "r7", "elsewhere")
    assert (row["schema_version"], row["contract_fingerprint"]) == (2, "e" * 64)
    assert row["content_digest"] == "d" * 64
    with lake.write() as write:
        _swap(write, root, [_bars(root, [2.0])], base="r7", identity={**identity, "revision": 7})
        with pytest.raises(WriteRejected, match="not newer"):
            write.commit()


def test_a_rehearsal_commits_into_a_copy_and_leaves_the_lake_alone(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write() as write:
        _swap(write, root, [_bars(root, [1.0])])
        write.commit()
    base = _row(lake)["revision_id"]
    view_root = tmp_path / "view"
    copy_catalog(lake.root, view_root)
    view = Lake(view_root, REGISTRY)
    checked = []
    with Catalog(lake.root, read_only=True) as catalog:
        held = [p.as_posix() for p in catalog.table_dir("bars").rglob("*.parquet")]
    with lake.write() as write:
        _swap(write, root, [_bars(root, [5.0])], base=base, remove=held)
        write.check("seen", lambda catalog: checked.append(1) or None)
        write.commit(into=view)
        assert view.load("bars")["close"].to_list() == [5.0]
        assert lake.load("bars")["close"].to_list() == [1.0]
    assert checked == [1]
    # The rehearsal's files in the lake's data folder go with the write.
    with Catalog(lake.root, read_only=True) as catalog:
        on_disk = sorted(p.name for p in catalog.table_dir("bars").rglob("*.parquet"))
    assert len(on_disk) == 1


def test_on_commit_adds_records_in_the_same_transaction(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write() as write:
        _swap(write, root, [_bars(root, [1.0])])
        write.on_commit(lambda w: w.record("_notes", {"note": "hello"}))
        write.commit()
    with Catalog(lake.root, read_only=True) as catalog:
        assert catalog.execute("SELECT note FROM _notes").fetchall() == [("hello",)]


def _lake_files(lake) -> list[str]:
    with Catalog(lake.root, read_only=True) as catalog:
        return [
            row[0]
            for row in catalog.execute(
                "SELECT data_file FROM ducklake_list_files('lake', 'bars')"
            ).fetchall()
        ]


def test_a_merge_that_moves_rows_records_no_change_and_refuses_other_rows(lake, tmp_path):
    root = tmp_path / "checkout"
    with lake.write() as write:
        _swap(write, root, [_bars(root, [1.0, 2.0], days=(date(2024, 1, 2), date(2024, 1, 3)))])
        write.commit()
    held, base = _lake_files(lake), _row(lake)["revision_id"]
    merged = tmp_path / "merged" / "rows.parquet"
    merged.parent.mkdir()
    pl.DataFrame(
        {"day": [date(2024, 1, 2), date(2024, 1, 3)], "code": ["A", "A"], "close": [1.0, 3.0]}
    ).write_parquet(merged)
    with lake.write() as write:
        write.swap_partitions(
            "bars",
            [PartitionFiles("day=2024-01", MONTH, "merged", (merged,), tuple(held))],
            base=base,
            files_root=tmp_path / "merged",
            rows_unchanged=True,
        )
        with pytest.raises(WriteRejected, match="not the 2 they replace"):
            write.commit()
    assert lake.load("bars")["close"].to_list() == [1.0, 2.0]

    merged.unlink()
    pl.DataFrame(
        {"day": [date(2024, 1, 2), date(2024, 1, 3)], "code": ["A", "A"], "close": [1.0, 2.0]}
    ).write_parquet(merged)
    with lake.write("merge") as write:
        write.swap_partitions(
            "bars",
            [PartitionFiles("day=2024-01", MONTH, "merged", (merged,), tuple(held))],
            base=base,
            files_root=tmp_path / "merged",
            rows_unchanged=True,
        )
        write.commit()
    row = _row(lake)
    assert json.loads(row["changed_partitions"]) == [] and row["unique_keys"] is True
    assert [Path(path).parent.name for path in _lake_files(lake)] == ["merged"]
    assert sorted(lake.load("bars")["close"].to_list()) == [1.0, 2.0]
