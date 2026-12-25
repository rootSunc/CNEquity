"""A lake's catalog names the lake's own files relative to it.

DuckLake stores a path as relative only when it starts with the data path the
catalog was attached with. On Windows that comparison once failed for every
registered file, so a copied lake read the files of the lake it came from.
CI runs this file on Windows too: no other system spells one path two ways.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from equitylake_core.catalog import METADATA, Catalog, file_key
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.upgrade import format_migrations, owed, upgrade

SCHEDULED = "ducklake_files_scheduled_for_deletion"


def _add(catalog: Catalog, name: str, value: int) -> Path:
    """Register a one-row file of table ``bars``, creating the table in the same transaction."""
    path = catalog.table_dir("bars") / "2024-01" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    catalog.execute(f"COPY (SELECT {value} AS x) TO '{path.as_posix()}' (FORMAT parquet)")
    with catalog.transaction():
        if not catalog.has_table("bars"):
            catalog.execute("CREATE TABLE bars (x INTEGER)")
        catalog.register_file("bars", path)
    return path


def _drop(catalog: Catalog, value: int) -> None:
    """Drop the file holding *value* and expire every snapshot that listed it."""
    catalog.execute(f"DELETE FROM bars WHERE x = {value}")
    catalog.expire_snapshots(range(catalog.snapshot()))


def _paths(catalog: Catalog, table: str = "ducklake_data_file") -> list[tuple[str, bool]]:
    rows = catalog.execute(
        f"SELECT path, path_is_relative FROM {METADATA}.{table} ORDER BY data_file_id"
    ).fetchall()
    return [(path, bool(relative)) for path, relative in rows]


def _values(root: Path) -> list[int]:
    with Catalog(root, read_only=True) as catalog:
        return [x for (x,) in catalog.execute("SELECT x FROM bars ORDER BY x").fetchall()]


def _files(root: Path) -> set[str]:
    with Catalog(root, read_only=True) as catalog:
        return set(catalog.data_files("bars") or ())


def _under(root: Path, *names: str) -> set[str]:
    folder = root.resolve() / "data" / "main" / "bars" / "2024-01"
    return {file_key(folder / name) for name in names}


def _make_absolute(root: Path, data: Path | None = None) -> None:
    """Store every path as the engine up to 0.4.0 did on Windows."""
    with Catalog(root) as catalog, catalog.transaction():
        base = file_key(data or catalog.data_root)
        for table, folder in (("ducklake_data_file", "/main/bars/"), (SCHEDULED, "/")):
            catalog.execute(
                f"UPDATE {METADATA}.{table} SET path = '{base}{folder}' || path, "
                "path_is_relative = false WHERE path_is_relative"
            )


def _upgrade(root: Path, tmp_path: Path) -> dict:
    result = upgrade(
        root,
        format_migrations(root),
        record_path=tmp_path / "lake.json",
        version="1",
        backup_to=tmp_path / "backup",
    )
    assert result["done"], result
    return {item["id"]: item for item in result["migrations"]}


@pytest.fixture
def lake(tmp_path) -> Path:
    root = tmp_path / "lake"
    try:
        with Catalog(root, create=True) as catalog:
            _add(catalog, "a.parquet", 1)
            _add(catalog, "b.parquet", 2)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    return root


def test_a_copied_lake_lists_and_changes_only_its_own_files(lake, tmp_path):
    copy = tmp_path / "copy"
    shutil.copytree(lake, copy)
    with Catalog(copy) as catalog:
        _add(catalog, "c.parquet", 3)
        assert _paths(catalog) == [
            ("2024-01/a.parquet", True),
            ("2024-01/b.parquet", True),
            ("2024-01/c.parquet", True),
        ]
    assert _files(copy) == _under(copy, "a.parquet", "b.parquet", "c.parquet")
    assert _files(lake) == _under(lake, "a.parquet", "b.parquet")
    assert (_values(copy), _values(lake)) == ([1, 2, 3], [1, 2])


def test_cleaning_up_a_copied_lake_leaves_the_original_whole(lake, tmp_path):
    with Catalog(lake) as catalog:
        _drop(catalog, 1)
        assert _paths(catalog, SCHEDULED) == [("main/bars/2024-01/a.parquet", True)]
    copy = tmp_path / "copy"
    shutil.copytree(lake, copy)
    with Catalog(copy) as catalog:
        catalog.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    assert not any(Path(path).exists() for path in _under(copy, "a.parquet"))
    assert all(Path(path).exists() for path in _under(lake, "a.parquet"))


def test_a_moved_lake_keeps_its_files(lake, tmp_path):
    moved = lake.rename(tmp_path / "moved")
    assert _values(moved) == [1, 2]
    assert _files(moved) == _under(moved, "a.parquet", "b.parquet")


def test_the_upgrade_makes_absolute_paths_relative_in_every_snapshot(lake, tmp_path):
    with Catalog(lake) as catalog:
        old = catalog.snapshot()
        catalog.execute("DELETE FROM bars WHERE x = 1")
        latest = catalog.snapshot()
    _make_absolute(lake)
    owes = owed({}, format_migrations(lake))
    assert [m.id for m in owes] == ["core.relative-paths"]
    assert owes[0].run(apply=False) == {"affected": 2, "left": 0, "examples": []}
    assert owed({}, format_migrations(lake))  # a preview changes nothing

    assert _upgrade(lake, tmp_path)["core.relative-paths"]["affected"] == 2

    assert owed({}, format_migrations(lake)) == []
    with Catalog(lake, read_only=True) as catalog:
        assert _paths(catalog) == [("2024-01/a.parquet", True), ("2024-01/b.parquet", True)]
        assert catalog.snapshot() == latest
        assert set(catalog.data_files("bars", old) or ()) == _under(lake, "a.parquet", "b.parquet")
    assert _values(lake) == [2]
    with Catalog(tmp_path / "backup", read_only=True) as backup:
        assert not any(relative for _, relative in _paths(backup))


@pytest.mark.parametrize("original_remains", [True, False])
def test_the_upgrade_gives_a_copied_or_moved_lake_its_own_files(lake, tmp_path, original_remains):
    with Catalog(lake) as catalog:
        _drop(catalog, 1)
    _make_absolute(lake)
    other = tmp_path / "other"
    shutil.copytree(lake, other)
    if not original_remains:
        lake.rename(tmp_path / "gone")

    assert _upgrade(other, tmp_path)["core.relative-paths"]["affected"] == 2

    assert _files(other) == _under(other, "b.parquet")
    assert _values(other) == [2]
    with Catalog(other) as catalog:
        assert _paths(catalog, SCHEDULED) == [("main/bars/2024-01/a.parquet", True)]
        catalog.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    if original_remains:
        assert all(Path(path).exists() for path in _under(lake, "a.parquet", "b.parquet"))


def test_a_path_that_names_no_file_of_this_lake_is_left_and_reported(lake, tmp_path):
    _make_absolute(lake)
    other = tmp_path / "other"
    shutil.copytree(lake, other)
    lost, changed = sorted(_under(other, "a.parquet", "b.parquet"))
    Path(lost).unlink()
    Path(changed).write_bytes(b"not the recorded size")

    relative = format_migrations(other)[0]
    assert not relative.needed()
    report = relative.run(apply=True)
    assert (report["affected"], report["left"]) == (0, 2)
    assert set(report["examples"]) == _under(lake, "a.parquet", "b.parquet")
    assert _files(other) == _under(lake, "a.parquet", "b.parquet")
