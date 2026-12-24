"""The process's shared read-only catalogs: one per lake, a few at a time, reopened when stale."""

from __future__ import annotations

import os
import threading

import pytest

from equitylake_core import catalog_cache, snapshot_store
from equitylake_core.catalog import Catalog
from equitylake_core.extensions import ExtensionUnavailableError


@pytest.fixture(autouse=True)
def _fresh_pool():
    catalog_cache.close_shared()
    yield
    catalog_cache.close_shared()


def _lake(path):
    try:
        with Catalog(path, create=True) as catalog:
            catalog.execute("CREATE TABLE t AS SELECT 1 AS x")
    except ExtensionUnavailableError as exc:  # offline machine without the extensions
        pytest.skip(str(exc))
    return path.resolve()


def test_every_reader_of_a_lake_shares_one_connection(tmp_path):
    root = _lake(tmp_path / "lake")
    with catalog_cache.reading(root) as first:
        # The same thread may use it again inside its own block.
        assert catalog_cache.read_with(root, lambda catalog: catalog) is first
    with catalog_cache.reading(root) as again:
        assert again is first


def test_only_a_few_lakes_stay_open_and_the_oldest_closes(tmp_path):
    roots = [_lake(tmp_path / f"lake-{index}") for index in range(catalog_cache._LIMIT + 2)]
    for root in roots:
        catalog_cache.read_with(root, lambda catalog: catalog.snapshot())
    assert list(catalog_cache._pool) == roots[-catalog_cache._LIMIT :]


def test_a_lake_in_use_is_not_closed_to_make_room(tmp_path):
    roots = [_lake(tmp_path / f"lake-{index}") for index in range(catalog_cache._LIMIT + 1)]
    with catalog_cache.reading(roots[0]) as held:
        for root in roots[1:]:
            catalog_cache.read_with(root, lambda catalog: catalog.snapshot())
        assert held.execute("SELECT count(*) FROM t").fetchone() == (1,)
    assert roots[0] in catalog_cache._pool


def test_another_thread_waits_for_the_lake(tmp_path):
    root = _lake(tmp_path / "lake")
    seen = []
    with catalog_cache.reading(root):
        worker = threading.Thread(
            target=lambda: seen.append(catalog_cache.read_with(root, lambda c: c.snapshot()))
        )
        worker.start()
        worker.join(timeout=0.2)
        assert worker.is_alive() and not seen
    worker.join(timeout=10)
    assert seen


def test_a_budget_is_set_on_the_open_connection(tmp_path):
    root = _lake(tmp_path / "lake")
    with catalog_cache.reading(root) as plain:
        with catalog_cache.reading(root, {"threads": 1, "memory_limit": "1GB"}) as budgeted:
            assert budgeted is plain
            assert budgeted.execute("SELECT current_setting('threads')").fetchone() == (1,)
    # Without a budget, whatever is open serves as it is.
    with catalog_cache.reading(root) as again:
        assert again is plain
        assert again.execute("SELECT current_setting('threads')").fetchone() == (1,)


def test_per_snapshot_values_are_read_again_after_a_commit(tmp_path):
    root = _lake(tmp_path / "lake")
    reads = []

    def count(catalog):
        reads.append(1)
        return catalog.execute("SELECT count(*) FROM t").fetchone()[0]

    assert catalog_cache.per_snapshot(root, "rows", count) == 1
    assert catalog_cache.per_snapshot(root, "rows", count) == 1
    assert len(reads) == 1
    with Catalog(root) as writer:
        writer.execute("INSERT INTO t VALUES (2)")
    assert catalog_cache.per_snapshot(root, "rows", count) == 2
    assert len(reads) == 2


def test_a_stale_connection_is_reopened_once(tmp_path, monkeypatch):
    root = _lake(tmp_path / "lake")
    first = catalog_cache.read_with(root, lambda catalog: catalog)
    calls = []

    def use(catalog):
        calls.append(catalog)
        if catalog is first:
            raise __import__("duckdb").IOException("the lake moved")
        return catalog

    again = catalog_cache.read_with(root, use)
    assert again is not first and calls == [first, again]


def test_a_persisted_value_serves_the_next_process_until_a_commit(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    root = _lake(tmp_path / "lake")
    reads = []

    def count(catalog):
        reads.append(1)
        return catalog.execute("SELECT count(*) FROM t").fetchone()[0]

    assert catalog_cache.per_snapshot(root, "rows", count, persist="rows") == 1
    catalog_cache.close_shared()  # what a new process sees: nothing kept in memory
    assert catalog_cache.per_snapshot(root, "rows", count, persist="rows") == 1
    assert len(reads) == 1
    # Reading never writes into the lake; the value sits in the user cache folder.
    assert not list(root.rglob("*.pickle"))
    assert any((tmp_path / "cache" / "equitylake").rglob("rows.pickle"))

    with Catalog(root) as writer:
        writer.execute("INSERT INTO t VALUES (2)")
    catalog_cache.close_shared()
    assert catalog_cache.per_snapshot(root, "rows", count, persist="rows") == 2
    assert len(reads) == 2


def test_a_replaced_catalog_at_the_same_path_is_read_afresh(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    root = _lake(tmp_path / "lake")
    assert catalog_cache.per_snapshot(root, "rows", lambda c: "old", persist="rows") == "old"
    catalog_cache.close_shared()
    # Same path and snapshot number, but a different catalog file (a restore).
    catalog_file = root / "catalog.sqlite"
    copy = catalog_file.with_suffix(".copy")
    copy.write_bytes(catalog_file.read_bytes())
    copy.replace(catalog_file)
    assert catalog_cache.per_snapshot(root, "rows", lambda c: "new", persist="rows") == "new"


def test_the_read_cache_can_be_turned_off(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setenv("EQUITYLAKE_READ_CACHE", "0")
    root = _lake(tmp_path / "lake")
    assert catalog_cache.per_snapshot(root, "rows", lambda c: 1, persist="rows") == 1
    assert not (tmp_path / "cache" / "equitylake").exists()


def test_a_persisted_value_is_reused_where_files_have_no_owner_uid(tmp_path, monkeypatch):
    # Windows: os.getuid does not exist, and the cache was never reused there.
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.delattr(snapshot_store.os, "getuid", raising=False)
    root = _lake(tmp_path / "lake")
    reads = []

    def count(catalog):
        reads.append(1)
        return catalog.execute("SELECT count(*) FROM t").fetchone()[0]

    assert catalog_cache.per_snapshot(root, "rows", count, persist="rows") == 1
    catalog_cache.close_shared()
    assert catalog_cache.per_snapshot(root, "rows", count, persist="rows") == 1
    assert len(reads) == 1


def _cache_folder(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    return tmp_path / "cache" / "equitylake" / "read-cache"


def test_a_value_over_the_limit_is_not_kept_and_leaves_no_older_one(tmp_path, monkeypatch):
    lakes = _cache_folder(tmp_path, monkeypatch)
    monkeypatch.setattr(snapshot_store, "_MAX_BYTES", 1000)
    snapshot_store.save_any(tmp_path, "rows", "small")
    snapshot_store.save(tmp_path, "stamped", (1,), "small")
    assert snapshot_store.load_any(tmp_path, "rows") == "small"

    snapshot_store.save_any(tmp_path, "rows", "x" * 5000)
    snapshot_store.save(tmp_path, "stamped", (2,), "x" * 5000)
    assert snapshot_store.is_miss(snapshot_store.load_any(tmp_path, "rows"))
    assert snapshot_store.is_miss(snapshot_store.load(tmp_path, "stamped", (1,)))
    assert [path.name for path in lakes.rglob("*") if path.is_file()] == [".swept"]


def test_files_no_command_wrote_for_two_weeks_are_removed_once_a_day(tmp_path, monkeypatch):
    lakes = _cache_folder(tmp_path, monkeypatch)
    gone, kept = tmp_path / "deleted-lake", tmp_path / "lake"
    snapshot_store.save_any(gone, "rows", 1)
    snapshot_store.save_any(kept, "old", 1)
    old = snapshot_store.time.time() - snapshot_store._KEEP_SECONDS - 60
    for path in lakes.rglob("*.pickle"):
        os.utime(path, (old, old))
    foreign = snapshot_store._folder(kept) / "notes.txt"
    foreign.write_text("not ours")
    os.utime(foreign, (old, old))

    snapshot_store.save_any(kept, "rows", 2)  # swept earlier today: nothing is removed
    assert snapshot_store.load_any(gone, "rows") == 1

    os.utime(lakes / ".swept", (old, old))
    snapshot_store.save_any(kept, "rows", 3)
    assert not snapshot_store._folder(gone).exists()
    assert snapshot_store.is_miss(snapshot_store.load_any(kept, "old"))
    assert snapshot_store.load_any(kept, "rows") == 3
    assert foreign.exists()
