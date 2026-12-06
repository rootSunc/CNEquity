"""Purge fault injection and maintenance checks against tiny offline lakes."""

from __future__ import annotations

import json
import sqlite3
from datetime import date

import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_lake_write import _bars

from cnequity.config import Config
from cnequity.meta_layout import lake_dir
from cnequity.storage.lifecycle import LifecycleError, LifecycleStore, digest

DAY = date(2024, 6, 18)


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    for i in range(5):
        publish_rows(cfg, "daily_bars", _bars(DAY, {"600000.SH": float(i)}), run_id=str(i))
    store = LifecycleStore(cfg.meta_root)
    store.import_manifest(
        {
            "schema_version": 1,
            "meta_root": str(store.meta),
            "holds": {},
            "reference_roots": [],
            "reference_fingerprint": digest([]),
        }
    )
    return cfg, store


def matured(store, keep: int = 2):
    """A deletion plan of every revision *keep* leaves unprotected."""
    ids = [o["object_id"] for o in store.inspect(keep=keep)["objects"] if not o["blocked_reasons"]]
    return store.plan(selected_ids=ids, keep=keep)


def _ids(store) -> set[str]:
    return {o["object_id"] for o in store.inventory()}


def _closes(cfg) -> list[float]:
    from cnequity.query import catalog_read, load

    catalog_read.close_all()
    return load("daily_bars", config=cfg)["close"].to_list()


def _fail_at_expiry(monkeypatch, *, after: bool, error: BaseException):
    """Raise *error* at the catalog's snapshot expiry, before or after it runs."""
    from equitylake_core.catalog import Catalog

    real = Catalog.execute

    def execute(self, sql, *args, **kwargs):
        expiring = "ducklake_expire_snapshots" in sql
        if expiring and not after:
            raise error
        result = real(self, sql, *args, **kwargs)
        if expiring and after:
            raise error
        return result

    monkeypatch.setattr(Catalog, "execute", execute)


def test_a_deletion_plan_names_its_versions(lake):
    cfg, store = lake
    with pytest.raises(LifecycleError, match="without duplicates"):
        store.plan(selected_ids=[])
    current = next(o["object_id"] for o in store.inspect()["objects"] if o["current"])
    with pytest.raises(LifecycleError, match="current version"):
        store.plan(selected_ids=[current])
    plan = matured(store)
    assert len(plan["purge_ids"]) == 3
    assert plan["explicit_selection"] is True


def test_every_version_reports_the_size_of_its_files(lake):
    _cfg, store = lake
    sizes = [o["logical_bytes"] for o in store.inventory()]
    assert len(sizes) == 5 and all(size > 0 for size in sizes)
    assert matured(store)["logical_bytes_to_purge"] > 0


def test_purge_keeps_current_and_is_idempotent(lake):
    cfg, store = lake
    plan = matured(store)
    current = next(o["object_id"] for o in store.inventory() if o["current"])
    with pytest.raises(LifecycleError, match="maintenance"):
        store.purge(plan["plan_id"])
    assert _ids(store) >= set(plan["purge_ids"])
    result = store.purge(plan["plan_id"], maintenance=True)
    assert result["status"] == "complete"
    assert set(result["items"]) == set(plan["purge_ids"])
    assert result["logical_bytes_deleted"] == plan["logical_bytes_to_purge"]
    assert _ids(store) == {o["object_id"] for o in plan["objects"]} - set(plan["purge_ids"])
    assert current in _ids(store)
    assert _closes(cfg) == [4.0]
    assert store.purge(plan["plan_id"], maintenance=True) == result


@pytest.mark.parametrize("change", ["hold", "publish"])
def test_purge_rejects_changed_plan_before_deleting(lake, change):
    cfg, store = lake
    plan = matured(store)
    obj = next(o for o in plan["objects"] if o["object_id"] in plan["purge_ids"])
    if change == "hold":
        store.hold(obj["object_id"], "new dependency")
    else:
        publish_rows(cfg, "daily_bars", _bars(DAY, {"600000.SH": 999.0}), run_id="new")
    with pytest.raises(LifecycleError):
        store.purge(plan["plan_id"], maintenance=True)
    assert _ids(store) >= {o["object_id"] for o in plan["objects"]}


def test_running_ingestion_and_invalid_manifest_block_purge(lake):
    cfg, store = lake
    plan = matured(store)
    manifest = cfg.meta_root / "manifest.db"
    with sqlite3.connect(manifest) as connection:
        connection.execute("CREATE TABLE ingestion_runs (run_id TEXT, status TEXT)")
        connection.execute("INSERT INTO ingestion_runs VALUES ('busy', 'running')")
    with pytest.raises(LifecycleError, match="running"):
        store.purge(plan["plan_id"], maintenance=True)
    manifest.write_bytes(b"broken sqlite")
    with pytest.raises(LifecycleError, match="verify"):
        store.purge(plan["plan_id"], maintenance=True)
    assert _ids(store) >= set(plan["purge_ids"])


def test_publication_lock_blocks_purge(lake):
    from concurrent.futures import ThreadPoolExecutor

    from equitylake_core.lock import LockUnavailable, lake_mutation_lock

    cfg, store = lake
    plan = matured(store)
    with lake_mutation_lock(lake_dir(cfg.meta_root)), ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(store.purge, plan["plan_id"], maintenance=True)
        with pytest.raises(LockUnavailable):
            future.result(timeout=5)
    assert _ids(store) >= {o["object_id"] for o in plan["objects"]}


def test_partial_failure_resumes_without_expanding_scope(lake, monkeypatch):
    cfg, store = lake
    plan = matured(store)
    with monkeypatch.context() as patch:
        _fail_at_expiry(patch, after=False, error=OSError("injected failure"))
        with pytest.raises(OSError, match="injected"):
            store.purge(plan["plan_id"], maintenance=True)
    journal = json.loads((store.root / "purges" / f"{plan['plan_id']}.json").read_text())
    assert journal["status"] == "error" and journal["logical_bytes_deleted"] == 0
    with pytest.raises(LifecycleError, match="unfinished"):
        store.plan(selected_ids=plan["purge_ids"])
    result = store.purge(plan["plan_id"], maintenance=True)
    assert result["status"] == "complete"
    assert set(result["items"]) == set(plan["purge_ids"])
    assert _ids(store) == {o["object_id"] for o in plan["objects"]} - set(plan["purge_ids"])
    assert _closes(cfg) == [4.0]


def test_new_hold_blocks_retry_after_partial_failure(lake, monkeypatch):
    _, store = lake
    plan = matured(store)
    with monkeypatch.context() as patch:
        _fail_at_expiry(patch, after=False, error=OSError("stop"))
        with pytest.raises(OSError):
            store.purge(plan["plan_id"], maintenance=True)
    value = store.registry()
    value["holds"] = {plan["purge_ids"][0]: [{"reason": "discovered dependency"}]}
    store.import_manifest(value)
    with pytest.raises(LifecycleError, match="stale"):
        store.purge(plan["plan_id"], maintenance=True)
    assert _ids(store) >= set(plan["purge_ids"])


def test_crash_after_expiry_is_resumable(lake, monkeypatch):
    cfg, store = lake
    plan = matured(store)
    with monkeypatch.context() as patch:
        _fail_at_expiry(patch, after=True, error=KeyboardInterrupt("simulated interruption"))
        with pytest.raises(KeyboardInterrupt):
            store.purge(plan["plan_id"], maintenance=True)
    result = store.purge(plan["plan_id"], maintenance=True)
    assert result["status"] == "complete"
    assert _closes(cfg) == [4.0]


def test_requires_bytes_closure_and_provenance_are_distinct(lake):
    _, store = lake
    ids = [o["object_id"] for o in store.inventory() if o["revision"] > 0]
    a, b, c = ids[:3]
    case = {
        "case_id": "repair-1",
        "roots": [a],
        "dependencies": [
            {"from": a, "to": b, "kind": "requires_bytes"},
            {"from": b, "to": a, "kind": "requires_bytes"},
            {"from": b, "to": c, "kind": "provenance"},
        ],
    }
    store.import_manifest({**store.registry(), "cases": [case]})
    value = store.registry()
    assert a in value["holds"] and b in value["holds"] and c not in value["holds"]
    candidates = [
        o["object_id"] for o in store.inspect(keep=1)["objects"] if not o["blocked_reasons"]
    ]
    assert a not in candidates
    with pytest.raises(LifecycleError, match="immutable"):
        store.import_manifest({**value, "cases": [{**case, "roots": [c]}]})
    value["holds"].pop(b)
    store._save(value)
    with pytest.raises(LifecycleError, match="missing"):
        store.registry()


def test_case_registration_checks_evidence_and_holds(lake, tmp_path):
    from cnequity.storage.revisions import sha256_file

    _, store = lake
    plan = matured(store)
    oid = plan["purge_ids"][0]
    evidence = tmp_path / "published.json"
    evidence.write_text("{}")
    case = {
        "case_id": "repair-proof",
        "roots": [oid],
        "dependencies": [],
        "evidence": [{"path": str(evidence), "sha256": sha256_file(evidence)}],
    }
    store.register_case(case)
    assert oid in store.registry()["holds"]
    store.register_case(case)
    assert len(store.registry()["cases"]) == 1
    evidence.write_text('{"changed": true}')
    with pytest.raises(LifecycleError, match="evidence"):
        store.register_case(case)
