"""Lifecycle checks use only tiny, isolated lakes and local evidence files."""

from __future__ import annotations

import json
from datetime import date

import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_rows
from tests.unit.test_lake_write import _bars

from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.storage.catalog_bridge import catalog_retention
from cnequity.storage.lifecycle import LifecycleError, LifecycleStore

DAY = date(2026, 1, 1)


def _publish(cfg, close: float, *, run_id: str, metadata: dict | None = None):
    """Publish one bar as the whole of its month; *metadata* goes on the revision."""
    if metadata is None:
        return publish_rows(cfg, "daily_bars", _bars(DAY, {"600000.SH": close}), run_id=run_id)
    from cnequity.query import catalog_read
    from cnequity.storage.lake_write import DatasetPublish, LakeWrite

    catalog_read.close(cfg)
    with LakeWrite(cfg, run_id) as write:
        write.checkout("daily_bars").rewrite("trade_date=2026-01", _bars(DAY, {"600000.SH": close}))
        write.publish({"daily_bars": DatasetPublish(1, "test", metadata)})
    catalog_read.close(cfg)


@pytest.fixture
def lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    for i in range(7):
        _publish(cfg, float(i), run_id=f"run-{i}")
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    (evidence / "report.json").write_text("{}")
    store = LifecycleStore(cfg.meta_root)
    store.import_manifest({"schema_version": 1, "meta_root": str(store.meta), "holds": {}})
    return cfg, store, evidence


def candidates(store, keep: int = 2) -> list[str]:
    return [o["object_id"] for o in store.inspect(keep=keep)["objects"] if not o["blocked_reasons"]]


def _ids(store) -> list[str]:
    return [o["object_id"] for o in store.inventory()]


def test_preview_deletes_nothing_and_a_hold_keeps_a_version(lake):
    cfg, store, _ = lake
    before = _ids(store)
    preview = catalog_retention(cfg, apply=False, keep=2)
    assert preview["snapshots_kept"] == 2 and preview["snapshots_expired"] > 0
    assert _ids(store) == before
    oid = candidates(store)[0]
    store.hold(oid, "Replay input")
    assert oid not in candidates(store)
    assert catalog_retention(cfg, apply=False, keep=2)["snapshots_kept"] == 3
    assert _ids(store) == before


def test_a_merge_that_changed_no_row_does_not_use_up_a_place(lake):
    """`storage merge-files` publishes a revision whose rows did not change."""
    cfg, store, _ = lake
    for i in range(2):
        _publish(
            cfg,
            6.0,
            run_id=f"merge-{i}",
            metadata={"reason": "merge_files", "content_changed": False},
        )
    report = store.inspect(keep=2)
    kept = sorted(o["revision"] for o in report["objects"] if o["blocked_reasons"])
    # The two newest content revisions (6 and 7) and both merges after them.
    assert kept[-4:] == [6, 7, 8, 9]
    assert len([o for o in report["objects"] if not o["blocked_reasons"]]) == 5


@pytest.mark.parametrize("change", ["hold", "publish"])
def test_changes_invalidate_saved_plan(lake, change):
    cfg, store, _ = lake
    oid = candidates(store)[0]
    plan = store.plan(selected_ids=[oid], keep=2)
    if change == "hold":
        store.hold(oid, "New dependency")
    else:
        _publish(cfg, 99.0, run_id="new")
    with pytest.raises(LifecycleError):
        store.purge(plan["plan_id"], maintenance=True, manifest=cfg.manifest_path)
    assert oid in _ids(store)


def test_import_never_releases_and_a_file_citing_an_id_holds_nothing(lake):
    _, store, evidence = lake
    oid = candidates(store)[0]
    store.hold(oid, "Explicit hold")
    registry = store.registry()
    store.import_manifest({**registry, "holds": {}})
    assert oid in store.registry()["holds"]
    cited = candidates(store)[0]
    (evidence / "note.md").write_text(f"see {cited.rsplit('/', 1)[-1]}")
    assert cited in candidates(store)
    with pytest.raises(LifecycleError, match="retired"):
        store.import_manifest({**registry, "reference_roots": [{"path": str(evidence)}]})


def test_a_hold_lapses_after_its_last_day(lake):
    from datetime import timedelta

    _, store, _ = lake
    oid = candidates(store)[0]
    store.hold(oid, "Until tomorrow", until=date.today() + timedelta(days=1))
    assert oid not in candidates(store)
    with pytest.raises(LifecycleError, match="past"):
        store.hold(oid, "Already over", until=date.today() - timedelta(days=1))
    value = json.loads(store.registry_path.read_text())
    value["holds"][oid][0]["expires_at"] = (date.today() - timedelta(days=1)).isoformat()
    store.registry_path.write_text(json.dumps(value))
    assert oid in candidates(store)
    store.hold(candidates(store)[-1], "Another")  # a save records the lapsed hold's release
    releases = store.registry()["releases"]
    assert [r["object_id"] for r in releases if r["note"] == "hold expired"] == [oid]


def test_corrupt_registry_fails_closed(lake):
    cfg, store, _ = lake
    store.registry_path.write_text("[]")
    with pytest.raises(LifecycleError):
        catalog_retention(cfg, apply=False, keep=5)
    with pytest.raises(LifecycleError):
        store.inspect()


def test_a_plan_rejects_a_version_the_lake_does_not_hold(lake):
    _, store, _ = lake
    with pytest.raises(LifecycleError):
        store.plan(selected_ids=["revision/daily_bars/orphan"])


def test_plan_tampering_and_cross_lake_registry_rejected(lake):
    cfg, store, _ = lake
    plan = store.plan(selected_ids=candidates(store)[:1])
    path = store.root / "plans" / f"{plan['plan_id']}.json"
    value = json.loads(path.read_text())
    value["keep"] = 1
    path.write_text(json.dumps(value))
    with pytest.raises(LifecycleError, match="modified"):
        store.purge(plan["plan_id"], maintenance=True, manifest=cfg.manifest_path)
    registry = store.registry()
    registry["meta_root"] = "/different/lake"
    store.registry_path.write_text(json.dumps(registry))
    with pytest.raises(LifecycleError, match="identity"):
        store.inspect()


def test_preview_and_plan_work_without_import_and_never_delete(lake):
    cfg, store, _ = lake
    store.registry_path.unlink()
    assert catalog_retention(cfg, apply=False, keep=2)["snapshots_expired"] > 0
    assert store.plan(selected_ids=candidates(store)[:1])["purge_ids"]
    assert store.registry()["holds"] == {}
    assert len(_ids(store)) == 7


def test_preview_does_not_create_an_empty_lake(tmp_path):
    cfg = Config(data_root=tmp_path / "absent")
    assert catalog_retention(cfg, apply=False, keep=5) is None
    assert not cfg.data_root.exists()


def test_cli_plan_previews_with_the_configured_keep(lake, monkeypatch):
    cfg, store, _ = lake
    monkeypatch.setattr("cnequity.cli.storage_cmds._cfg", lambda _: cfg)
    runner = CliRunner()
    result = runner.invoke(cli, ["storage", "plan", "--keep", "2"])
    assert result.exit_code == 0, result.output
    two = json.loads(result.stdout)
    assert two["keep"] == 2 and two["snapshots_kept"] == 2
    result = runner.invoke(cli, ["storage", "plan"])
    five = json.loads(result.stdout)
    assert five["keep"] == cfg.revision_keep_generations == 5
    assert five["snapshots_kept"] == 5
    assert two["snapshots_expired"] - five["snapshots_expired"] == 3
    result = runner.invoke(cli, ["storage", "plan", "--phase", "mark"])
    assert result.exit_code == 0
    assert "no longer used" in result.stderr
    assert json.loads(result.stdout) == five
    assert len(_ids(store)) == 7
    assert not list((store.root / "plans").glob("*.json")), "a preview saves no plan"


def test_clean_without_import_is_preview_only(lake, monkeypatch):
    cfg, store, _ = lake
    store.registry_path.unlink()
    monkeypatch.setattr("cnequity.cli.maintain_cmds._cfg", lambda _: cfg)
    result = CliRunner().invoke(cli, ["run", "clean"])
    assert result.exit_code == 0, result.output
    report = json.loads(result.stdout)
    assert report["dry_run"] is True
    assert report["bytes_freed"] == 0
    assert report["catalog_retention"]["snapshots_expired"] > 0
    assert len(_ids(store)) == 7
    assert not store.registry_path.exists()
