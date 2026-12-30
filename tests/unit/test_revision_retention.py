"""Configured revision retention expires old catalog revisions and keeps held ones."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.cli._shared import attach_revision_retention
from cnequity.config import Config, load_config
from cnequity.config.bootstrap import path_for_toml
from cnequity.meta_layout import RELEASE_RECORD
from cnequity.query import catalog_read, load
from cnequity.storage.catalog_bridge import catalog_retention, lake_root
from cnequity.storage.lifecycle import LifecycleError, LifecycleStore
from cnequity.storage.revisions import apply_configured_revision_retention
from equitylake_core.catalog import Catalog
from equitylake_core.records import revision_snapshot


def _bars(close: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [date(2024, 6, 18)],
            "open": [close],
            "high": [close],
            "low": [close],
            "close": [close],
            "volume": [100.0],
            "amount": [1000.0],
            "source": ["test"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-18T10:00:00+00:00"],
        }
    )


def _lake(tmp_path: Path, count: int = 5) -> tuple[Config, list]:
    """A lake whose daily bars were published *count* times, closing at 10, 11, ..."""
    cfg = Config(data_root=tmp_path / "lake")
    revisions = []
    for index in range(count):
        published = publish_rows(cfg, "daily_bars", _bars(10.0 + index), run_id=f"run-{index}")
        assert published is not None
        revisions.append(published)
    return cfg, revisions


def _retained(cfg: Config, revisions: list) -> list[bool]:
    """Whether each revision's catalog snapshot is still live."""
    catalog_read.close_all()
    with Catalog(lake_root(cfg), read_only=True) as catalog:
        # None once retention let the revision's rows go.
        return [
            revision_snapshot(catalog, "daily_bars", r.revision_id) is not None for r in revisions
        ]


def _close(cfg: Config, revision) -> list[float]:
    catalog_read.close_all()
    return load("daily_bars", config=cfg, revision=revision.revision)["close"].to_list()


def test_retention_keeps_the_newest_revisions(tmp_path):
    cfg, revisions = _lake(tmp_path, 4)
    cfg.revision_keep_generations = 2

    report = apply_configured_revision_retention(cfg)

    assert report is not None and report["status"] == "ok"
    assert report["keep"] == 2
    assert report["removed"] == report["catalog"]["snapshots_expired"] > 0
    assert _retained(cfg, revisions) == [False, False, True, True]
    assert _close(cfg, revisions[2]) == [12.0]
    catalog_read.close_all()
    assert load("daily_bars", config=cfg)["close"].to_list() == [13.0]
    assert report["freed_bytes"] == report["catalog"]["bytes_freed"]


def test_a_read_pinned_to_an_expired_revision_says_so(tmp_path):
    from cnequity.storage.revisions import RevisionConsistencyError

    cfg, revisions = _lake(tmp_path, 3)
    cfg.revision_keep_generations = 1
    apply_configured_revision_retention(cfg)

    with pytest.raises(RevisionConsistencyError, match="no longer retained"):
        _close(cfg, revisions[0])
    assert _close(cfg, revisions[2]) == [12.0]


def test_retention_keeps_a_held_revision_and_the_current_one(tmp_path):
    cfg, revisions = _lake(tmp_path)
    lifecycle = LifecycleStore(cfg.meta_root)
    lifecycle.import_manifest(
        {
            "schema_version": 1,
            "meta_root": str(lifecycle.meta),
            "holds": {},
        }
    )
    lifecycle.hold(f"revision/daily_bars/{revisions[0].revision_id}", "pinned")
    cfg.revision_keep_generations = 1

    apply_configured_revision_retention(cfg)

    assert _retained(cfg, revisions) == [True, False, False, False, True]
    assert _close(cfg, revisions[0]) == [10.0]


def _release(cfg: Config, snapshot: int) -> None:
    path = cfg.meta_root / RELEASE_RECORD
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"snapshot": snapshot}), encoding="utf-8")


def test_retention_keeps_the_snapshot_the_session_release_names(tmp_path):
    cfg, revisions = _lake(tmp_path)
    cfg.revision_keep_generations = 1
    with Catalog(lake_root(cfg), read_only=True) as catalog:
        released, _ = revision_snapshot(catalog, "daily_bars", revisions[1].revision_id)
    _release(cfg, released)

    apply_configured_revision_retention(cfg)

    assert _retained(cfg, revisions) == [False, True, False, False, True]
    assert _close(cfg, revisions[1]) == [11.0]


def test_the_released_snapshot_cannot_be_picked_for_deletion(tmp_path):
    cfg, revisions = _lake(tmp_path, 3)
    with Catalog(lake_root(cfg), read_only=True) as catalog:
        released, _ = revision_snapshot(catalog, "daily_bars", revisions[0].revision_id)
    _release(cfg, released)
    store = LifecycleStore(cfg.meta_root)
    oid = f"revision/daily_bars/{revisions[0].revision_id}"

    held = {o["object_id"]: o["blocked_reasons"] for o in store.inspect(keep=1)["objects"]}
    assert held[oid] == ["session_release"]
    with pytest.raises(LifecycleError):
        store.plan(selected_ids=[oid], keep=1)


def _imported_notes(tmp_path, cfg):
    notes = cfg.meta_root / "notes"
    notes.mkdir(parents=True)
    evidence = notes / "pin.md"
    evidence.write_text("pinned\n", encoding="utf-8")
    lifecycle = LifecycleStore(cfg.meta_root)
    lifecycle.import_manifest({"schema_version": 1, "meta_root": str(lifecycle.meta), "holds": {}})
    return lifecycle, evidence


def test_a_note_citing_a_revision_does_not_keep_it(tmp_path):
    """Releases before 0.25.0 held every revision a file under meta/ cited."""
    cfg, revisions = _lake(tmp_path)
    lifecycle, evidence = _imported_notes(tmp_path, cfg)
    evidence.write_text(f"see revision {revisions[0].revision_id}\n", encoding="utf-8")
    cfg.revision_keep_generations = 1

    apply_configured_revision_retention(cfg)

    assert _retained(cfg, revisions) == [False, False, False, False, True]
    assert lifecycle.registry()["holds"] == {}


def test_release_drops_manual_and_retired_reference_holds_and_retention_then_prunes(tmp_path):
    cfg, revisions = _lake(tmp_path)
    lifecycle, evidence = _imported_notes(tmp_path, cfg)
    oid = f"revision/daily_bars/{revisions[0].revision_id}"
    lifecycle.hold(oid, "rollback")
    registry = lifecycle.registry()
    registry["holds"][oid].append(
        {"kind": "reference", "source": str(evidence), "revision_id": revisions[0].revision_id}
    )
    lifecycle._save(registry)

    result = lifecycle.release(oid, "migration verified")

    assert result["dropped"] == 2 and result["still_held_by"] == []
    registry = lifecycle.registry()
    assert oid not in registry["holds"]
    assert registry["releases"][-1]["object_id"] == oid
    cfg.revision_keep_generations = 1
    apply_configured_revision_retention(cfg)
    assert _retained(cfg, revisions)[0] is False


def test_releasing_a_case_drops_its_holds_and_keeps_the_others(tmp_path):
    import hashlib

    cfg, revisions = _lake(tmp_path)
    lifecycle, evidence = _imported_notes(tmp_path, cfg)
    first, second = (f"revision/daily_bars/{r.revision_id}" for r in revisions[:2])
    case = {
        "case_id": "repair-1",
        "roots": ["case/repair-1"],
        "evidence": [
            {"path": str(evidence), "sha256": hashlib.sha256(evidence.read_bytes()).hexdigest()}
        ],
        "dependencies": [
            {"from": "case/repair-1", "to": oid, "kind": "requires_bytes"}
            for oid in (first, second)
        ],
    }
    lifecycle.register_case(case)
    lifecycle.hold(second, "baseline")

    result = lifecycle.release("case/repair-1", "repair verified; changed rows exported")

    assert result["dropped"] == 3 and result["still_held"] == [second]
    registry = lifecycle.registry()
    assert registry["cases"] == []
    assert first not in registry["holds"] and "case/repair-1" not in registry["holds"]
    assert [r["reason"] for r in registry["holds"][second]] == ["baseline"]
    assert registry["releases"][-1]["case"] == case
    with pytest.raises(LifecycleError, match="No case"):
        lifecycle.release("case/repair-1", "again")
    cfg.revision_keep_generations = 1
    apply_configured_revision_retention(cfg)
    assert _retained(cfg, revisions) == [False, True, False, False, True]


def test_release_requires_a_note_and_an_existing_hold(tmp_path):
    cfg, revisions = _lake(tmp_path, 1)
    lifecycle, _evidence = _imported_notes(tmp_path, cfg)
    with pytest.raises(LifecycleError):
        lifecycle.release(f"revision/daily_bars/{revisions[0].revision_id}", "note")
    lifecycle.hold(f"revision/daily_bars/{revisions[0].revision_id}", "pin")
    with pytest.raises(LifecycleError):
        lifecycle.release(f"revision/daily_bars/{revisions[0].revision_id}", " ")


def test_unfinished_purge_blocks_retention(tmp_path):
    cfg, revisions = _lake(tmp_path)
    journal = cfg.meta_root / "lifecycle" / "purges"
    journal.mkdir(parents=True)
    (journal / "abc.json").write_text('{"status": "prepared"}', encoding="utf-8")
    cfg.revision_keep_generations = 1

    with pytest.raises(LifecycleError, match="unfinished purge"):
        catalog_retention(cfg, apply=True)
    report = apply_configured_revision_retention(cfg)

    assert report is not None and report["status"] == "failed"
    assert "unfinished purge" in report["error"] and report["removed"] == 0
    assert _retained(cfg, revisions) == [True] * len(revisions)


def test_default_keeps_five_revisions(tmp_path):
    cfg, revisions = _lake(tmp_path, 6)
    assert cfg.revision_keep_generations == 5

    report = apply_configured_revision_retention(cfg)

    assert report is not None and report["status"] == "ok"
    assert report["keep"] == 5
    assert report["removed"] > 0
    assert _retained(cfg, revisions) == [False] + [True] * 5
    assert _close(cfg, revisions[1]) == [11.0]


def test_zero_keeps_every_revision(tmp_path, capsys):
    cfg, revisions = _lake(tmp_path)
    cfg.revision_keep_generations = 0
    payload: dict = {}

    attach_revision_retention(cfg, payload)

    assert payload == {}
    assert capsys.readouterr().err == ""
    assert apply_configured_revision_retention(cfg) is None
    assert _retained(cfg, revisions) == [True] * len(revisions)


def test_keep_generations_loads_from_config_and_rejects_a_boolean(tmp_path):
    path = tmp_path / "cnequity.toml"
    path.write_text(
        "\n".join(
            [
                'extends = "builtin"',
                "[data]",
                f'root = "{path_for_toml(tmp_path / "lake")}"',
                "[storage.retention]",
                "keep_generations = 2",
                "",
            ]
        ),
        encoding="utf-8",
    )
    assert load_config(path).revision_keep_generations == 2
    path.write_text(
        f'extends = "builtin"\n[data]\nroot = "{path_for_toml(tmp_path / "lake")}"\n',
        encoding="utf-8",
    )
    assert load_config(path).revision_keep_generations == 5
    path.write_text(
        "\n".join(
            [
                'extends = "builtin"',
                "[data]",
                f'root = "{path_for_toml(tmp_path / "lake")}"',
                "[storage.retention]",
                "keep_generations = true",
                "",
            ]
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="keep_generations"):
        load_config(path)


def test_keep_days_loads_from_config_defaults_to_seven_and_rejects_negative(tmp_path):
    path = tmp_path / "cnequity.toml"
    head = f'extends = "builtin"\n[data]\nroot = "{path_for_toml(tmp_path / "lake")}"\n'
    path.write_text(head, encoding="utf-8")
    assert load_config(path).revision_keep_days == 7
    path.write_text(head + "[storage.retention]\nkeep_days = 0\n", encoding="utf-8")
    assert load_config(path).revision_keep_days == 0
    path.write_text(head + "[storage.retention]\nkeep_days = -1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="keep_days"):
        load_config(path)


def test_a_command_of_many_passes_applies_retention_once_at_its_end(monkeypatch):
    from cnequity.cli._shared import retention_once

    calls = []

    def apply(config):
        calls.append(config)
        return {"status": "ok", "removed": 0, "keep": 5}

    monkeypatch.setattr("cnequity.storage.revisions.apply_configured_revision_retention", apply)
    config = object()
    with retention_once(config) as report:
        with retention_once(config) as inner:
            for _ in range(3):
                attach_revision_retention(config, {})
        assert calls == [] and inner == {}
    assert calls == [config]
    with retention_once(config) as nothing:
        pass  # no pass published: nothing to expire
    assert len(calls) == 1 and nothing == {}
    assert report["revision_retention"]["status"] == "ok"
    attach_revision_retention(config, {})
    assert len(calls) == 2
