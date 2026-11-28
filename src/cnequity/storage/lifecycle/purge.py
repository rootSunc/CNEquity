"""Maintenance-window deletion of chosen revisions, with durable, resumable receipts.

External file readers do not participate in the lake lock. The caller must
stop them and new jobs before explicitly confirming the maintenance window.
"""

from __future__ import annotations

import shutil
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from cnequity.file_lock import lake_lock_root, lake_mutation_lock
from cnequity.i18n import _
from cnequity.meta_layout import MANIFEST_FILE
from cnequity.sqlite_readonly import connect_readonly
from cnequity.storage.atomic import write_json_atomic
from cnequity.storage.lifecycle import LifecycleError, _read
from cnequity.storage.revisions import _reject_symlink_path
from equitylake_core.lock import lake_maintenance


def check_idle(manifest: Path) -> None:
    _reject_symlink_path(manifest)
    if not manifest.exists():
        return
    try:
        with closing(connect_readonly(manifest)) as connection:
            active = connection.execute(
                "SELECT run_id FROM ingestion_runs WHERE status = 'running' LIMIT 1"
            ).fetchone()
    except sqlite3.Error as exc:
        raise LifecycleError("Cannot verify that ingestion is idle") from exc
    if active:
        raise LifecycleError(f"Ingestion is running: {active[0]}")


def unfinished(store) -> list[Path]:
    found = []
    for name in ("purges", "staging-purges"):
        events = store.root / name
        _reject_symlink_path(events)
        found.extend(
            p for p in sorted(events.glob("*.json")) if _read(p).get("status") != "complete"
        )
    return found


def explicit_deletable(obj: dict) -> bool:
    """Operator-chosen history. Current, holds, references and broken receipts stay."""
    if obj.get("current"):
        return False
    return set(obj.get("blocked_reasons") or []) <= {"recent_generation"}


def prepare_selected(store, report: dict, object_ids: list[str]) -> dict:
    """Purge exactly the chosen historical generations, including ones still among the newest N."""
    if unfinished(store):
        raise LifecycleError("An unfinished purge must be resumed before creating another plan")
    if not object_ids or len(object_ids) != len(set(object_ids)):
        raise LifecycleError(_("Choose historical versions without duplicates."))
    by_id = {o["object_id"]: o for o in report["objects"]}
    selected = []
    for oid in object_ids:
        obj = by_id.get(oid)
        if obj is None or not explicit_deletable(obj):
            raise LifecycleError(
                _(
                    "Cannot delete {oid}: it is the current version, or is still referenced or "
                    "retained, or has no receipt."
                ).format(oid=oid)
            )
        selected.append(obj)
    report["purge_ids"] = [o["object_id"] for o in selected]
    report["logical_bytes_to_purge"] = sum(o["logical_bytes"] for o in selected)
    report["explicit_selection"] = True
    return report


def execute(store, plan_id: str, *, maintenance: bool, manifest: Path | None = None) -> dict:
    if not maintenance:
        raise LifecycleError(
            "Purge requires a confirmed maintenance window with all readers/jobs stopped"
        )
    plan = store.read_plan(plan_id)
    if plan.get("phase") != "purge":
        raise LifecycleError("A deletion plan is required")
    event_path = store.root / "purges" / f"{plan_id}.json"
    _reject_symlink_path(event_path)
    with (
        lake_maintenance(lake_lock_root(store.meta)),
        lake_mutation_lock(store.meta, blocking=False),
    ):
        check_idle(manifest or store.meta / MANIFEST_FILE)
        registry = store.registry(required=True)
        if plan["lake_id"] != registry["lake_id"] or plan["meta_root"] != str(store.meta):
            raise LifecycleError("Purge belongs to another lake")
        journal = _read(event_path) if event_path.exists() else None
        if journal and (
            journal.get("plan_id") != plan_id or journal.get("lake_id") != plan["lake_id"]
        ):
            raise LifecycleError("Invalid purge journal identity")
        if any(p != event_path for p in unfinished(store)):
            raise LifecycleError("Resume the other unfinished purge first")
        objects = {o["object_id"]: o for o in plan["objects"]}
        selected = [objects[oid] for oid in plan["purge_ids"]]
        if journal is None:
            journal = {
                "schema_version": 1,
                "plan_id": plan_id,
                "lake_id": plan["lake_id"],
                "status": "prepared",
                "items": {},
                "logical_bytes_deleted": 0,
                "filesystem_free_bytes_before": shutil.disk_usage(store.meta).free,
            }
        if not isinstance(journal.get("items"), dict) or not set(journal["items"]).issubset(
            plan["purge_ids"]
        ):
            raise LifecycleError("Invalid purge journal items")
        if journal.get("schema_version") != 1 or journal.get("status") not in (
            "prepared",
            "error",
            "complete",
        ):
            raise LifecycleError("Invalid purge journal schema or state")
        if journal["status"] == "complete":
            if (
                set(journal["items"]) != set(plan["purge_ids"])
                or any(state != "deleted" for state in journal["items"].values())
                or journal.get("logical_bytes_deleted") != plan["logical_bytes_to_purge"]
            ):
                raise LifecycleError("Invalid completed purge journal")
            return journal
        removed_from_source = set()
        # A purge that stopped after the catalog expired its snapshots, before
        # the journal said so, finds them gone from the inventory.
        held_now = {o["object_id"] for o in store.inventory(measure=False)}
        for obj in selected:
            oid = obj["object_id"]
            state = journal["items"].get(oid)
            if state not in (None, "moving", "deleting", "deleted"):
                raise LifecycleError("Invalid purge item state")
            if state == "deleted" or (state == "deleting" and oid not in held_now):
                removed_from_source.add(oid)
        actual = store._plan(plan["keep"])
        expected = {
            k: v
            for k, v in plan.items()
            if k
            not in (
                "created_at",
                "phase",
                "purge_ids",
                "logical_bytes_to_purge",
                "explicit_selection",
            )
        }
        expected["objects"] = [
            o for o in expected["objects"] if o["object_id"] not in removed_from_source
        ]
        expected["candidate_ids"] = [
            oid for oid in expected["candidate_ids"] if oid not in removed_from_source
        ]
        expected["logical_bytes_selected"] = sum(
            o["logical_bytes"]
            for o in expected["objects"]
            if o["object_id"] in expected["candidate_ids"]
        )
        if actual != expected:
            raise LifecycleError("Purge plan is stale; protections or contents changed")
        if any(o.get("storage") != "catalog" for o in selected):
            raise LifecycleError(
                "This plan selects revision folders from before 0.25.0, which this release "
                "no longer deletes; make a new plan"
            )
        catalog_selected = selected
        for obj in catalog_selected:
            if not explicit_deletable(obj):
                raise LifecycleError(
                    _("Cannot delete {oid}: its protection has changed.").format(
                        oid=obj["object_id"]
                    )
                )

        # All candidates are validated before the first destructive operation.
        def save() -> None:
            _reject_symlink_path(event_path)
            write_json_atomic(event_path, journal, indent=2)

        save()
        try:
            for oid in removed_from_source:
                journal["items"][oid] = "deleted"
            pending_catalog = [
                obj
                for obj in catalog_selected
                if journal["items"].get(obj["object_id"]) != "deleted"
            ]
            if pending_catalog:
                from cnequity.meta_layout import LAKE_DIR
                from cnequity.storage.catalog_bridge import FILE_GRACE_HOURS
                from equitylake_core.catalog import ALIAS, Catalog
                from equitylake_core.lock import lake_files

                lake_dir = store.meta.parent / LAKE_DIR
                for obj in pending_catalog:
                    journal["items"][obj["object_id"]] = "deleting"
                save()
                snapshots = sorted({int(obj["snapshot"]) for obj in pending_catalog})
                with lake_files(lake_dir, shared=False, timeout=0), Catalog(lake_dir) as catalog:
                    versions = "[" + ", ".join(map(str, snapshots)) + "]"
                    catalog.execute(
                        f"CALL ducklake_expire_snapshots('{ALIAS}', versions => {versions})"
                    )
                    catalog.con.abort()
                    catalog.execute(
                        f"CALL ducklake_cleanup_old_files('{ALIAS}', "
                        f"older_than => now() - INTERVAL ({int(FILE_GRACE_HOURS)}) HOUR)"
                    )
                    catalog.con.abort()
                for obj in pending_catalog:
                    journal["items"][obj["object_id"]] = "deleted"
                journal["logical_bytes_deleted"] = sum(
                    objects[key]["logical_bytes"]
                    for key, status in journal["items"].items()
                    if status == "deleted"
                )
                save()
            journal["status"] = "complete"
            journal.pop("error", None)
            journal.pop("partial_deletion_possible", None)
            journal["filesystem_free_bytes_after"] = shutil.disk_usage(store.meta).free
            journal["completed_at"] = datetime.now(timezone.utc).isoformat()
            save()
        except Exception as exc:
            journal["status"] = "error"
            journal["partial_deletion_possible"] = True
            journal["error"] = f"{type(exc).__name__}: {exc}"
            save()
            raise
        # The journal is authoritative; inventory no longer exposes expired snapshots.
        return journal
