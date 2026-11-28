"""``meta/lake.json``: which version built this lake and what it has had.

Kept apart from ``storage.migrations`` because creating a lake needs only the
record, while the migrations run repairs — operations that publish through the
quality gate and so sit well above storage.
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from cnequity.meta_layout import LAKE_RECORD, LEGACY_STATE, STORAGE_RECORD
from cnequity.storage.atomic import write_json_atomic

LAKE_FILE = LAKE_RECORD
#: Where it lived before 0.25 (``meta/state/``); moved on the first read.
LEGACY_LAKE_FILE = LEGACY_STATE / LAKE_RECORD
FORMAT = 1


class LakeMigrationRequired(RuntimeError):
    """The lake has to be upgraded before this release can use it."""


#: The first release that reads only lakes on their catalog. Older lakes are
#: upgraded by the 0.25.x series, the last one that carries that upgrade.
BRIDGE_VERSION = "0.25.0"

#: The migrations 0.25.x ran, with the release each one first applied to. A
#: lake has finished the upgrade when each one it owed is in its record; one
#: introduced at or before the version that built the lake was never owed.
BRIDGE_MIGRATIONS: dict[str, str] = {
    "lake-catalog": "0.25.0",
    "revision-records": "0.25.0",
    "legacy-datasets": "0.25.0",
    "orphan-symbols": "0.18.0",
    "stale-suspensions": "0.18.0",
    "status-listing-window": "0.18.0",
    "missing-values-valuation": "0.18.0",
    "missing-values-index-weights": "0.18.0",
    "valuation-basis": "0.18.0",
    "misdated-valuation": "0.18.0",
    "financial-announcements": "0.18.0",
    "fund-factors": "0.18.0",
    "fund-listing-dates": "0.18.0",
    "industry-levels": "0.20.0",
    "sw-delisted": "0.20.0",
    "offshore-final": "0.20.0",
    "sw-never-listed": "0.20.0",
    "financial-comparatives": "0.21.0",
    "delist-dates": "0.21.0",
    "bar-listing-window": "0.21.0",
    "vendor-zero-nulls": "0.23.0",
    "attempts-ledger": "0.25.0",
    "explicit-holds": "0.25.0",
    "drop-generations": "0.25.0",
    "archive-held-revisions": "0.25.0",
    "meta-layout": "0.25.0",
}


def bridge_owed(config) -> list[str]:
    """The 0.25 upgrade steps this lake still owes; empty for a lake this release can use."""
    record = read_lake(config)
    created = record.get("created_with")
    done = record.get("migrations") or {}
    if not record and not _holds_data(config):
        return []  # nothing built here yet: it starts on this release
    return [
        name
        for name, introduced in BRIDGE_MIGRATIONS.items()
        if name not in done and (created is None or _parse(created) < _parse(introduced))
    ]


def require_supported_lake(config) -> None:
    """Refuse a lake built before 0.25.0 that never finished the 0.25 upgrade."""
    missing = bridge_owed(config)
    if missing:
        raise LakeMigrationRequired(
            f"this lake was built before {BRIDGE_VERSION} and has not finished the "
            f"{BRIDGE_VERSION} upgrade (owes {', '.join(missing)}); this release cannot "
            "upgrade it. Install cnequity 0.25.x, run `cne upgrade --apply`, then install "
            "this release again"
        )


def require_writable_lake(config) -> None:
    """Refuse to write a lake this release cannot use; start an empty one on its catalog."""
    require_supported_lake(config)
    Path(config.meta_root).mkdir(parents=True, exist_ok=True)
    start_on_catalog(config)


def _holds_data(config) -> bool:
    """Whether a release before 0.25.0 published here.

    Only those wrote revision pointers (``meta/revisions/<dataset>/current.json``):
    a lake on its catalog records its revisions there. Folders of Parquet prove
    nothing, since a lake on its catalog never reads them.
    """
    return any((Path(config.meta_root) / "revisions").glob("*/current.json"))


def package_version() -> str:
    try:
        return version("cnequity")
    except PackageNotFoundError:
        return "0.0.0"


def _parse(value: str) -> tuple[int, ...]:
    parts = []
    for piece in str(value).split("."):
        digits = "".join(ch for ch in piece if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts)


def lake_path(config) -> Path:
    return lake_file(Path(config.meta_root))


def lake_file(meta_root: Path) -> Path:
    """``meta/lake.json``; an older lake's ``meta/state/lake.json`` is moved there first.

    The migrations record themselves in it, so it cannot wait for one.
    """
    path, legacy = Path(meta_root) / LAKE_FILE, Path(meta_root) / LEGACY_LAKE_FILE
    if not path.exists() and legacy.exists():
        try:
            legacy.replace(path)
        except FileNotFoundError:
            pass  # another process moved it first
        except OSError:
            return legacy
    return path


def read_lake(config) -> dict:
    """``lake.json``, or an empty record for a lake from before it existed."""
    import json

    path = lake_path(config)
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _write_lake(config, record: dict) -> None:
    record.setdefault("format", FORMAT)
    write_json_atomic(lake_path(config), record, indent=2, sort_keys=True)


def stamp_new_lake(config) -> None:
    """Record the creating version on a lake that holds no data yet.

    Only an empty lake is stamped: an old lake re-running `cne init` must not
    claim this version built it, or every migration it still owes would vanish.
    """
    from cnequity.query.parquet_scan import dataset_has_parquet

    if lake_path(config).exists():
        return
    curated = Path(config.curated_root)
    if curated.is_dir() and any(dataset_has_parquet(p) for p in curated.iterdir() if p.is_dir()):
        return
    _write_lake(config, {"created_with": package_version(), "migrations": {}})
    start_on_catalog(config)


def start_on_catalog(config) -> None:
    """Record that this lake publishes into its catalog (``meta/storage.json``).

    A new lake starts there: the catalog itself is created by its first
    publish, and it is the only record of the lake's revisions from the start
    (``revisions``). An existing lake gets here through the ``lake-catalog``
    migration, which copies and verifies its published data first, and the
    ``revision-records`` migration, which imports the receipts it kept.
    """
    path = Path(config.meta_root) / STORAGE_RECORD
    if not path.exists():
        write_json_atomic(path, {"publish": "catalog", "revisions": "catalog"}, indent=2)


def affected(report: Any) -> int:
    """How many rows (or settled keys) a repair report says it touches.

    A report that separates what it read (``rows``) from what it rewrites
    (``rows_changed``) is counted by the latter.
    """
    if isinstance(report, dict) and isinstance(report.get("rows_changed"), int):
        return report["rows_changed"]
    if isinstance(report, dict):
        total = 0
        for key, value in report.items():
            if key in {"rows", "rows_dropped"} and isinstance(value, int):
                total += value
            elif key in {"resolved_sessions", "resolved_prelisting_keys"} and isinstance(
                value, list
            ):
                total += len(value)
            elif isinstance(value, dict):
                total += affected(value)
        return total
    return 0


def record_migration(config, migration_id: str, report: dict) -> None:
    """Note in ``lake.json`` that the migration *migration_id* ran here, applied or found nothing."""
    from datetime import datetime, timezone

    lake = read_lake(config)
    lake.setdefault("migrations", {})[migration_id] = {
        "status": "applied" if affected(report) else "not_needed",
        "affected": affected(report),
        "at": datetime.now(timezone.utc).isoformat(),
        "version": package_version(),
    }
    _write_lake(config, lake)
