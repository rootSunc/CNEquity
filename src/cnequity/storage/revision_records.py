"""This lake's revision records in the shapes its revision store uses.

The records are the core's (``equitylake_core.records``): every revision of
every dataset, and which one is current. Before 0.25 the revision store kept
them as files, a ``current.json`` pointer per dataset and a receipt per
revision beside an immutable generation folder; ``RevisionStore`` still hands
out those shapes, made here from the catalog's records.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from cnequity.meta_layout import LAKE_DIR, REVISION_DATA, REVISION_RECORDS
from equitylake_core.catalog_cache import close_shared
from equitylake_core.records import Records, Revision, records

_POINTER_SCHEMA_VERSION = 1


_LAKES: dict[str, Path] = {}


def lake_of(meta_root: Path | str) -> Path:
    """The catalog directory of the lake whose metadata is *meta_root* (``<data root>/lake``)."""
    key = str(meta_root)
    found = _LAKES.get(key)
    if found is None:
        found = (Path(meta_root).parent / LAKE_DIR).resolve()
        if len(_LAKES) > 32:
            _LAKES.clear()
        _LAKES[key] = found
    return found


def records_for(meta_root: Path | str) -> Records | None:
    """The catalog's revisions for the lake whose metadata is *meta_root*; ``None`` without one."""
    return records(lake_of(meta_root))


def generation_path(record: Revision) -> str:
    """Where the revision store kept *record*'s generation."""
    return (REVISION_DATA / record.dataset / record.revision_id).as_posix()


def receipt_path(record: Revision) -> str | None:
    """Where the revision store kept *record*'s receipt; revision 0 had none."""
    if record.revision == 0:
        return None
    return (
        REVISION_RECORDS / record.dataset / f"{record.revision:08d}-{record.revision_id}.json"
    ).as_posix()


def pointer(record: Revision | None) -> dict[str, Any] | None:
    """What the revision store's ``current.json`` says for *record*; ``None`` for none."""
    if record is None:
        return None
    found = {
        "schema_version": _POINTER_SCHEMA_VERSION,
        "dataset": record.dataset,
        "revision": record.revision,
        "revision_id": record.revision_id,
        "generation_path": generation_path(record),
        "receipt": receipt_path(record),
        "content_digest": record.content_digest,
        "committed_at": record.committed_at,
    }
    from cnequity.storage.revisions import STORAGE_CATALOG

    if record.metadata.get("storage") == STORAGE_CATALOG:
        found["storage"] = STORAGE_CATALOG
    return found


def forget(meta_root: Path | str | None = None) -> None:
    """Close the shared reader of *meta_root*'s lake (of every lake if ``None``) and its records."""
    close_shared(None if meta_root is None else lake_of(meta_root))
