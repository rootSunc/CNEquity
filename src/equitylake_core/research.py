"""A research snapshot: a lake frozen at one catalog snapshot, with the reads that cite it.

Retention may expire old snapshots of the live lake. A research snapshot copies
the catalog and the data files that snapshot still lists, so a later read of
the copy returns the same rows. Receipts name those reads; replaying them on
the copy must return the stored rows again.

The copy is a lake of its own under ``lake/``. The live lake keeps a hold on
the snapshot, so it can still be read there while retention runs.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from equitylake_core.catalog import (
    ALIAS,
    CATALOG_FILE,
    Catalog,
    CatalogError,
    backup_sqlite,
    quote_literal,
)
from equitylake_core.files import replace_with_retry, write_json_atomic
from equitylake_core.holds import HoldStore, snapshot_object
from equitylake_core.lake import Lake
from equitylake_core.lock import lake_lock, lake_read

__all__ = [
    "FORMAT",
    "FORMAT_VERSION",
    "LAKE",
    "MANIFEST",
    "Frozen",
    "SnapshotBundle",
    "SnapshotPin",
    "capture_bundle",
    "freeze",
    "lake_root",
    "manifest",
    "verify",
    "verify_bundle",
]

FORMAT = "equitylake.research-snapshot"
FORMAT_VERSION = 1
MANIFEST = "research.json"
LAKE = "lake"
READS = "reads"
RECORD = "lake.json"


@dataclass(frozen=True)
class Frozen:
    """A research snapshot on disk."""

    path: Path
    snapshot: int
    datasets: tuple[str, ...]
    receipts: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class SnapshotPin:
    """A lightweight reference to one lake at one catalog snapshot."""

    market: str
    root: str
    snapshot: int
    lake_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "market": self.market,
            "root": self.root,
            "snapshot": int(self.snapshot),
        }
        if self.lake_id is not None:
            payload["lake_id"] = self.lake_id
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SnapshotPin:
        return cls(
            market=str(data["market"]),
            root=str(data["root"]),
            snapshot=int(data["snapshot"]),
            lake_id=None if data.get("lake_id") is None else str(data["lake_id"]),
        )


@dataclass(frozen=True)
class SnapshotBundle:
    """A composite pin across one or more market lakes, without copying Parquet data."""

    pins: tuple[SnapshotPin, ...]

    def pin_for(self, market: str) -> SnapshotPin:
        for pin in self.pins:
            if pin.market == market:
                return pin
        raise KeyError(f"snapshot bundle has no pin for market {market!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": "equitylake.snapshot-bundle",
            "format_version": 1,
            "lakes": {pin.market: pin.to_dict() for pin in self.pins},
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SnapshotBundle:
        lakes = data.get("lakes")
        if not isinstance(lakes, Mapping) or not lakes:
            raise ValueError("snapshot bundle has no lakes")
        return cls(
            pins=tuple(
                SnapshotPin.from_dict({**dict(item), "market": str(market)})
                for market, item in sorted(lakes.items())
            )
        )


def capture_bundle(
    lakes: Mapping[str, Lake],
    *,
    snapshots: Mapping[str, int] | None = None,
) -> SnapshotBundle:
    """Capture the current (or requested) catalog snapshot of every lake in *lakes*."""
    if not lakes:
        raise ValueError("at least one lake is required")
    requested = snapshots or {}
    pins: list[SnapshotPin] = []
    for market in sorted(lakes):
        lake = lakes[market]
        with lake_read(lake.root):
            with lake.catalog() as catalog:
                version = int(requested[market]) if market in requested else int(catalog.snapshot())
                exists = catalog.execute(
                    f"SELECT 1 FROM ducklake_snapshots({quote_literal(ALIAS)}) "
                    "WHERE snapshot_id = ?",
                    [version],
                ).fetchone()
                if exists is None:
                    raise CatalogError(
                        f"{market}: snapshot {version} has expired or does not exist"
                    )
            lake_id = None
            record_path = lake.root / RECORD
            if record_path.is_file():
                try:
                    rec = json.loads(record_path.read_text(encoding="utf-8"))
                    if isinstance(rec, Mapping) and rec.get("lake_id"):
                        lake_id = str(rec["lake_id"])
                except (OSError, json.JSONDecodeError):
                    lake_id = None
        pins.append(
            SnapshotPin(
                market=market,
                root=str(lake.root.resolve()),
                snapshot=version,
                lake_id=lake_id,
            )
        )
    return SnapshotBundle(pins=tuple(pins))


def verify_bundle(bundle: SnapshotBundle, lakes: Mapping[str, Lake]) -> None:
    """Verify every pinned snapshot in *bundle* is still readable in *lakes*."""
    for pin in bundle.pins:
        if pin.market not in lakes:
            raise KeyError(f"missing lake for market {pin.market!r}")
        lake = lakes[pin.market]
        with lake_read(lake.root):
            with lake.catalog() as catalog:
                exists = catalog.execute(
                    f"SELECT 1 FROM ducklake_snapshots({quote_literal(ALIAS)}) "
                    "WHERE snapshot_id = ?",
                    [int(pin.snapshot)],
                ).fetchone()
                if exists is None:
                    raise CatalogError(
                        f"{pin.market}: snapshot {pin.snapshot} has expired or does not exist"
                    )


def lake_root(destination: str | Path) -> Path:
    """The lake directory inside a research snapshot."""
    return Path(destination) / LAKE


def manifest(destination: str | Path) -> dict[str, Any]:
    """The research snapshot's manifest."""
    path = Path(destination) / MANIFEST
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or payload.get("format") != FORMAT:
        raise ValueError(f"{path} is not a research snapshot")
    if payload.get("format_version") != FORMAT_VERSION:
        raise ValueError(f"{path}: unsupported research snapshot format")
    return payload


def verify(destination: str | Path) -> dict[str, Any]:
    """Re-hash every file the manifest names; return the manifest."""
    root = Path(destination)
    found = manifest(root)
    files = found.get("files")
    if not isinstance(files, dict) or not files:
        raise ValueError(f"{root / MANIFEST}: no files")
    mismatched = []
    recorded_files = dict(files)
    for item in found.get("reads") or ():
        if isinstance(item, Mapping) and item.get("path"):
            recorded_files[str(item["path"])] = item
    for relative, recorded in recorded_files.items():
        path = root / relative
        if not isinstance(recorded, Mapping) or not path.is_file():
            mismatched.append(str(relative))
            continue
        digest, size = _digest(path)
        if digest != recorded.get("sha256") or size != recorded.get("bytes"):
            mismatched.append(str(relative))
    if mismatched:
        raise ValueError(f"{root}: research snapshot files changed: {', '.join(mismatched)}")
    return found


def freeze(
    lake: Lake,
    destination: str | Path,
    datasets: Sequence[str],
    *,
    snapshot: int | None = None,
    receipts: Sequence[Mapping[str, Any]] = (),
    results: Sequence[pl.DataFrame] | None = None,
    holds: HoldStore | None = None,
    reason: str = "research snapshot",
) -> Frozen:
    """Copy *lake* at *snapshot* into *destination*, with *receipts* and their rows.

    *destination* must not exist. The copy holds every file-complete table at
    that snapshot, so a cited read that joins identity or factors still finds
    them. *results*, when given, is one frame per receipt, stored beside the
    manifest so a later replay can compare rows.
    """
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError(f"research snapshot already exists: {destination}")
    selected = tuple(dict.fromkeys(datasets))
    if not selected:
        raise ValueError("at least one dataset is required")
    unknown = [name for name in selected if name not in lake.registry]
    if unknown:
        raise ValueError(f"unknown dataset(s): {', '.join(unknown)}")
    stored = [dict(item) for item in receipts]
    if results is not None and len(results) != len(stored):
        raise ValueError("each receipt needs the rows it named")
    source = lake.root.resolve()
    target = destination.expanduser().resolve()
    if target == source or source in target.parents:
        raise ValueError("a research snapshot cannot be written inside the lake it copies")

    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{destination.name}-", dir=destination.parent))
    try:
        version, files = _copy_lake(lake, staging / LAKE, snapshot)
        reads = _write_results(staging, results) if results is not None else []
        payload = {
            "format": FORMAT,
            "format_version": FORMAT_VERSION,
            "snapshot": version,
            "datasets": list(selected),
            "receipts": stored,
            "reads": reads,
            "files": files,
        }
        write_json_atomic(staging / MANIFEST, payload, indent=2, ensure_ascii=False, default=str)
        replace_with_retry(staging, destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    if holds is not None:
        with lake_lock(lake.root):
            holds.hold(snapshot_object(version), reason)
    return Frozen(destination, version, selected, tuple(stored))


def _copy_lake(lake: Lake, target: Path, snapshot: int | None) -> tuple[int, dict[str, dict]]:
    """Copy the catalog and the files *snapshot* lists; return that snapshot and the hashes."""
    target.mkdir(parents=True)
    (target / "data").mkdir()
    with lake_read(lake.root):
        with lake.catalog() as catalog:
            latest = catalog.snapshot()
            version = latest if snapshot is None else int(snapshot)
            exists = catalog.execute(
                f"SELECT 1 FROM ducklake_snapshots({quote_literal(ALIAS)}) WHERE snapshot_id = ?",
                [version],
            ).fetchone()
            if exists is None:
                raise CatalogError(f"snapshot {version} has expired or does not exist")
            planned = _files_at(catalog, lake, version)
            if version != latest:
                # The copy keeps the catalog as it is, so its latest snapshot
                # still needs the files that snapshot lists.
                planned = _union(planned, _files_at(catalog, lake, latest))
            backup_sqlite(lake.root / CATALOG_FILE, target / CATALOG_FILE, wal=True)
            for source, relative in planned:
                dest = target / "data" / relative
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, dest)
                if not dest.is_file() or dest.stat().st_size != source.stat().st_size:
                    raise CatalogError(f"{source} changed while the research snapshot was copied")
        record = lake.root / RECORD
        if record.is_file():
            shutil.copy2(record, target / RECORD)
    files = {
        (Path(LAKE) / path.relative_to(target)).as_posix(): {"sha256": digest, "bytes": size}
        for path, digest, size in _hashed(target)
    }
    return version, files


def _files_at(catalog: Catalog, lake: Lake, snapshot: int) -> list[tuple[Path, Path]]:
    """Every data file *snapshot* lists, as (source path, path under ``data/``)."""
    data_root = Path(catalog.data_root).resolve()
    planned: list[tuple[Path, Path]] = []
    seen: set[Path] = set()
    for table in catalog.tables():
        listed = catalog.data_files(table, snapshot)
        if listed is None:
            if table in lake.registry:
                raise CatalogError(f"{table} is not file-complete at snapshot {snapshot}")
            continue
        for item in listed:
            source = Path(item).resolve()
            if not source.is_file():
                raise CatalogError(f"snapshot {snapshot} lists a missing file: {source}")
            try:
                relative = source.relative_to(data_root)
            except ValueError as exc:
                raise CatalogError(f"{source} is outside the lake's data directory") from exc
            if source not in seen:
                planned.append((source, relative))
                seen.add(source)
    return planned


def _union(
    first: list[tuple[Path, Path]], second: list[tuple[Path, Path]]
) -> list[tuple[Path, Path]]:
    seen = {source for source, _ in first}
    return [*first, *(item for item in second if item[0] not in seen)]


def _write_results(staging: Path, results: Sequence[pl.DataFrame]) -> list[dict[str, Any]]:
    folder = staging / READS
    folder.mkdir()
    written = []
    for index, frame in enumerate(results):
        path = folder / f"{index}.parquet"
        frame.write_parquet(path)
        digest, size = _digest(path)
        written.append(
            {
                "path": path.relative_to(staging).as_posix(),
                "sha256": digest,
                "bytes": size,
                "rows": frame.height,
            }
        )
    return written


def _hashed(root: Path) -> list[tuple[Path, str, int]]:
    """The files a later read needs: the catalog, the data files, and ``lake.json``."""
    paths = [root / CATALOG_FILE]
    data = root / "data"
    if data.is_dir():
        paths.extend(sorted(path for path in data.rglob("*") if path.is_file()))
    record = root / RECORD
    if record.is_file():
        paths.append(record)
    found = []
    for path in paths:
        digest, size = _digest(path)
        found.append((path, digest, size))
    return found


def _digest(path: Path) -> tuple[str, int]:
    sha = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            sha.update(block)
            size += len(block)
    return sha.hexdigest(), size
